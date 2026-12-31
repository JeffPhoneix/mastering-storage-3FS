#include <algorithm>
#include <cassert>
#include <deque>
#include <folly/ScopeGuard.h>
#include <folly/experimental/coro/AsyncScope.h>
#include <folly/experimental/coro/Baton.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/CurrentExecutor.h>
#include <folly/experimental/coro/Mutex.h>
#include <linux/fs.h>
#include <map>
#include <mutex>
#include <utility>

#include "GcManager.h"
#include "GcQueues.h"
#include "meta/event/Event.h"
#include "meta/store/DirEntry.h"
#include "meta/store/ops/SetAttr.h"

namespace hf3fs::meta::server {

// One queue task owns an ordered list of removed roots, removed one tree after another. The surviving
// tree is the durable progress record; units and their stacks only locate the next work. No traversal
// state is added to the queue format.
//
// The work of one tree is divided into units that own disjoint parts of the tree. The root unit owns the whole tree
// except what it hands out. Every other unit owns the names (lo, bound] of its base directory and everything it enters
// below them, but never removes the base directory itself. When lanes are idle after a commit, the unit hands out the
// names after its cursor at its shallowest level that still has some, and the owner of that directory removes it only
// after every such unit finished and a full listing finds it empty.
// 同一记录的根依次回收，只有当前树内的单元并行推进，重启时按剩余根和目录项重建分工。
class GcDirectoryTask {
 public:
  // 借用执行协程持有的队列记录，并接管派发时通过检查的会话视图。
  GcDirectoryTask(GcQueues &queues, const GcQueues::Entry &entry, GcSessionView sessions)
      // 队列对象负责在元数据事务中追加后续回收任务。
      : queues_(queues),
        // 所有根共用所属管理器的配置、许可池和事务入口。
        manager_(queues.manager_),
        // 借用派发时的任务键及根列表，持久记录会随每个根完成而缩短。
        entry_(entry),
        // 接住快照引用，使排队后开始的批次仍能使用这次扫描结果。
        sessions_(std::move(sessions)) {
    // 内存模式必须已有完整快照，后续按代次比较时会直接解引用。
    assert(!sessions_.memory || sessions_.snapshot);
  }

  // 执行到全部根完成、任务移走、主动交回队列或发生错误。
  CoTryTask<void> run();
  // After a failed run: the root being reclaimed, with the progress to persist on retry.
  // 失败后允许队列取走带累计进度的当前根，供延迟重试时回写。
  std::optional<GcDirectoryItem> &failedRoot() { return failedRoot_; }

 private:
  // 一个栈帧描述从原路径到当前目录的一层，以及本单元在此层的分工。
  struct Frame {
    // 用目录的 inode 编号读取子项并索引共享目录状态。
    InodeId dir;
    // 保留摘除前的路径，供孤儿迁移记录和子项回收使用。
    Path path;
    // 非根层保存父目录项以核验名称和身份，已摘除的根没有这条边。
    std::optional<DirEntry> dentry;  // The root has a queue entry instead of a parent dentry.
    // The fields below describe the unit's own levels: the base directory and every level under it.
    // 有值时本单元只处理不大于该名称的部分，不能据此删除整个目录。
    std::optional<std::string> bound;  // Names above it belong to other units.
    // 切分后缀时保留到此名称，已进入的子目录即使尚未清空也归原单元继续处理。
    std::string cursor;                // Last name of the handled prefix of this level.
    // 未列举时先假定有后缀，后续根据分页标志和页尾名称修正。
    bool tail = true;                  // The latest listing had names after the cursor; unknown counts as true.
    // 累计本单元在该层存续期间计入的批次工作量，用于判断是否值得拆分。
    size_t work = 0;                   // Entries the unit reclaimed below this level, for the split threshold.
  };
  // The part of the tree a unit owns. The base directory stack[base - 1] contributes the names
  // (lo, bound]; the root unit has no base directory and owns the root.
  // 限定单元能处理的名称范围，祖先路径仅用来确认仍可到达该范围。
  struct Scope {
    // 零表示根单元，否则以从一开始的深度标出不可由本单元删除的基目录。
    size_t base = 0;
    // 基目录名称区间的开下界，恰好等于它的名字由前一个区间负责。
    std::string lo;
  };
  // 可跨事务继续的遍历单元，同一时刻只交给一个批次推进。
  struct Unit {
    // 树内唯一编号用于完成区间后从所有权表中移除单元。
    uint64_t id = 0;
    // 从根到当前目录的路径栈，只接纳成功批次返回的新位置。
    std::vector<Frame> stack;
    // 分配时确定的基目录和下界与栈帧中的上界共同限定工作范围。
    Scope scope;
  };
  // 事务尝试向树调度器报告本单元接下来能做什么。
  enum class Outcome {
    // 本批结束但仍有待办，单元可重新入队。
    Continue,
    // 借来的基目录区间已清空，交还该区间的完成计数。
    RangeDone,  // The unit's base names are gone.
    // 所有者已清完自己保留的前缀，等待其余区间结束再整目录复查。
    Parked,     // The owner of a shared directory has handled its own names there.
    // 失效路径涉及共享目录，其他单元的栈也可能过期，须从根重新划分。
    Replan,     // A path shared with other units changed; restart the tree from its root.
    // The root is retired, by this commit or by an earlier one whose reply was lost. Retiring the
    // last root removes the task as well.
    // 本次已安排移除首根或重读确认它已完成，提交成功后才可推进到下一根。
    TreeDone,
    // The task key left this queue: the task moved to another node or was removed.
    // 原队列已没有此任务，本次执行不得继续处理后续根。
    Gone,
  };
  // 暂存一次事务尝试的遍历结果和提交后才能对外发布的副作用。
  struct BatchResult {
    // 默认继续，遇到区间结束、路径失效或任务结束才改写。
    Outcome outcome = Outcome::Continue;
    // 尝试独立修改的栈副本，失败时连同游标一起舍弃。
    std::vector<Frame> stack{};
    // 成功批次带回所用会话快照，供其他批次按代次择新。
    SessionManager::SnapshotPtr snapshot{};
    // 本批消耗的配额，包含摘除、移走条目和恢复失效路径的工作。
    size_t processed = 0;
    // 按优先级汇总已准备入队删块的文件数，不含忙文件的等待记录。
    GcQueues::FileCounts files{};
    // 留存已安排删除的普通目录信息，提交确认后才逐个记审计。
    std::vector<Inode> removed{};  // Publish audit records only after a confirmed commit.
  };
  // Why a run over a tree ended, in order of precedence.
  // 多个批次先后收尾时取枚举值最小的原因，汇合后若有错误则优先返回错误。
  enum class End {
    // 任务已离开本队列，优先阻止再次交接或继续下一根。
    Gone,  // Nothing is left for this execution: no handoff, and no further roots.
    // 根已完成，即使同时耗尽配额也不再交回这个根。
    TreeDone,
    // 因配额竞争、停用或关机停止，优先于重新遍历。
    Stopped,  // The quota rotates the task, GC was disabled, or the node stops.
    // 只放弃本轮内存分工，在同一次执行内重建树。
    Replan,
  };

  // 一次事务尝试独占可变的页面、路径校验和待入队文件。
  class Attempt;
  // 一轮树遍历管理所有并行单元，重规划时整体替换。
  class Tree;

  // What this execution did for the root it is reclaiming. Replans of the root keep counting;
  // earlier executions are in the root's persisted progress.
  // 按当前根累计本次执行的进度，同根重规划不会清零。
  struct Progress {
    // 墙钟起点用于事件时间及跨执行累计毫秒数。
    UtcTime startedAt = UtcTime::now();
    // 用相对时间控制周期日志，避免按墙钟调整计算间隔。
    RelativeTime lastLog = RelativeTime::now();
    // 标记本次是否已报过进度，决定短任务是否需要结束事件。
    bool logged = false;
    // 汇总本根确认成功的批次工作量，与可续期的配额计数分开。
    size_t processed = 0;    // Quota work: reclaimed entries and path recoveries.
    // 统计交给文件执行队列的文件数，尚不能据此判断块已删除。
    size_t files = 0;        // Files queued for chunk removal.
    // 统计已确认移除的普通目录，包含完成的根。
    size_t directories = 0;  // Directories removed.
    // 记录本次执行因共享路径变化而重建树的次数。
    size_t replans = 0;
  };

  // 由树在调度锁内发布成功批次的快照、审计和计数。
  void publish(const BatchResult &batch);
  // At a spent quota: whether to requeue the task. Otherwise the quota renews.
  // 已到配额时决定交回队尾还是保留现有分工续跑。
  bool yieldAtQuota();
  // Whether to log the progress of the current root now: once per interval when `periodic`, otherwise
  // at the end of a run. Always false while the interval is 0.
  // 周期报告受时间间隔限制，结束报告只检查是否启用。
  bool progressDue(bool periodic) const;
  // 构造当前阶段的累计事件，调用方还可附加错误或单元数再输出。
  Event progressEvent(const GcDirectoryItem &root, std::string_view phase);
  // The root with this execution added to its persisted progress.
  // 合并历史与本次进度到副本，避免多次报告重复累计。
  GcDirectoryItem withProgress(const GcDirectoryItem &root) const;

  // 借用队列接口，执行协程等本任务返回后才结束。
  GcQueues &queues_;
  // 借用管理器访问全局许可、用户信息和会话管理器。
  GcManager &manager_;
  // 原记录由 execute 协程持有，交接时需根据其键重读最新内容。
  const GcQueues::Entry &entry_;
  // Shared by every tree and replan of this execution.
  // 多个根及其重规划共享此视图，成功批次只能推进快照代次。
  GcSessionView sessions_;
  // 自上次续期以来的工作量，切换根时不自动清零。
  size_t spent_ = 0;  // Entries since the last quota boundary.
  // Set by a renewed quota: the next batch reads the task key, so a task moved to another node or
  // removed stops within a quota instead of running the rest of its tree.
  // 续期后由下一个领取工作的批次取走复查任务键的责任。
  bool checkTask_ = false;
  // 处理新根时重置，轮换或失败时合入持久进度。
  Progress progress_;
  // 仅树执行失败时填入，供上层匹配仍在队首的根。
  std::optional<GcDirectoryItem> failedRoot_;
};

// A fresh instance is constructed INSIDE each transaction attempt. Mutations to its stack,
// counts and file batches must never escape a failed/ambiguous attempt through references.
// 每次重试都新建尝试对象，避免把未确认事务中的删除和计数带进下一次。
class GcDirectoryTask::Attempt {
 public:
  // 从已接纳的单元状态起步，将本次读写限制在传入的事务与预算内。
  Attempt(GcDirectoryTask &task,
          const GcDirectoryItem &root,
          IReadWriteTransaction &txn,
          const Unit &unit,
          size_t limit,
          GcSessionView sessions,
          bool checkTask)
      // 沿用任务所属队列以便在同一事务中写入后续工作。
      : queues_(task.queues_),
        // 从管理器读取停止信号和权限策略。
        manager_(task.manager_),
        // 保留派发时的任务键用于归属检查。
        entry_(task.entry_),
        // 以本轮根的身份和原路径核验任务进度。
        root_(root),
        // 事务只在本次回调中借用，提交由外层负责。
        txn_(txn),
        // 固定本次最多计入的条目工作量。
        limit_(limit),
        // 保存领取批次时分配的任务复查标记，重试时仍须复查。
        checkTask_(checkTask),
        // 复制栈而不直接修改调度器持有的单元。
        result_{.stack = unit.stack},
        // 持有本次检查文件忙闲所用的快照引用。
        sessions_(std::move(sessions)),
        // 复制分工下界，遍历时不得跨入其他单元的范围。
        scope_(unit.scope) {}

  // 生成待提交的批次结果，返回成功后仍需外层确认提交。
  CoTryTask<BatchResult> run();

 private:
  // 对一层路径的并发读取结果，缺失信息需按根、祖先和当前层分别解释。
  struct LoadedFrame {
    // 当前目录需要完整 inode，祖先可能只靠目录项上的权限副本通过校验。
    std::optional<Inode> inode;
    // 根没有父项，非根缺失则表示原路径已断开或被替换。
    std::optional<DirEntry> dentry;
  };
  // One directory page read in this attempt, until all of it is handled. Listing a wide directory
  // again after every descent costs a full page per child; the entries are protected by that
  // range read's conflicts, so keep them for the rest of this attempt.
  // 仅在当前事务内缓存一页，下降再返回时复用受范围读冲突保护的条目。
  struct CachedPage {
    // 按名称排序的目录项，扫描和下钻都用下标引用它们。
    std::vector<DirEntry> entries;
    // 页外仍有名称时不能把本页处理完当成区间清空。
    bool more = false;           // The listing continues past this page.
    // 叶项扫描尚未消费的第一个位置，允许等于页长。
    size_t next = 0;             // First entry the leaf scan has not reached.
    // 按扫描顺序记录目录在本页的下标，稍后逐个进入。
    std::vector<size_t> dirs{};  // Directory children the scan has seen, in ascending order.
    // 指向 dirs 中下一个待进入的位置，并非 entries 的直接下标。
    size_t nextDir = 0;          // First directory child not entered yet.
  };

  // 一步可能修复路径、消费子项或删除已证实为空的目录。
  CoTryTask<void> advance();
  // 按栈下标读取父项并按需加载目录 inode。
  CoTryTask<LoadedFrame> loadFrame(size_t index);
  // 在本单元负责的名称区间内进行带冲突跟踪的分页读取。
  CoTryTask<DirEntryList> listCurrent(size_t index, size_t limit);
  // After the budget ran out on bounded names: whether they are all gone already.
  // 预算耗尽时用一次小范围读取确认是否能直接结束分段。
  CoTryTask<void> checkDrained();
  // 判断本页是否还有未扫条目或已发现但尚未进入的目录。
  bool hasPendingPage(size_t index) const;
  // The first stack level found missing, replaced or moved to the orphan directory, if any.
  // 从上到下校验并发读取结果，返回首个失效或已移走的层号。
  CoTryTask<std::optional<size_t>> validatePathOrPreserveAncestor(std::vector<Result<LoadedFrame>> &loaded);
  // The root inode is gone: a lost reply may have retired it, or the task left this queue.
  // 结合持久任务区分根已完成、任务已迁移和悬空记录。
  CoTryTask<void> rootMissing();
  // The task key is gone: the task left this queue, or the last root retired with it.
  // 根据根是否已消失和是否为最后一根决定结束范围。
  void taskGone(bool rootRetired);
  // 分窗口读取叶项，再依序尝试进入目录。
  CoTryTask<void> processChildren(size_t index);
  // 只有真正压入普通子目录时才返回真，移走或作为叶项处理时返回假。
  CoTryTask<bool> enterDirectory(const DirEntry &child);
  // Blob directories are opaque leaves here; ordinary directories are emptied by DFS.
  // 摘除一个名称，并按剩余链接数和 inode 类型决定后续回收。
  CoTryTask<void> unlinkLeaf(const DirEntry &child, Inode &inode);
  // 将空目录与引用它的父项或任务记录放在同一事务内更新。
  CoTryTask<void> removeEmptyDirectory(const Inode &inode);
  // Advance the cursor over the handled prefix of the page. Leaves go first, so a leaf may be
  // handled before an earlier directory; the cursor must not pass that directory, or the
  // directory could never be handed out.
  // 先处理靠后的叶项时，游标须停在待进入的目录之前，才能把该目录随同后缀分出。
  void advanceCursor(size_t index);
  // 一旦已有调度结论就停止本次遍历，防止后续步骤覆盖结论。
  bool stopped() const { return result_.outcome != Outcome::Continue; }

  // 借用队列以写入文件、Blob 回收记录及删除已完成的任务。
  GcQueues &queues_;
  // 借用管理器检查用户权限、动态开关和孤儿迁移条件。
  GcManager &manager_;
  // 原始记录提供稳定的任务键和最初的根顺序。
  const GcQueues::Entry &entry_;
  // 当前根提供发起删除的用户及待回收的 inode 编号。
  const GcDirectoryItem &root_;
  // 所有路径校验、元数据修改和队列写入共用本次读写事务。
  IReadWriteTransaction &txn_;
  // 由根记录中的用户编号解析，供递归删除权限检查使用。
  flat::UserAttr user_;
  // 当前批次的条目预算，另有步数限制约束纯路径遍历。
  const size_t limit_;
  // 续期后首批需检查任务是否仍归原队列执行。
  const bool checkTask_;  // Read the task key first: the quota has just renewed.
  // 每次尝试单独设一秒软期限，在循环边界检查，不中断已发出的读取。
  const RelativeTime deadline_ = RelativeTime::now() + 1_s;
  // 暂存栈、调度结论和统计，失败时整体丢弃。
  BatchResult result_;
  // 本次尝试使用的检查模式、开关和会话快照。
  GcSessionView sessions_;
  // 按优先级积累可删块文件，返回前在同一事务中写入执行队列。
  GcQueues::Batches files_;
  // 单元的基目录深度和名称下界在本次尝试中保持不变。
  const Scope scope_;
  // Indexed like result_.stack; empty until listed and again once handled. A deque keeps both
  // the page and its entries stable while a descent appends one more level.
  // 与路径栈同下标的可选页，双端队列让压入子层时父页引用仍有效。
  std::deque<std::optional<CachedPage>> pages_;
  // The validated prefix of result_.stack, scoped to this transaction attempt. GC only
  // removes entries below it; moves/deletions of the prefix itself discard it immediately.
  // An empty slot is an ancestor verified by a tracked dentry read alone.
  // 已核验的连续路径前缀，空槽表示仅凭父项权限通过，跨事务不复用。
  std::vector<std::optional<Inode>> validatedPath_;
};

// One run over a root's tree, from the root as a single unit until every lane stops. A replan
// starts a new run; the tree on disk keeps the progress.
// 一轮遍历从单个根单元开始，分出并行区间并等待所有协程退出后才返回。
class GcDirectoryTask::Tree {
 public:
  // 借用外层任务和当前根，二者都存活到本轮协程汇合。
  Tree(GcDirectoryTask &task, const GcDirectoryItem &root)
      // 外层任务跨轮保存配额与进度。
      : task_(task),
        // 通过同一管理器协调不同树对许可池的使用。
        manager_(task.manager_),
        // 当前轮只处理这一根，后续根由外层串行启动。
        root_(root) {}

  // Fails with the first error of any lane.
  // 等待所有辅助协程结束，优先向调用方返回首个错误。
  CoTryTask<End> run();

 private:
  // A directory whose names several units share. The owner handles the names up to its bound; idle
  // lanes cut the rest into units, sampling a batch of names after `frontier` at a time.
  // 记录一个目录的名称如何分给多个单元，保留最终整目录复查的唯一所有者。
  struct Shared {
    // 借用单元表内的稳定地址，仅此单元能恢复整目录扫描。
    Unit *owner = nullptr;
    // 保存到共享目录为止的路径副本，新分段从该路径起步。
    std::vector<Frame> path;  // The owner's stack prefix ending at this directory.
    // 已分配后缀的末名，下一次采样排除这个名字。
    std::string frontier;
    // 停止继续采样的标志，迟到的插入由所有者重新列举发现。
    bool frontierDone = false;  // Units cover every name of the latest sample; a late insertion is the owner's.
    // 锁外采样期间阻止重复采样和删除本共享记录。
    bool extending = false;
    // 所有者已处理完保留范围，等分出的工作全部结束。
    bool ownerParked = false;
    // 尚未完成的基目录区间数，包含已就绪和执行中的单元。
    size_t outstanding = 0;  // Units based here that have not finished.
  };
  // 一次领工将单元、预算、会话视图和许可一起交给锁外事务。
  struct Work {
    // 借用单元表节点，本批完成前不会再派给其他协程。
    Unit *unit;
    // 领取时按批量和剩余配额计算的条目上限。
    size_t budget;
    // 在树锁内复制视图，事务重试可独立更新快照。
    GcSessionView sessions;
    // 基础协程不另借名额，辅助协程只保留到本批事务结束。
    std::optional<GcDirectoryPermits::Permit> extra;  // Borrowed for this batch alone.
    // 仅续期后的首次领工取走任务键复查标记。
    bool checkTask = false;                           // The first batch after a renewed quota.
  };

  // 限制同时保留的共享路径副本数，避免深目录链反复复制长前缀。
  static constexpr size_t kMaxSharedDirectories = 16;

  // 在树锁外运行可重试事务并及时归还临时名额。
  CoTryTask<BatchResult> runBatch(Work &work);
  // Lane zero drives the base permit the task already owns and waits for work; the others borrow
  // one permit per batch and exit when no work is ready.
  // 基础协程可等待在途工作，辅助协程无活可领就退出。
  CoTask<void> lane(bool base);
  // The coroutine boundary of every lane: an exception becomes a task error, as in other GC tasks.
  // 捕获协程边界异常并通知其他协程停止等待。
  CoTask<void> guardedLane(bool base);
  // Returns nothing when the lane should exit.
  // 返回一个独占的批次或空值，首次启动的辅助协程已预计入找活人数。
  CoTask<std::optional<Work>> next(bool base, bool spawned);
  // 暂放树锁读取下一段名称，返回时重新持有调用者的锁。
  CoTask<void> extend(Shared &dir, std::unique_lock<folly::coro::Mutex> &lock);
  // 在树锁内接收批次结果，更新进度并决定单元去向。
  void complete(Unit &unit, Result<BatchResult> batch);
  // 从浅到深选出一个可分出的名称后缀。
  void donate(Unit &unit);
  // 所有分段结束后恢复已停放的所有者，让它检查整个目录。
  void release(Shared &dir);  // Resume a parked owner once nothing else works in its directory.
  // 按待办数和许可余量补充辅助协程。
  void spawn();
  // 通知等待中的基础协程重新检查调度状态。
  void notify();
  // 把单元存入树拥有的表中并返回稳定引用。
  Unit &addUnit(std::vector<Frame> stack, Scope scope);
  // 找到最浅且尚可继续采样的共享目录。
  Shared *frontier();
  // 汇总本轮结束原因和管理器的动态停止条件。
  bool stopping() const;
  // 多个在途批次可先后报告结束原因，按枚举顺序仲裁。
  void stop(End end) {
    // 仅用优先级更高的原因覆盖已有结论，任务移走优先级最高。
    if (!end_ || end < *end_) end_ = end;
  }
  // 记录导致整轮失败的状态，后续批次仍需收尾。
  void fail(Status status) {
    // 保留最先观察到的错误，避免被后到的失败覆盖。
    if (!error_) error_ = std::move(status);
  }
  // Read for every batch and sample, so a hot update applies to running trees too.
  // 每次领工和采样重新读取热更新后的批量。
  size_t batchLimit() const {
    // 批量至少为一以保证推进，也不超过配置定义的单批上限。
    return std::clamp<size_t>(manager_.config_.gc().gc_directory_entry_batch(), 1, GcConfig::kMaxDirectoryEntryBatch);
  }

  // 借用任务以共享跨根的配额与会话视图。
  GcDirectoryTask &task_;
  // 借用管理器取得数据库、并发许可及动态配置。
  GcManager &manager_;
  // 根记录在本轮内固定，事务重试也沿用它。
  const GcDirectoryItem &root_;
  // 保持启动本轮的执行器存活，辅助协程在同一执行器上调度。
  folly::Executor::KeepAlive<> executor_;  // Lanes run where run() started.
  // 持有已启动的辅助协程，基础协程结束后统一等待。
  folly::coro::AsyncScope lanes_;

  // Every field below is guarded by the mutex.
  // 串行化领工、分段和结果合并，采样和事务等待都在锁外进行。
  folly::coro::Mutex mutex_;
  // 按树内编号拥有单元，插入新节点不使已派出的指针失效。
  std::map<uint64_t, Unit> units_;
  // 从零递增分配单元编号，重规划后由新树重新编号。
  uint64_t nextUnit_ = 0;
  // 单元就绪时排到队尾，领工时从队首移出，节点仍由 units_ 持有。
  std::deque<Unit *> ready_;
  // 用目录编号关联分段和所有者，恢复整目录扫描时移除记录。
  std::map<InodeId, Shared> shared_;
  // 借用等待协程帧中的通知对象，唤醒前先移出列表。
  std::vector<folly::coro::Baton *> waiters_;
  // 统计锁外执行的事务批次和采样，决定无就绪单元时能否继续等。
  size_t inflight_ = 0;   // Batches and samples running outside the lock.
  // 统计正在找工作及已安排但尚未启动的协程，避免重复增派。
  size_t searching_ = 0;  // Lanes looking for work, including spawned lanes that have not started.
  // 基础协程离场后禁止再向即将汇合的作用域添加协程。
  bool closing_ = false;  // The base lane left; no lanes may be added.
  // 尚无结束结论时为空，在途批次可按优先级更新它。
  std::optional<End> end_;
  // 首个错误会阻止再领工，并在全部协程退出后传给队列。
  std::optional<Status> error_;  // Stops the other lanes; run() returns it.
};

// 执行队列把目录记录交给一次任务执行，并可接收失败根的最新进度。
CoTryTask<void> GcQueues::directory(const Entry &entry,
                                    GcSessionView sessions,
                                    std::optional<GcDirectoryItem> *current) {
  // 局部任务借用调用方记录，接管其派发时取得的会话视图。
  GcDirectoryTask task(*this, entry, std::move(sessions));
  // 等到所有根处理结束或本次执行交回任务。
  auto result = co_await task.run();
  // 仅失败且调用方提供接收位置时移出进度，早期错误可能没有当前根。
  if (!result && current) *current = std::move(task.failedRoot());
  // execute 在非停机失败时尝试交接到 Retry，交接成功仍向工作池返回本次错误。
  co_return result;
}

// 在同一个基础许可下顺序处理队列记录中的各棵树。
CoTryTask<void> GcDirectoryTask::run() {
  // Held until the task ends or requeues; borrowed permits come and go with single batches.
  // 基础许可一直保留到函数退出，等待期间不启动任何遍历。
  auto base = co_await manager_.directoryPermits_.acquireBase();
  // 关闭使等待落空时正常返回，避免把停机误报为任务失败。
  if (!base) co_return Void{};  // Shutdown preserves the durable task.
  // 复制派发时的根列表，持久任务会在每次完成根时缩短。
  const auto task = entry_.as<GcDirectory>();
  // 空列表没有合法的待回收根，返回元数据不一致错误。
  if (task.directories.empty()) co_return makeError(MetaCode::kInconsistent, "empty GC directory task");
  // Roots run one after another; only the units of one tree run in parallel. Retiring a root drops
  // it from the durable task, and the last one removes the task.
  // 按派发时的列表逐根启动，真正删除根时还要重读持久记录核对队首。
  for (const auto &root : task.directories) {
    // 新根重新计时计数，任务级已用配额仍保留。
    progress_ = Progress{};
    // 以需要规划的状态进入首轮，不把首次建树计作重规划。
    auto end = End::Replan;
    // 只有共享路径失效才在同一根上再开一轮。
    while (end == End::Replan) {
      // 新树从根重建单元，先前提交的删除已体现在剩余目录项中。
      Tree tree(*this, root);
      // 等待本轮所有协程收尾后才能销毁树或重用进度。
      auto result = co_await tree.run();
      // 任一协程失败都结束本次执行，交给队列安排重试。
      if (!result) {
        // 进度报告开启时附上失败原因，结束事件不必等周期到期。
        if (progressDue(false)) progressEvent(root, "failed").addField("error", fmt::to_string(result.error())).log();
        // 把本次已确认的工作并入根副本，供重试交接匹配。
        failedRoot_ = withProgress(root);
        // 原样上报错误，后续根保留在持久任务中。
        CO_RETURN_ERROR(result);
      }
      // 以汇合后的最终原因决定重建、交回或继续。
      end = *result;
      // 同根重建只增加重规划次数，不增加执行次数。
      if (end == End::Replan) ++progress_.replans;
    }
    // The task key left this queue: whoever owns the task now continues from the durable tree.
    // 原任务键已消失时直接结束，避免重新创建已迁移的任务。
    if (end == End::Gone) co_return Void{};
    // A contended quota boundary or dynamic disable hands the task to the tail of its execution
    // shard. finish() leaves the original task intact on shutdown.
    // 配额需要轮换、动态停用或停机时走交接路径。
    if (end == End::Stopped) {
      // 开启进度记录时报告此次中止的位置。
      if (progressDue(false)) progressEvent(root, "stopped").log();
      // 合并进度到局部副本，保持原始根列表不变。
      const auto current = withProgress(root);
      // 等待同一执行分片的队尾交接，停机时 finish 可保留原记录。
      co_return co_await queues_.requeueDirectory(entry_, GcQueues::Type::ExecDir, &current);
    }
    // A root finished in one execution within one interval was never reported; its removal has an
    // audit record.
    // 进度日志开启时，仅为本次已报过进度或有历史执行记录的根补发完成事件。
    if ((progress_.logged || root.progress.executions) && progressDue(false)) progressEvent(root, "done").log();
  }
  // 所有根均已完成，最后一根的事务已处理任务键。
  co_return Void{};
}

// 树锁内只发布已确认提交的批次，避免重试重复累计。
void GcDirectoryTask::publish(const BatchResult &batch) {
  // 并行批次可能乱序完成，只接受代次更高的非空快照。
  if (batch.snapshot && batch.snapshot->generation > sessions_.snapshot->generation) {
    // 保留新快照供后续领工复用，已派出的批次仍持有各自引用。
    sessions_.snapshot = batch.snapshot;
  }
  // 按优先级记录已入文件执行队列的数量，实际删块另行执行。
  GcQueues::recordEnqueuedFiles(batch.files, "directory");
  // 只为本批带回的目录写审计，提交回执丢失后重试确认根已消失也不会补回原删除列表。
  for (const auto &inode : batch.removed) manager_.logDirectoryGc(inode);
  // 计入整个队列任务本轮配额，跨根延续。
  spent_ += batch.processed;
  // 同一工作量也计入当前根独立的累计进度。
  progress_.processed += batch.processed;
  // 合并各优先级文件数，忙文件此时只进入等待重试。
  for (const auto &[priority, count] : batch.files) progress_.files += count;
  // 以实际返回的删除记录数统计普通目录。
  progress_.directories += batch.removed.size();
}

// 区分按间隔采样的进度事件和结束时立即输出的事件。
bool GcDirectoryTask::progressDue(bool periodic) const {
  // 每次检查都读取配置，让正在执行的根响应日志间隔调整。
  const auto interval = manager_.config_.gc().gc_directory_progress_interval();
  // 间隔为零时连结束事件也不发。
  if (interval == 0_s) return false;
  // 非周期事件直接放行，周期事件按上次报告的相对时间判定。
  return !periodic || RelativeTime::now() >= progress_.lastLog + interval;
}

// 生成包含本次执行的进度副本，反复查询不会修改持久基数。
GcDirectoryItem GcDirectoryTask::withProgress(const GcDirectoryItem &root) const {
  // 复制根身份、来源和既有统计以供回写。
  auto item = root;
  // 只累加副本里的进度字段。
  auto &total = item.progress;
  // 同一次执行即使多次重规划也只追加一次执行计数。
  ++total.executions;
  // 按毫秒累加本次墙钟耗时，时钟回拨时最低记零。
  total.elapsedMs += std::max<int64_t>(Duration(UtcTime::now() - progress_.startedAt).asMs().count(), 0);
  // 合入含路径恢复在内的工作量。
  total.processed += progress_.processed;
  // 累加已移交删块的文件数。
  total.files += progress_.files;
  // 累加已确认删除的普通目录数。
  total.directories += progress_.directories;
  // 累加同根重建分工的次数。
  total.replans += progress_.replans;
  // 返回带原根编号的副本，交接时可核对队首身份。
  return item;
}

// 以当前根的原路径和跨执行总量构造分阶段进度事件。
Event GcDirectoryTask::progressEvent(const GcDirectoryItem &root, std::string_view phase) {
  // 标记本次已有进度事件，完成时可据此补发结束记录。
  progress_.logged = true;
  // 从这次报告重新计算下一次周期输出时间。
  progress_.lastLog = RelativeTime::now();
  // Totals over every execution of the root, this one included.
  // 取合并后的统计，不把临时日志写回任务。
  const auto total = withProgress(root).progress;
  // 使用进度事件类型，与单个目录的删除审计分开。
  Event event(Event::Type::GCProgress);
  // 记录阶段、发起用户、原路径、本次起点及历次执行合计。
  event.addField("phase", phase)
      .addField("inode", root.dir)
      .addField("user", root.info.user)
      .addField("origPath", root.info.origPath.string())
      .addField("startedAt", progress_.startedAt.serdeToReadable())
      .addField("executions", total.executions)
      .addField("elapsedMs", total.elapsedMs)
      .addField("processed", total.processed)
      .addField("files", total.files)
      .addField("directories", total.directories)
      .addField("replans", total.replans);
  // When the root entered the GC queues, and when this execution's record entered exec-dir.
  // 有首次进入回收队列的时间才输出，兼容缺少该字段的记录。
  if (root.enqueuedAt) event.addField("enqueuedAt", root.enqueuedAt->serdeToReadable());
  // 当前执行记录若有入队时间，可与根的首次入队时间区分。
  if (const auto &queued = entry_.as<GcDirectory>().execEnqueuedAt) {
    // 使用本次派发记录的时间，反映最近一次进入执行队列的时刻。
    event.addField("execEnqueuedAt", queued->serdeToReadable());
  }
  // 交由调用处补充错误或并行单元数并输出。
  return event;
}

// 配额边界决定是否让出基础许可和工作池执行位置。
bool GcDirectoryTask::yieldAtQuota() {
  // 未达到当前配额时保留已用计数，继续现有遍历。
  if (spent_ < manager_.config_.gc().gc_directory_quota()) return false;
  // Rotate when another task waits for a worker, or a hot shrink left more permits held than
  // allowed; otherwise keep the in-memory units and renew. A renewal also needs a session view
  // dispatch would accept, as the task bounds its staleness by a quota.
  // 按当前配置复查派发条件，此处不替换本次执行沿用的会话模式和快照。
  const auto view = manager_.sessionView();
  // 查询管理器共享的许可池，判断其他目录任务的调度压力。
  const auto &permits = manager_.directoryPermits_;
  // 有作业等开工、缩容超额或内存快照不可用时都要交回队列。
  if (permits.queued() || permits.overLimit() || (view.memory && !view.snapshot)) return true;
  // 无需轮换时从零计算下一份配额，保留现有单元和路径栈。
  spent_ = 0;
  // Only root retirement reads the task key otherwise. Check it once per quota, so an execution
  // whose task moved to another node or was removed does not run the rest of a large tree.
  // 续期后首个领工者复查原任务键是否存在，其他在途批次不会等待复查结果。
  checkTask_ = true;
  // 返回假表示可以沿用本次执行，不触发停止。
  return false;
}

// 启动根单元并在所有参与协程结束后汇总本轮结果。
CoTryTask<GcDirectoryTask::End> GcDirectoryTask::Tree::run() {
  // 取得当前执行器的保活引用，供稍后增派的协程调度。
  executor_ = folly::getKeepAliveToken(co_await folly::coro::co_current_executor);
  // 初始栈只有已摘除的根，没有父项且尚未划出名称区间。
  ready_.push_back(&addUnit({{root_.dir, root_.info.origPath, std::nullopt}}, Scope{}));
  // The guard keeps join unconditional: destroying a scope with started lanes aborts the process.
  // 基础协程直接驱动遍历，异常也要转成状态才能继续等待辅助协程。
  co_await guardedLane(true);
  // 等所有借用树内节点的协程退出，之后才可无锁读取最终状态。
  co_await lanes_.joinAsync();
  // 任一协程失败都优先返回首个错误。
  if (error_) co_return makeError(std::move(*error_));
  // 未显式设置结束原因时按停止处理，例如配置关闭了回收。
  co_return end_.value_or(End::Stopped);
}

// 在树锁外执行一批工作，事务冲突时从同一单元重新尝试。
CoTryTask<GcDirectoryTask::BatchResult> GcDirectoryTask::Tree::runBatch(Work &work) {
  // 复制领取时的视图，重试更新快照不会改动其他在途批次。
  auto sessions = work.sessions;
  // runReadWrite 最多重试十次，遇到提交结果不确定的事务错误也可能重放整个回调。
  auto result = co_await manager_.runReadWrite([&](IReadWriteTransaction &txn) -> CoTryTask<BatchResult> {
    // Every attempt checks sessions against the newest snapshot.
    // 内存模式每次尝试都可采用更新的完整会话扫描。
    if (sessions.memory) {
      // 从会话管理器取得当前发布的快照。
      auto latest = manager_.sessionManager_->snapshot();
      // 只用更高代次替换，快照暂缺时保留已有引用。
      if (latest && latest->generation > sessions.snapshot->generation) sessions.snapshot = std::move(latest);
    }
    // 每次重试都刷新是否检查写会话的开关。
    sessions.check = manager_.config_.gc().check_session();
    // 重建尝试对象，前次未确认的游标、文件列表和统计不会泄漏。
    Attempt attempt(task_, root_, txn, *work.unit, work.budget, sessions, work.checkTask);
    // 将本次结果交给事务包装器，提交失败时仍可被丢弃。
    co_return co_await attempt.run();
  });
  // 不论事务成败都先归还临时许可，让其他树无需等待本树合并结果。
  work.extra.reset();  // A waiting tree can start while other batches of this task are still running.
  // 仅成功批次带回实际采用的快照，由发布方再次比较代次。
  if (result) result->snapshot = std::move(sessions.snapshot);
  // 把确认结果或最终错误交给当前协程在树锁内合并。
  co_return result;
}

// 把路径和分工移入树拥有的稳定节点，供就绪队列借用地址。
GcDirectoryTask::Unit &GcDirectoryTask::Tree::addUnit(std::vector<Frame> stack, Scope scope) {
  // 分配本轮唯一编号，删除旧单元也不复用编号。
  const auto id = nextUnit_++;
  // 在有序表内构造单元并返回节点引用，后续插入不改变该地址。
  return units_.emplace(id, Unit{id, std::move(stack), std::move(scope)}).first->second;
}

// 统一判断能否继续派发批次或增开协程。
bool GcDirectoryTask::Tree::stopping() const {
  // 基础协程退出、已有错误或结论、管理器停止及动态停用都会阻止新工作。
  return closing_ || error_ || end_ || manager_.stop_ || !manager_.config_.gc().enable();
}

// 在调度状态改变后唤醒等候者重新判断是否可领工。
void GcDirectoryTask::Tree::notify() {
  // 先取走整批等待指针再逐个通知，避免重复访问已恢复协程的局部对象。
  for (auto *waiter : std::exchange(waiters_, {})) waiter->post();
}

// 在共享目录中挑选下一次采样的目标。
GcDirectoryTask::Tree::Shared *GcDirectoryTask::Tree::frontier() {
  // The shallowest directory first: its units are the largest.
  // 空指针表示尚无可继续分段的目录。
  Shared *best = nullptr;
  // 遍历本轮仍在共享的目录，比较路径深度。
  for (auto &[id, dir] : shared_) {
    // 已采完或正由其他协程锁外采样的目录都跳过。
    if (dir.frontierDone || dir.extending) continue;
    // 优先选择更浅的路径，同深度保留先遇到的目录。
    if (!best || dir.path.size() < best->path.size()) best = &dir;
  }
  // 返回的节点只在锁保护下选用，放锁前由采样方标记占用。
  return best;
}

// 根据可领取工作和池中余量补充辅助协程。
void GcDirectoryTask::Tree::spawn() {
  // 收尾期间不再向异步作用域添加协程。
  if (stopping()) return;
  // 每个已就绪单元可立即供一个协程领取。
  size_t demand = ready_.size();
  // 每个还可独立采样的目录再计一份需求，正在采样的除外。
  for (const auto &[id, dir] : shared_) demand += !dir.frontierDone && !dir.extending;
  // 已在找活或已排定的协程足够时无需增派。
  if (demand <= searching_) return;
  // Only spare permits: a base request of another tree gets every returned permit first.
  // 按缺口与空闲许可数的较小值调度，此处尚未占用名额。
  auto lanes = std::min(demand - searching_, manager_.directoryPermits_.available());
  // 每轮将一个辅助协程交给当前树的执行器。
  for (; lanes; --lanes) {
    // 启动前先计数，避免下一次调度重复填补同一缺口。
    ++searching_;
    // 纳入异步作用域，保证树退出前能等到该协程。
    lanes_.add(guardedLane(false).scheduleOn(executor_));
  }
}

// 从单元仍负责的最浅层起尝试分出一段尚未处理的名称。
void GcDirectoryTask::Tree::donate(Unit &unit) {
  // 每次考虑拆分时读取当前最小工作量。
  const auto threshold = manager_.config_.gc().gc_directory_split_threshold();
  // 阈值调为零只阻止本次拆分，已共享的目录仍可继续采样和派发区间。
  if (!threshold) return;  // Splitting is disabled: every tree runs as a single DFS.
  // 直接调整本单元的上界，领取下一批时立即生效。
  auto &stack = unit.stack;
  // 根单元从栈底开始，分段单元不得把基目录以上的祖先分给别人。
  for (size_t level = unit.scope.base ? unit.scope.base - 1 : 0; level < stack.size(); ++level) {
    // 本层的工作量和连续前缀共同决定是否可以拆分。
    auto &frame = stack[level];
    // A small subtree stays with this unit: a split costs transactions for the shared directory.
    // 工作量小的层跳过，继续查看更深的候选层。
    if (frame.work < threshold) continue;
    // 尚无切分点、已无后缀或已到闭上界时都没有可交出的区间。
    if (frame.cursor.empty() || !frame.tail || (frame.bound && frame.cursor >= *frame.bound)) continue;
    // 只复制到分割层，原单元当前深入的子树仍归原单元处理。
    std::vector<Frame> path(stack.begin(), stack.begin() + level + 1);
    // 新单元靠开下界限定起点，不继承原单元的处理游标。
    path.back().cursor.clear();
    // 新区间尚未实际列举，先允许它继续探索后缀。
    path.back().tail = true;
    // 新单元从零累计分割层的工作量。
    path.back().work = 0;  // The new unit counts its own names.
    // 已有上界时可直接把剩余区间整个交出，无需再采样。
    if (frame.bound) {
      // Hand out (cursor, bound] directly. The directory is already shared, so its owner waits for it.
      // 根据目录编号找到负责等待所有分段的共享记录。
      auto it = shared_.find(frame.dir);
      // 有界层必须关联共享目录，否则无法通知所有者收尾。
      if (it == shared_.end()) {
        // 报告分工状态不一致，停止本树继续派发。
        fail(Status(MetaCode::kInconsistent, "GC unit bound outside a shared directory"));
        // 保留原范围退出，不创建无人跟踪的分段。
        return;
      }
      // 新增一个尚未完成的区间，阻止所有者提前恢复。
      ++it->second.outstanding;
      // 新单元排除当前游标并继承原上界，接手其间的全部名称。
      ready_.push_back(&addUnit(std::move(path), Scope{level + 1, frame.cursor}));
    // 无上界时首次开放共享，由后续采样逐段确定范围。
    } else {
      // Lanes cut the names after the cursor into units without another read here.
      // 共享路径模板暂不限定右端点，每个样本单独设置上界。
      path.back().bound.reset();
      // 记住原所有者和已处理末名，后续从该名称之后开始采样。
      shared_.emplace(frame.dir, Shared{.owner = &unit, .path = std::move(path), .frontier = frame.cursor});
    }
    // 原单元只保留到游标为止的前缀，与交出的开下界相接。
    frame.bound = frame.cursor;
    // 每次只拆最浅的合适层，避免同时复制多条路径。
    return;
  }
}

// 检查是否可以结束共享并把整目录交还所有者。
void GcDirectoryTask::Tree::release(Shared &dir) {
  // 所有者未停放、采样未结束或仍有未完区间时都不能恢复。
  if (!dir.ownerParked || !dir.frontierDone || dir.extending || dir.outstanding) return;
  // 在移除共享记录前取出由单元表持有的所有者指针。
  auto *owner = dir.owner;
  // 用共享路径深度定位原先受上界限制的那一层。
  auto &frame = owner->stack[dir.path.size() - 1];
  // The owner lists the whole directory again, covering insertions behind the frontier, then removes it.
  // 清除上界，下一次从头列举整目录以捕获分段后的插入。
  frame.bound.reset();
  // 重置后缀提示，重新根据完整列举判断还有没有工作。
  frame.tail = true;
  // 删除共享记录后不能再访问传入的目录引用。
  shared_.erase(frame.dir);
  // 原所有者重新进入就绪队列，只有它能最终删除该目录。
  ready_.push_back(owner);
}

// 在共享目录的已分配末名之后采样一页，为新单元划出闭上界。
CoTask<void> GcDirectoryTask::Tree::extend(Shared &dir, std::unique_lock<folly::coro::Mutex> &lock) {
  // The map node stays: an extending directory is not released, and the tree outlives its lanes.
  // 放锁前标明采样中，其他协程不能重复扩展或释放这个节点。
  dir.extending = true;
  // 把锁外采样也计作在途工作，避免基础协程误判停滞。
  ++inflight_;
  // 复制目标目录编号，锁外读取不依赖其他可变调度字段。
  const auto id = dir.path.back().dir;
  // 保存本次开下界，返回后同时用于构造新区间。
  const auto after = dir.frontier;
  // 读取数据库期间允许其他协程领工及合并提交结果。
  lock.unlock();
  // Only the names define bounds. A failed or empty sample only ends the frontier: the owner's full
  // listing covers whatever is left.
  // 用独立只读事务确定名称边界，删除时还会在读写事务内核验。
  auto txn = manager_.kvEngine_->createReadonlyTransaction();
  // 从末名之后尽量读满一批目录项，不附加载入子 inode。
  auto page = co_await DirEntryList::snapshotLoad(*txn, id, after, static_cast<int32_t>(batchLimit()), false, 0, true);
  // 等待重新取得树锁，再发布采样结果。
  co_await mutex_.co_lock();
  // 让调用者的锁对象接管已获得的锁，避免重复加锁。
  lock = std::unique_lock<folly::coro::Mutex>(mutex_, std::adopt_lock);
  // 本次锁外读取已结束，从在途数中扣除。
  --inflight_;
  // 解除采样占用，接下来在锁内决定是否还有后续区间。
  dir.extending = false;
  // 采样失败只记录告警，所有者最终仍会扫描完整目录。
  if (!page) XLOGF(WARN, "GC directory {} sample after the frontier failed: {}", id, page.error());
  // 读取失败或空页都无法提供有效的新上界。
  if (!page || page->entries.empty()) {
    // 结束后缀采样，剩余名称交由所有者兜底。
    dir.frontierDone = true;
  // 有样本时只取名称边界，实际条目由新单元重新读取。
  } else {
    // 每个分段独立持有路径，避免共享可变游标。
    auto path = dir.path;
    // 页尾名称归本单元负责，成为包含在内的右端点。
    path.back().bound = page->entries.back().name;
    // 把从旧末名之后到新末名为止的区间加入就绪队列。
    ready_.push_back(&addUnit(std::move(path), Scope{dir.path.size(), after}));
    // 登记新单元，直到它报告区间清空才能解除共享。
    ++dir.outstanding;
    // 下一次采样排除本页末名，避免相邻区间重叠。
    dir.frontier = page->entries.back().name;
    // 没有更多页时停止采样，但仍要等待已分配单元。
    dir.frontierDone = !page->more;
  }
  // 空页或错误可能使最后一个等待条件消失，尝试恢复所有者。
  release(dir);
  // 按新增的工作量补充辅助协程。
  spawn();
  // 唤醒等待者，让它重新检查就绪队列和停止条件。
  notify();
}

// 在树锁内领取一个批次，需要时暂时放锁采样或等待在途工作。
CoTask<std::optional<GcDirectoryTask::Tree::Work>> GcDirectoryTask::Tree::next(bool base, bool spawned) {
  // 串行检查就绪队列、分段状态和本任务的配额计数。
  auto lock = co_await mutex_.co_scoped_lock();
  // 新派辅助协程已由 spawn 计数，其余每次进入都要登记。
  if (!spawned) ++searching_;
  // Counted down under the lock at every return, not by a scope guard: extend() releases the lock,
  // and a lane that throws there fails the tree, so its count no longer matters.
  // 用局部句柄托管临时许可，未领到工作就随退出归还。
  std::optional<GcDirectoryPermits::Permit> extra;
  // 基础协程已有长期许可，辅助协程每批都必须重新竞争空位。
  if (!base && !(extra = manager_.directoryPermits_.tryBorrow())) {
    // 借用失败时撤销找活登记，后续调度可重新补位。
    --searching_;
    // 不排队等临时名额，避免拖住基础申请。
    co_return std::nullopt;
  }
  // 每次采样或被唤醒后重新选工作，记录本次领工是否已主动采样。
  for (bool sampled = false;;) {
    // 收尾时不再选择新的采样目录。
    auto *dir = stopping() ? nullptr : frontier();
    // Sample one more unit before taking a ready one while other lanes could run it, so a unit
    // that just handed out its names does not keep the lanes busy with itself alone.
    // 无现成工作时先采样，有工作但不足以分给可用协程时也可预取一次。
    if (dir && (ready_.empty() || (!sampled && ready_.size() < searching_ + manager_.directoryPermits_.available()))) {
      // 标记已主动采样，防止还有就绪工作时持续预取。
      sampled = true;
      // 采样会释放并重获锁，期间其他协程可能改变就绪队列。
      co_await extend(*dir, lock);
      // 回到循环重新选目录，不再使用可能已释放的共享节点。
      continue;
    }
    // 优先服从停止信号，即使仍有就绪单元也不再派发。
    if (stopping()) {
      // Batches and samples in flight finish on their own and find nothing more: run() joins them.
      // A lane that died with its batch in flight cannot hold the base lane here.
      // 基础协程离开前关闭增派入口，让异步作用域可以安全汇合。
      if (base) closing_ = true;
      // 转到统一退出路径扣减找活计数。
      break;
    // 有就绪单元时将队首独占交给本批。
    } else if (!ready_.empty()) {
      // 取出由单元表保持存活的指针。
      auto *unit = ready_.front();
      // 从可领取集合移除，防止另一个协程同时推进同一栈。
      ready_.pop_front();
      // 在交还树锁前登记即将启动的事务。
      ++inflight_;
      // 从寻找工作转为执行批次。
      --searching_;
      // Batches started together may pass the quota boundary; a single lane stops right at it.
      // 热读任务配额，允许配置在两次领取之间改变。
      const auto quota = manager_.config_.gc().gc_directory_quota();
      // 仅已合并的批次计入用量，并行批次可能共用同一剩余额度。
      const auto spent = task_.spent_;
      // 预算取单批上限和剩余额度的较小值，已达限时以一条保底并避免下溢。
      const auto budget = std::min(batchLimit(), quota > spent ? quota - spent : 1);
      // 移交临时许可并复制会话视图，只有首个领取者取走续期复查标记。
      co_return Work{unit, budget, task_.sessions_, std::move(extra), std::exchange(task_.checkTask_, false)};
    // 辅助协程没有现成工作就退出，不占用借来的许可等待。
    } else if (!base) {
      // 走统一收尾路径，局部许可随返回释放。
      break;
    // 基础协程无工作也无在途操作时，不会再有完成通知。
    } else if (!inflight_) {
      // A parked owner resumes as soon as its last unit finishes, so some unit is always runnable.
      // 记录单元停滞错误，避免永久等待无法恢复的所有者。
      fail(Status(MetaCode::kInconsistent, "GC directory units stalled"));
      // 阻止再派发协程，准备汇合退出。
      closing_ = true;
      // 结束寻找工作并向基础协程报告无批次。
      break;
    }
    // 为这一次等待在协程帧上创建独立通知对象。
    folly::coro::Baton baton;
    // 在锁内先登记地址，避免放锁后错过完成通知。
    waiters_.push_back(&baton);
    // 让其他协程能够取得树锁、合并结果并唤醒本协程。
    lock.unlock();
    // 等待状态改变，通知本身并不保证已经有可领取单元。
    co_await baton;
    // 恢复后先重新加锁才能检查在途数和队列。
    co_await mutex_.co_lock();
    // 把锁交还给作用域对象，后续循环或返回仍按原方式解锁。
    lock = std::unique_lock<folly::coro::Mutex>(mutex_, std::adopt_lock);
  }
  // 所有未领工的循环退出路径都要撤销本次登记。
  --searching_;
  // 空值通知当前协程结束，仍在局部的临时许可自动归还。
  co_return std::nullopt;
}

// 在树锁内消费一次批次结果，统一处理单元去向和等待者通知。
void GcDirectoryTask::Tree::complete(Unit &unit, Result<BatchResult> batch) {
  // 成败都表示这次锁外事务已经结束。
  --inflight_;
  // 让错误早退和每个调度分支都执行相同的收尾动作。
  SCOPE_EXIT {
    // 根据合并后的需求补位，已有结束原因时不会再启动协程。
    spawn();
    // 即使批次失败也要唤醒基础协程，让它观察错误退出。
    notify();
  };
  // 最终失败的事务没有可接纳的栈和统计。
  if (!batch) {
    // 保留首个失败状态，其他在途协程会在下次领工时停止。
    fail(std::move(batch.error()));
    // 不再派发失败单元，下一次执行从持久树恢复。
    return;
  }
  // 即使其他协程已请求停止，也要计入本批已确认的修改。
  task_.publish(*batch);
  // 周期到达时记录当前根累计进度和此刻仍在表中的单元数。
  if (task_.progressDue(true)) task_.progressEvent(root_, "progress").addField("units", units_.size()).log();
  // Checked for every outcome: a batch that invalidates shared work spends quota as well.
  // 每个成功批次都检查累计用量，先登记轮换请求，后续 Gone 或 TreeDone 仍可覆盖它。
  if (task_.yieldAtQuota()) stop(End::Stopped);

  // 用已确认的路径栈替换旧栈，后续分段只依据该版本。
  unit.stack = std::move(batch->stack);
  // The batch counts toward every level the unit still owns. A level entered during the batch gets
  // the whole batch, at most one batch more than it did.
  // 从基目录或根开始更新仍保留的各层，排除仅供校验的祖先。
  for (size_t level = unit.scope.base ? unit.scope.base - 1 : 0; level < unit.stack.size(); ++level) {
    // 整批工作量都计入拆分估算，新进入的层可能多计至多一批。
    unit.stack[level].work += batch->processed;
  }
  // 按批次结论区分整树结束、分段交还和继续遍历。
  switch (batch->outcome) {
    // 原队列已失去任务，不能再写回或执行剩余根。
    case Outcome::Gone:
      // 用最高优先级阻止其他结束原因触发交接。
      stop(End::Gone);
      break;
    // 当前根已完成，即使同时到达轮换点也可结束此根。
    case Outcome::TreeDone:
      // 通知外层在汇合后推进到下一根。
      stop(End::TreeDone);
      break;
    // 共享路径变化使其他单元的栈也不再可靠。
    case Outcome::Replan:
      // 请求放弃整轮分工，已提交的删除仍然有效。
      stop(End::Replan);  // Every unit is dropped; the tree keeps the progress.
      break;
    // 此单元只负责一个名称区间，清空后不删除基目录。
    case Outcome::RangeDone: {
      // 按从一计数的基目录深度查找共享记录。
      auto it = shared_.find(unit.stack[unit.scope.base - 1].dir);
      // 缺少共享记录就无法把完成通知交给所有者。
      if (it == shared_.end()) {
        // 以元数据不一致结束本轮，避免继续使用失配的单元。
        fail(Status(MetaCode::kInconsistent, "GC unit without a shared base directory"));
        break;
      }
      // 本区间已结束，减少所有者仍需等待的分段数。
      --it->second.outstanding;
      // 从所有权表销毁该单元，此后不能再解引用它。
      units_.erase(unit.id);
      // 若这是最后一个区间，尝试把已停放的所有者重新入队。
      release(it->second);
      break;
    }
    // 所有者已完成保留范围，但还不能据此认定整目录为空。
    case Outcome::Parked: {
      // 栈顶就是等待其余区间结束的共享目录。
      auto it = shared_.find(unit.stack.back().dir);
      // 只有登记的所有者可以停放，普通分段应报告区间完成。
      if (it == shared_.end() || it->second.owner != &unit) {
        // 记录所有权不一致，防止错误恢复另一个单元。
        fail(Status(MetaCode::kInconsistent, "GC unit parked outside its shared directory"));
        break;
      }
      // 保留所有者及其路径栈，暂不加入就绪队列。
      it->second.ownerParked = true;
      // 其他分段可能先于所有者完成，因此此处也要检查恢复条件。
      release(it->second);
      break;
    }
    // 单元还可继续，视其他协程是否缺少工作决定是否拆分。
    case Outcome::Continue: {
      // Hand out work only to lanes that would otherwise stay idle: an idle lane of this task, or a
      // spare permit. Units already available or still to be sampled are enough for them.
      // 先排除当前单元，检查是否另有就绪单元或可继续采样的目录。
      const bool supplied = !ready_.empty() || std::any_of(shared_.begin(), shared_.end(), [](const auto &d) {
        // 尚未采完的目录也算潜在供应，包括正在采样的目录。
        return !d.second.frontierDone;
      });
      // 先让原单元回到队尾，后续拆分只收窄它负责的上界。
      ready_.push_back(&unit);
      // Each shared directory keeps its owner's stack; the cap bounds the copies a deep chain of
      // single subdirectories could otherwise accumulate. Without it, the unit just goes deeper.
      // 缺少其他工作、仍可运行且共享目录未达上限时才考虑拆分。
      if (!supplied && !stopping() && shared_.size() < kMaxSharedDirectories &&
          // 还需有正在找工作的协程或可借名额，否则保留串行遍历。
          (searching_ || manager_.directoryPermits_.available()))
        // 尝试交出最浅的合适后缀，找不到就沿原栈继续。
        donate(unit);
      break;
    }
  }
}

// 同一协程反复领工、锁外跑事务、锁内合并，直到调度器拒绝新批次。
CoTask<void> GcDirectoryTask::Tree::lane(bool base) {
  // 仅首次进入时区分已由调度器计数的辅助协程。
  for (bool first = true;; first = false) {
    // Let sibling lanes claim work between batches even when a transaction completes inline.
    // 后续批次前主动重新排队，避免同步完成的事务连续独占执行器。
    if (!first) co_await folly::coro::co_reschedule_on_current_executor;
    // 基础协程可等待工作，首次启动的辅助协程无需重复登记。
    auto work = co_await next(base, !base && first);
    // 没有批次表示应退出，基础协程随后负责等待其他协程。
    if (!work) co_return;
    // 运行事务期间不持有树锁，其他单元可以并行读写。
    auto batch = co_await runBatch(*work);
    // 提交或失败后重新取得树锁，串行更新共享分工与配额。
    auto lock = co_await mutex_.co_scoped_lock();
    // 交出本批结果，区间完成时该调用可能销毁对应单元。
    complete(*work->unit, std::move(batch));
  }
}

// 在协程最外层接住异常，避免基础协程跳过汇合或等待失联的批次。
CoTask<void> GcDirectoryTask::Tree::guardedLane(bool base) {
  // 把协程异常保存在结果中，普通事务错误已由 complete 处理。
  auto result = co_await folly::coro::co_awaitTry(lane(base));
  // 正常退出不改变既有调度结论。
  if (!result.hasException()) co_return;
  // The lane may have left its batch counted in flight or its unit out of the queues. Fail the task:
  // the other lanes stop instead of waiting for it, and the next attempt starts from the durable tree.
  // 异常可能发生在锁外，先取得树锁再记录失败并通知。
  auto lock = co_await mutex_.co_scoped_lock();
  // 基础协程异常退出时立即阻止增派。
  if (base) closing_ = true;
  // 将异常信息转成任务错误，让队列按失败路径处理。
  fail(Status(StatusCode::kUnknown,
              fmt::format("GC directory lane threw: {}", result.exception().what().toStdString())));
  // 唤醒可能还在等本批完成的协程，它会优先检查错误。
  notify();
}

// 将仍属本队列的剩余根交回执行分片或延迟重试队列。
CoTryTask<void> GcQueues::requeueDirectory(const Entry &entry, Type type, const GcDirectoryItem *root) {
  // finish 将写后继和删源放在同一事务，失败后保留在途登记，退避重试交接直至成功或停机。
  co_return co_await finish(entry, [&](IReadWriteTransaction &txn) -> CoTryTask<void> {
    // 重读最新任务，避免从派发时的旧副本恢复已完成的根。
    auto value = co_await txn.get(entry.taskKey);
    // 读取异常交给外层事务和交接重试处理。
    CO_RETURN_ON_ERROR(value);
    // 源键已消失就不再追加，兼容迁移和提交回执丢失。
    if (!*value) co_return Void{};
    // 结合键和值恢复当前持久载荷，保留未完成根的原有顺序。
    auto current = decode(entry.taskKey, **value);
    // 解码失败时阻止删除源记录。
    CO_RETURN_ON_ERROR(current);
    // A root retired by an ambiguous commit is no longer first; its progress has no record to update.
    // 仅目录载荷具备可供更新的根进度。
    auto *task = std::get_if<GcDirectory>(&current->payload);
    // 只有提供了进度且最新首根身份仍一致时才能覆盖，防止误写下一根。
    if (root && task && !task->directories.empty() && task->directories.front().dir == root->dir) {
      // 只更新匹配根的累计统计，其他字段沿用持久版本。
      task->directories.front().progress = root->progress;
    }
    // 执行失败时按配置的延迟安排重试，不立即占用执行分片。
    if (type == Type::Retry) co_return co_await retry(txn, current->payload);
    // 正常轮换沿用原队列编号，把剩余载荷追加到同一分片尾部。
    co_return co_await append(txn, type, current->payload, std::nullopt, entry.queueId);
  });
}

// 在一次读写事务回调中推进遍历，并把衍生的文件任务一并写入。
CoTryTask<GcDirectoryTask::BatchResult> GcDirectoryTask::Attempt::run() {
  // 仅配额续期后指定的批次在遍历前检查任务是否仍在。
  if (checkTask_) {
    // A tracked read: a move committed while this batch runs makes it retry and stop here.
    // 用带冲突跟踪的读取发现任务迁移，避免继续按旧归属修改。
    auto value = co_await txn_.get(entry_.taskKey);
    // 读键失败时不把错误误认成任务消失。
    CO_RETURN_ON_ERROR(value);
    // 缺键可能是迁移，也可能是最后一根已在先前提交中删除。
    if (!*value) {
      // After a lost reply that retired the last root, the root inode is gone as well.
      // 再查根 inode 区分任务消失时根是否仍在。
      auto root = co_await Inode::load(txn_, root_.dir);
      // 根读取失败时保留错误供事务层决定是否重试。
      CO_RETURN_ON_ERROR(root);
      // 把根是否也已消失交给任务结束判定。
      taskGone(!root->has_value());
      // 已无本地任务可推进，跳过用户查询和目录遍历。
      co_return std::move(result_);
    }
  }
  // 按发起删除的用户加载组信息，供递归权限判断使用。
  auto user = co_await manager_.getGcUser(root_.info.user);
  // getGcUser 遇认证失败时以同号组补出用户属性，其他查询错误才中止本次尝试。
  CO_RETURN_ON_ERROR(user);
  // 本次访问的所有后代使用同一份用户属性。
  user_ = std::move(*user);

  // One transaction continues across directories. Descents do not consume the entry budget;
  // bound navigation separately so a deep chain cannot keep a read-only transaction open.
  // 为不消耗条目配额的下降操作单设步数上限，限制深链上的事务长度。
  const auto maxSteps = 2 * limit_ + 1;
  // 每轮推进一次遍历，步数或处理量任一到限就结束本批。
  for (size_t step = 0; step < maxSteps && result_.processed < limit_; ++step) {
    // 停机或动态关闭时停止继续取项，已准备的文件任务仍需写入。
    if (manager_.stop_ || !manager_.config_.gc().enable()) break;
    // 第一步允许尝试推进，之后按一秒软期限结束本轮。
    if (step && RelativeTime::now() >= deadline_) break;
    // 路径校验或子项处理失败时将整次尝试交给事务层。
    CO_RETURN_ON_ERROR(co_await advance());
    // 已有区间或整树结论时不再推进，保留该结论。
    if (stopped()) break;
  }
  // 正好耗尽预算时探测有界范围是否已空，省去下一次完整验证。
  if (result_.processed >= limit_) CO_RETURN_ON_ERROR(co_await checkDrained());
  // 刷入队列会移走文件列表，先按优先级保存数量。
  result_.files = GcQueues::countFiles(files_);
  // 同事务写入文件执行批次，失败时不单独提交元数据删除。
  CO_RETURN_ON_ERROR(co_await queues_.flush(txn_, files_));
  // 返回待确认结果，外层还要提交本次读写事务。
  co_return std::move(result_);
}

// 判断指定栈层是否仍有本事务可继续消费的缓存内容。
bool GcDirectoryTask::Attempt::hasPendingPage(size_t index) const {
  // 尚未分配页槽或页已清除都表示需要重新列举。
  if (index >= pages_.size() || !pages_[index]) return false;
  // 只检查本层的两个进度位置，不把其他层的缓存算入。
  const auto &page = *pages_[index];
  // 尚有未扫条目或待进入的目录时都不能丢弃该页。
  return page.next < page.entries.size() || page.nextDir < page.dirs.size();
}

// 根据当前层的分工从责任范围起点重新读取仍存在的名称。
CoTryTask<DirEntryList> GcDirectoryTask::Attempt::listCurrent(size_t index, size_t limit) {
  // 取本次尝试的栈帧，不能直接使用调度器的旧栈。
  const auto &frame = result_.stack[index];
  // Only the base directory has a lower bound, and it always has an upper bound.
  // 有上界表示只读分段，或只读所有者暂留的前缀。
  if (frame.bound) {
    // 只有单元基目录使用分配的开下界，更深层的前缀从头读取。
    const std::string_view lo = index + 1 == scope_.base ? std::string_view(scope_.lo) : std::string_view();
    // 读左开右闭区间并跟踪读冲突，限制最多返回指定条数。
    co_return co_await DirEntryList::loadRange(txn_, frame.dir, lo, *frame.bound, static_cast<int32_t>(limit));
  }
  // 无上界时始终从目录开头读，能发现游标之前新插入的名称。
  co_return co_await DirEntryList::load(txn_, frame.dir, "", static_cast<int32_t>(limit));
}

// 在批次用完预算时以一次探测判断有界工作能否当场结束。
CoTryTask<void> GcDirectoryTask::Attempt::checkDrained() {
  // Typically a unit of one batch of names: without this read, a further transaction would
  // validate the whole path again only to find the range empty.
  // 按当前栈深判断顶层是否就是分段的基目录。
  const auto depth = result_.stack.size();
  // 已有结论、路径未全验证或缓存仍有待办时不能据新读结果结束区间。
  if (stopped() || validatedPath_.size() != depth || hasPendingPage(depth - 1)) co_return Void{};
  // 普通无界目录还要走删除流程，不能用区间完成替代。
  if (depth != scope_.base && !result_.stack.back().bound) co_return Void{};
  // 只需探测责任范围内是否还存在至少一个名称。
  auto rest = co_await listCurrent(depth - 1, 1);
  // 探测错误要中止本次尝试，不能当成空范围。
  CO_RETURN_ON_ERROR(rest);
  // 有条目或仍有后续页时保留继续遍历的结论。
  if (!rest->entries.empty() || rest->more) co_return Void{};
  // 基目录区间清空即可交还，所有者清完前缀则停放等待。
  result_.outcome = depth == scope_.base ? Outcome::RangeDone : Outcome::Parked;
  // 把结论保留在批次结果中，待提交后再调度。
  co_return Void{};
}

// 计算可安全交出后缀的切分点，避免跨过先遇到但尚未进入的目录。
void GcDirectoryTask::Attempt::advanceCursor(size_t index) {
  // 读取原层的页，即使本步已下钻也不能误用新栈顶。
  const auto &page = *pages_[index];
  // Every directory the scan has seen is in `dirs`, and they are entered in order. The handled
  // prefix ends at the first leaf not handled yet or the first directory not entered yet.
  // 取未扫描位置和首个待进入目录下标中较小者，作为连续前缀的开终点。
  const auto end = std::min(page.next, page.nextDir < page.dirs.size() ? page.dirs[page.nextDir] : page.entries.size());
  // 前缀为空时没有可用于分割的末名，也不能向前索引。
  if (!end) return;
  // 游标属于原栈层，随成功批次传回调度器。
  auto &cursor = result_.stack[index].cursor;
  // 用连续前缀最后一项的名称作候选边界。
  const auto &name = page.entries[end - 1].name;
  // 重新从头读取可能看到更小的名称，游标只向前移动。
  if (cursor < name) cursor = name;
}

// 推进栈顶一层，先确认路径仍有效，再消费目录页或回收空目录。
CoTryTask<void> GcDirectoryTask::Attempt::advance() {
  // 记录进入本步时的深度，子项处理可能改变栈顶。
  const auto depth = result_.stack.size();
  // 按当前路径补齐页槽，保留同一次尝试中仍可复用的祖先页。
  pages_.resize(depth);
  // 只有缺页时才重新列举，返回父层后可接着消费原页。
  if (!pages_[depth - 1]) {
    // 暂存直接列举或并发预读的结果，路径失效时不消费该页。
    Result<DirEntryList> children = DirEntryList{};
    // 整条路径已验证且栈顶持有完整 inode 时可省去重复加载。
    if (validatedPath_.size() == depth && validatedPath_.back()) {
      // 只按剩余预算读取本层，避免为本批无法处理的名称取过大页面。
      children = co_await listCurrent(depth - 1, limit_ - result_.processed);
    // 未验证的后缀和仅凭权限副本通过的栈顶需要补读。
    } else {
      // All concurrent operations here are reads. Orphan moves and child processing start only after they join.
      // 从未验证的首层开始，至少重读缺少完整 inode 的当前层。
      const auto first = std::min(validatedPath_.size(), depth - 1);
      // 收集待验证各层的只读协程，结果顺序与路径后缀一致。
      std::vector<CoTryTask<LoadedFrame>> loads;
      // 逐层准备读取，跳过本次事务中已核实且无需补读的祖先。
      for (size_t i = first; i < depth; ++i) loads.push_back(loadFrame(i));
      // 路径并发窗口至少为一，限制深路径同时发出的读请求。
      const auto window = std::max<size_t>(1, manager_.config_.gc().gc_directory_path_read_concurrent());
      // 并行等待路径窗口和栈顶目录页，全部读完后才允许迁移或删除。
      auto [frames, page] = co_await folly::coro::collectAll(folly::coro::collectAllWindowed(std::move(loads), window),
                                                             listCurrent(depth - 1, limit_ - result_.processed));
      // 保留无需重验的前缀，补读层由下面的验证重新填充。
      validatedPath_.resize(first);
      // 从浅到深核验身份与权限，必要时在本事务内把受保护项移到孤儿目录。
      auto invalid = co_await validatePathOrPreserveAncestor(frames);
      // 校验或迁移错误会终止本批，预读页不能用于删除。
      CO_RETURN_ON_ERROR(invalid);
      // 根缺失已产生整树结论时无需再处理并发返回的页。
      if (stopped()) co_return Void{};  // rootMissing() ended the tree.
      // 有失效层时必须抛弃依据旧路径读取的数据。
      if (*invalid) {
        // 取首个失效层的零基下标，决定能保留多长的祖先前缀。
        const auto level = **invalid;
        // 路径恢复也消耗一次预算，反复失效不能无限占用当前批次。
        ++result_.processed;
        // 清空旧页，避免从父层缓存再次进入刚失效的名称。
        pages_.clear();
        // Levels this unit alone owns are listed again from their parent. A change at or above a
        // directory shared with other units invalidates their paths too: every unit starts over.
        // 失效点在基目录或其上方，或失效后缀含共享层时，其他单元的路径也可能过期。
        const bool shared = level < scope_.base || std::any_of(result_.stack.begin() + level,
                                                               result_.stack.end(),
                                                               // 有名称上界说明该层已参与分段，不能由本单元独自修复。
                                                               [](const Frame &f) { return f.bound.has_value(); });
        // 共享路径失效需要整个树的协程共同停止。
        if (shared) {
          // 请求外层汇合后从持久根重建所有分工。
          result_.outcome = Outcome::Replan;
        // 只有本单元使用的路径失效时，可以局部回退。
        } else {
          // 去掉失效层及其后代，下一步从仍然有效的父目录重列。
          result_.stack.resize(level);
          // 同步缩短已验证前缀，保留此前通过的层。
          validatedPath_.resize(level);  // Validated before the failure in this same call.
        }
        // 本步不再消费旧栈顶的预读结果。
        co_return Void{};
      }
      // 只有整条路径仍有效时才接纳并发读取的目录页。
      children = std::move(page);
    }
    // 列举失败直接上报，不能把占位空页当成目录已空。
    CO_RETURN_ON_ERROR(children);
    // 接管目录项和续页标志，扫描位置从本页开头开始。
    pages_[depth - 1] = CachedPage{.entries = std::move(children->entries), .more = children->more};
  }

  // Handled pages are dropped below, so an empty page is a fresh listing: here or by enterDirectory().
  // 当前页来自本步列举、下钻预读或尚未消费完的缓存。
  auto &page = *pages_[depth - 1];
  // 已消费完的页会被清除，因此这里的空页来自一次真实列举。
  if (page.entries.empty()) {
    // 空页却声称有后续数据时报告损坏，不能据此删除目录。
    if (page.more) co_return makeError(StatusCode::kDataCorruption, "empty GC directory page with more entries");
    // 栈顶为本单元的基目录时，空页只能证明分配的区间已空。
    if (depth == scope_.base) {
      // 交还该区间，基目录留给所有者处理。
      result_.outcome = Outcome::RangeDone;
    // 非基目录仍有上界时，所有者只看到了自己保留的前缀。
    } else if (result_.stack.back().bound) {
      // 停放当前单元，等其他区间完成后再解除上界。
      result_.outcome = Outcome::Parked;  // Other units still own names here; the owner removes it later.
    // 无界列举确认整目录为空，当前单元才有权尝试删除。
    } else {
      // 用已核验的完整 inode 同事务清理目录及其引用，失败不退栈。
      CO_RETURN_ON_ERROR(co_await removeEmptyDirectory(*validatedPath_.back()));
      // 离开刚处理的目录，若为根则由批次结论结束遍历。
      result_.stack.pop_back();
      // 同步移除对应的验证结果，防止复用于其他同深度目录。
      validatedPath_.pop_back();
      // 丢弃空页，使剩余页槽与父路径重新对齐。
      pages_.pop_back();
    }
    // 空页已产生结论或完成退栈，本步无需扫描子项。
    co_return Void{};
  }

  // 有名称时先处理叶项，再尝试进入一个普通子目录。
  CO_RETURN_ON_ERROR(co_await processChildren(depth - 1));
  // 即使已进入子层，也只推进原层连续处理过的名称前缀。
  advanceCursor(depth - 1);
  // A hint for handing out the rest of this level: whether names after the cursor remain.
  // 下钻可能令栈重新分配，按原深度重新取得父帧。
  auto &frame = result_.stack[depth - 1];
  // 页外还有名称或游标尚未到页尾时，保留可拆分后缀的提示。
  frame.tail = page.more || frame.cursor < page.entries.back().name;
  // List again once handled: removed entries are gone, and the rest of the directory follows.
  // 扫完叶项且已逐个处理或进入所有目录即可丢页，最后进入的子树仍由栈记录。
  if (!hasPendingPage(depth - 1)) pages_[depth - 1].reset();
  // 当前步完成，外层根据预算和批次结论决定是否继续。
  co_return Void{};
}

// 为路径中的一层核对父项身份，并按权限和深度决定是否需要完整 inode。
CoTryTask<GcDirectoryTask::Attempt::LoadedFrame> GcDirectoryTask::Attempt::loadFrame(size_t index) {
  // 读取本次尝试保存的预期目录编号和原父项。
  const auto &frame = result_.stack[index];
  // 默认两项都缺失，调用方按所在层区分缺根和失效边。
  LoadedFrame loaded;
  // 非根层有父项可比对，根已从命名空间摘除只能查 inode。
  if (frame.dentry) {
    // 回到本事务已验证过的层时，先前读取仍提供冲突保护。
    if (index < validatedPath_.size()) {
      // 复用已核验的目录项，仅补充当前层所需的 inode。
      loaded.dentry = frame.dentry;  // Returning to an edge already read in this attempt.
    // 新尝试或未验证的路径不能信任旧栈中的目录项。
    } else {
      // 按父编号和名称重读当前绑定，纳入事务的读冲突范围。
      auto edge = co_await DirEntry::load(txn_, frame.dentry->parent, frame.dentry->name);
      // 数据库读取失败不同于名称已消失，须向上返回错误。
      CO_RETURN_ON_ERROR(edge);
      // 保留当前绑定，后续使用最新的权限副本。
      loaded.dentry = std::move(*edge);
    }
    // 以实际读到的父项对照原路径身份。
    const auto &edge = loaded.dentry;
    // 名称消失、改指其他编号或同名项的 UUID 已变都使旧边失效。
    if (!edge || edge->id != frame.dir || edge->uuid != frame.dentry->uuid) co_return LoadedFrame{};
    // 身份仍匹配却不再是目录属于元数据不一致。
    if (!edge->isDirectory()) co_return makeError(MetaCode::kInconsistent, "GC path entry is not a directory");
    // Namespace operations update a directory's edge and mirrored ACL transactionally.
    // A restricted or legacy edge takes the inode path, including the empty-directory exception.
    // 仅非栈顶祖先可凭镜像权限通过递归删除检查，受限或旧格式条目仍查 inode。
    if (index + 1 < result_.stack.size() && edge->dirAcl && GcManager::directoryAclAllowsGc(*edge->dirAcl, user_, true))
      // 返回只有目录项的结果，验证前缀将为这一层留空槽。
      co_return loaded;
  }
  // 根、当前目录和需要进一步判断权限的祖先都加载完整 inode。
  auto inode = co_await Inode::load(txn_, frame.dir);
  // 传播实际读取错误，只有成功读到空值才走缺失判定。
  CO_RETURN_ON_ERROR(inode);
  // 缺少 inode 时需区分原本就无父项的根与仍有绑定的子目录。
  if (!*inode) {
    // 根可能已随上次提交退队，交给 rootMissing 核对持久任务。
    if (!index) co_return LoadedFrame{};  // Checked against the task by rootMissing().
    // 有效子目录项指向不存在的对象，不能按普通路径变化跳过。
    co_return makeError(MetaCode::kInconsistent, fmt::format("missing GC directory {}", frame.dir));
  }
  // 将完整对象移入结果，供验证、保留或删除使用。
  loaded.inode = std::move(*inode);
  // 交回本层读取结果，写操作等全部并发读结束后再做。
  co_return loaded;
}

// 根 inode 已不存在时，通过持久队首判断能否继续下一根。
CoTryTask<void> GcDirectoryTask::Attempt::rootMissing() {
  // Only the root unit retires the root, after every other unit finished, in a transaction that
  // reads the task key. After a lost reply the key lacks this root, or is gone with the last root;
  // a task that moved to another node is gone here as well.
  // 重读原任务键，核对先前可能已生效但未收到回执的提交。
  auto value = co_await txn_.get(entry_.taskKey);
  // 无法读取任务时不能推断根已完成。
  CO_RETURN_ON_ERROR(value);
  // 原键也消失时还需判断当前根是否为原列表最后一项。
  if (!*value) {
    // 传入根已消失的事实，区分末根完成与整条任务离开。
    taskGone(true);
    // 已得到结束结论，不再尝试解析缺失的任务。
    co_return Void{};
  }
  // 准备读取持久记录中尚未完成的根列表。
  GcDirectory task;
  // 反序列化失败时保留错误，避免把损坏的记录当作已推进。
  if (auto decoded = serde::deserialize(task, **value); !decoded) co_return makeError(std::move(decoded.error()));
  // 空任务或仍引用已消失根的队首都违反根和记录同步移除的约束。
  if (task.directories.empty() || task.directories.front().dir == root_.dir) {
    // 报告不一致，不在此处自行跳过悬空根。
    co_return makeError(MetaCode::kInconsistent, fmt::format("invalid GC directory {}", root_.dir));
  }
  // 队首已经改变，按先前提交已完成当前根处理。
  result_.outcome = Outcome::TreeDone;
  // 由上层消费完成结论，无需重复删除根。
  co_return Void{};
}

// 原任务键消失时判定能否仅记作最后一根完成。
void GcDirectoryTask::Attempt::taskGone(bool rootRetired) {
  // Retiring the last root removes the task with the root inode: a lost reply hid that commit, or
  // the new owner of a moved task retired it. Either way the root is done and nothing is left.
  // Otherwise whoever owns the task now continues from the durable tree.
  // 使用派发时的根顺序，因为当前持久记录已经不可读。
  const auto &roots = entry_.as<GcDirectory>().directories;
  // 仅根已消失且是原末根时记为完成，其他情况停止整个任务以免越权推进。
  result_.outcome = rootRetired && roots.back().dir == root_.dir ? Outcome::TreeDone : Outcome::Gone;
}

// 按路径顺序消费并发读取结果，必要时保留不可删除的祖先并报告断点。
CoTryTask<std::optional<size_t>> GcDirectoryTask::Attempt::validatePathOrPreserveAncestor(
    std::vector<Result<LoadedFrame>> &loaded) {
  // 已验证前缀长度也是并发读取结果在完整路径中的起点。
  const auto first = validatedPath_.size();
  // 从浅到深检查，在首个断点停止，避免处理已经脱离原树的后代。
  for (size_t i = first; i < result_.stack.size(); ++i) {
    // 更新本次尝试的栈帧，成功提交后才会成为单元的新路径。
    auto &frame = result_.stack[i];
    // 以相对下标检查本层读取结果，失败时不再使用更深层的预读。
    CO_RETURN_ON_ERROR(loaded[i - first]);
    // 分开取得可选 inode 和父项，缺失的含义取决于所在层。
    auto &[inode, dentry] = *loaded[i - first];
    // 根的引用来自持久任务，校验条件与普通子目录不同。
    if (i == 0) {
      // 根不存在时不能仅凭缺失认定删除成功。
      if (!inode) {
        // 对照任务键和首根判断完成、迁移或悬空记录。
        CO_RETURN_ON_ERROR(co_await rootMissing());
        // 根的结论已写入批次，无需返回局部回退层号。
        co_return std::nullopt;
      }
      // Root inode and task retire atomically. Preserve a dangling task for repair.
      // 根必须是已无链接且可修改的普通目录，Blob 由独立队列处理。
      if (!inode->isDirectory() || inode->isBlobDir() || inode->nlink || (inode->acl.iflags & FS_IMMUTABLE_FL)) {
        // 不符合摘除状态时拒绝递归清理，保留记录供排查。
        co_return makeError(MetaCode::kInconsistent, fmt::format("invalid GC directory {}", frame.dir));
      }
    // 非根层必须仍由原父目录项连接到本路径。
    } else {
      // 缺失或被替换的父项使这一层成为首个失效点。
      if (!dentry) co_return i;  // loadFrame found a missing or replaced edge.
      // 用本事务核对过的父项更新栈，后续删除按此身份操作。
      frame.dentry = std::move(dentry);
      // 没有完整 inode 表示祖先已通过目录项权限检查。
      if (!inode) {
        // 保存占位使验证前缀与栈下标一致，返回该层时再补读。
        validatedPath_.emplace_back(std::nullopt);
        // 跳过本层的完整对象检查，继续验证后代。
        continue;
      }
      // 已加载的子目录必须是只有一个链接的普通目录。
      if (!inode->isDirectory() || inode->isBlobDir() || inode->nlink != 1 ||
          // 目录内记录的父编号必须与实际指向它的目录项相符。
          inode->asDirectory().parent != frame.dentry->parent ||
          // 若保存了反向名称也要一致，兼容未保存名称的空字段。
          (!inode->asDirectory().name.empty() && inode->asDirectory().name != frame.dentry->name)) {
        // 反向关系异常时停止，避免回收错误的子树。
        co_return makeError(MetaCode::kInconsistent, fmt::format("invalid GC subdirectory {}", frame.dir));
      }
      // 递归权限不足时，未设不可变标志的普通目录若在本事务中确认为空，仍可原地删除。
      auto moved = co_await manager_.moveToOrphanIfNeeded(txn_,
                                                          *frame.dentry,
                                                          *inode,
                                                          user_,
                                                          // 传入父层原路径，迁移审计会再拼上当前名称。
                                                          GcInfo{user_.uid, result_.stack[i - 1].path});
      // 权限检查、判空或迁移写入失败都会使本次尝试失败。
      CO_RETURN_ON_ERROR(moved);
      // 本事务已改写名称绑定，按路径失效返回该层，迁移是否生效仍取决于提交。
      if (*moved) co_return i;
    }
    // 保存完整对象，后续判空删除可以复用同一事务内的验证结果。
    validatedPath_.push_back(std::move(*inode));
  }
  // 所有层均通过，空可选值表示没有需要恢复的断点。
  co_return std::nullopt;
}

// 尝试进入一个目录子项，返回值说明是否已经压入新层。
CoTryTask<bool> GcDirectoryTask::Attempt::enterDirectory(const DirEntry &child) {
  // 记下当前父编号，用于核对子目录的反向引用。
  const auto parent = result_.stack.back().dir;
  // 借用父层原路径，栈扩容前须完成子路径拼接。
  const auto &path = result_.stack.back().path;
  // List the first page along with the inode read: a directory that stays is entered right away,
  // and an empty one is removed without another listing.
  // 并行读取子对象与首页名称，等两者结束才开始可能的迁移写入。
  auto [inode, page] = co_await folly::coro::collectAll(
      // 通过目录项加载 inode，同时检查对象存在且类型匹配。
      child.loadInode(txn_),
      // 按本批剩余额度预读首页，只有实际下钻才消费结果。
      DirEntryList::load(txn_, child.id, "", static_cast<int32_t>(limit_ - result_.processed)));
  // 缺失或类型不符的子对象不能交给目录逻辑。
  CO_RETURN_ON_ERROR(inode);
  // 在任何迁移或摘除前先核对目录记录的父编号。
  if (inode->asDirectory().parent != parent) {
    // 拒绝处理指向其他父目录的对象，防止修改错误的树。
    co_return makeError(MetaCode::kInconsistent, "GC child has a different parent");
  }
  // 根据删除用户权限决定是否保留该项，迁移时使用原父路径记录来源。
  auto moved = co_await manager_.moveToOrphanIfNeeded(txn_, child, *inode, user_, GcInfo{user_.uid, path});
  // 迁移判断或写入失败时终止事务尝试。
  CO_RETURN_ON_ERROR(moved);
  // 已迁移的目录不再属于待清理树，无需使用预读页。
  if (*moved) {
    // 移走一个名称同样消耗一个条目预算。
    ++result_.processed;
    // 返回假让父层继续处理下一个目录。
    co_return false;
  }
  // 仍有目录项却没有链接时拒绝再减计数。
  if (!inode->nlink) co_return makeError(MetaCode::kInconsistent, "GC child is already unlinked");
  // Blob 目录按整体回收，不能沿普通目录路径递归删除。
  if (inode->isBlobDir()) {
    // 走叶项摘除和 Blob 入队流程，忽略预读的子项。
    CO_RETURN_ON_ERROR(co_await unlinkLeaf(child, *inode));
    // 没有压栈，父层可以继续消费本页。
    co_return false;
  }
  // 普通目录应只有一个链接，若记录了反向名称也必须与当前项一致。
  if (inode->nlink != 1 || (!inode->asDirectory().name.empty() && inode->asDirectory().name != child.name)) {
    // 关系异常时拒绝将该层加入遍历路径。
    co_return makeError(MetaCode::kInconsistent, "invalid GC subdirectory");
  }
  // 沿当前祖先链检查目标编号，防止循环引用导致无限下降。
  if (std::any_of(result_.stack.begin(), result_.stack.end(), [&](const auto &f) { return f.dir == child.id; })) {
    // 检出环后返回不一致错误，不再使用该目录页。
    co_return makeError(MetaCode::kInconsistent, "GC directory tree has a cycle");
  }
  // 仅确定要进入普通目录后才需要首页读取成功。
  CO_RETURN_ON_ERROR(page);
  // The tracked parent listing and inode read already protect this path edge in this attempt.
  // 在父帧引用可能因扩容失效前生成子目录的原路径。
  auto childPath = path / child.name;
  // 保存子项身份，供后续跨事务恢复时重新比对。
  result_.stack.push_back({child.id, std::move(childPath), child});
  // 当前事务已核验该对象，下一步无需重新加载。
  validatedPath_.push_back(std::move(*inode));
  // 连同首页和续页标志压栈，空页也可直接用于判空。
  pages_.push_back(CachedPage{.entries = std::move(page->entries), .more = page->more});
  // 告诉父层暂停扫描，下一步先处理新栈顶。
  co_return true;
}

// 对同一页先并行读取不同叶对象并顺序修改，再按名称进入目录。
CoTryTask<void> GcDirectoryTask::Attempt::processChildren(size_t index) {
  // 读取窗口至少为一，限制同批并发加载的叶对象数。
  const auto window = std::max<size_t>(1, manager_.config_.gc().gc_batch_read_concurrent());
  // 统一检查每次继续扫描或写入前是否应交回控制。
  const auto shouldYield = [&] {
    // 预算用尽、管理器停止或回收被关闭都不再开始下一项。
    return result_.processed >= limit_ || manager_.stop_ || !manager_.config_.gc().enable() ||
           // 已有处理进度时再按软期限让出，避免只因等待预读就跳过首项。
           (result_.processed && RelativeTime::now() >= deadline_);
  };
  // Leaves first, so an orphan move or Blob unlink keeps the parent page usable for the next
  // directory child. The scan position survives a descent: the entries it already returned stay
  // in cache instead of being listed again from the start of the directory.
  // 引用保留在双端队列里的父页，压入子页后地址仍有效。
  auto &page = *pages_[index];
  // 从尚未消费的位置继续，局部扫描下标可以先于实际写入位置。
  size_t scan = page.next;
  // 每轮组织一个叶项窗口，直到扫完本页或触发让出条件。
  for (; scan < page.entries.size() && !shouldYield();) {
    // 存放本窗口叶项在原页中的位置，用来对应并发返回结果。
    std::vector<size_t> leaves;
    // 收集只读协程，窗口内不交错执行摘链写入。
    std::vector<CoTryTask<Inode>> loads;
    // 扫描到页尾、窗口满或遇到重复 inode 为止，目录不占叶项窗口。
    for (; scan < page.entries.size() && leaves.size() < window; ++scan) {
      // 按原页顺序取候选项，保留名称与 inode 的绑定。
      const auto &child = page.entries[scan];
      // 目录留到叶项处理后再进入，避免读取过程中改变栈顶。
      if (child.isDirectory()) {
        // 只追加比末项更大的下标，重扫已见区域时避免重复登记。
        if (page.dirs.empty() || page.dirs.back() < scan) page.dirs.push_back(scan);
        // 跳过目录的叶项读取，继续寻找可并发加载的对象。
        continue;
      }
      // A second link to the same inode starts a new window so its read observes the first unlink.
      // 同一 inode 的第二个硬链接留到下一窗口，使其读取能看到第一次减链后的值。
      if (std::any_of(leaves.begin(), leaves.end(), [&](size_t k) { return page.entries[k].id == child.id; })) break;
      // 记录叶项下标，使并发结果能准确匹配原目录项。
      leaves.push_back(scan);
      // 准备按目录项读取并检查 inode 类型，稍后统一等待。
      loads.push_back(child.loadInode(txn_));
    }
    // 本轮只扫到目录时无需等待空窗口，直接转向目录阶段。
    if (loads.empty()) break;
    // 等本窗口的只读操作全部完成，再按输入顺序逐项修改。
    auto loaded = co_await folly::coro::collectAllRange(std::move(loads));
    // 逐个消费结果，让同一事务内的写操作保持先后顺序。
    for (size_t j = 0; j < loaded.size(); ++j) {
      // 预读期间可能发生停机或超时，前一项也可能刚好用完预算。
      if (shouldYield()) {
        // 将未消费的首个叶项留在扫描位置，不能跳到预读窗口末尾。
        page.next = leaves[j];
        // 结束本次子项处理，调用方仍会计算可安全交出的前缀。
        co_return Void{};
      }
      // 取得与当前叶项对应的可修改对象。
      auto &inode = loaded[j];
      // 本项加载失败时终止尝试，之前的修改不会单独提交。
      CO_RETURN_ON_ERROR(inode);
      // 通过同序下标找回原名称，以便迁移或摘除正确的链接。
      const auto &child = page.entries[leaves[j]];
      // 对不可变叶项优先走孤儿保留路径，不能直接递减链接数。
      auto moved = co_await manager_.moveToOrphanIfNeeded(txn_,
                                                          child,
                                                          *inode,
                                                          user_,
                                                          // 用当前父目录原路径和删除用户构造迁移来源信息。
                                                          GcInfo{user_.uid, result_.stack.back().path});
      // 迁移失败时不再尝试用普通摘链替代。
      CO_RETURN_ON_ERROR(moved);
      // 成功移走的项仍由孤儿目录引用，不能继续删除对象。
      if (*moved) {
        // 原树减少一个名称，按一个条目计入本批。
        ++result_.processed;
      // 无需保留时才按正常链接语义摘除。
      } else {
        // 零链接对象仍有目录项属于不一致，拒绝下溢。
        if (!inode->nlink) co_return makeError(MetaCode::kInconsistent, "GC child is already unlinked");
        // 摘除当前链接，最后一个链接才可能触发后续文件回收。
        CO_RETURN_ON_ERROR(co_await unlinkLeaf(child, *inode));
      }
      // 当前名称处理成功才推进页内位置，未消费的预读项不计入。
      page.next = leaves[j] + 1;
    }
  }
  // 补上扫描越过的目录位置，目录本身仍由独立下标跟踪。
  page.next = scan;

  // 按登记顺序逐个处理目录，达到让出条件或真正下钻后暂停。
  while (page.nextDir < page.dirs.size() && !shouldYield()) {
    // 用目录索引映射回原页，区分下钻与已就地处理的子项。
    auto descended = co_await enterDirectory(page.entries[page.dirs[page.nextDir]]);
    // 进入失败时不推进目录位置，错误交给外层事务。
    CO_RETURN_ON_ERROR(descended);
    // 成功接手该子项后先推进父页位置，返回父层时不会重复进入。
    ++page.nextDir;
    // 已压入子层就切换到深度优先处理，否则继续检查下一个目录。
    if (*descended) break;
  }
  // 将本步页内进度留给调用方更新游标和缓存。
  co_return Void{};
}

// 在同一事务内摘除一个叶名称，按剩余链接与类型决定对象去向。
CoTryTask<void> GcDirectoryTask::Attempt::unlinkLeaf(const DirEntry &child, Inode &inode) {
  // 调用处已排除零链接，本次只解除当前名称对应的一次引用。
  --inode.nlink;  // processChildren validated this link before dispatching the leaf.
  // 链接数变化需要按配置时间精度推进 inode 的状态变更时间。
  SetAttr::advanceAuto(inode.ctime, UtcTime::now().castGranularity(manager_.config_.time_granularity()));
  // 清除父目录下的名称绑定，后续对象更新与它一并提交。
  CO_RETURN_ON_ERROR(co_await child.remove(txn_));
  // 本次按摘掉的名称计费，即使其他硬链接仍使对象可达。
  ++result_.processed;
  // 仍有硬链接时不能移除 inode 或安排删块。
  if (inode.nlink) {
    // 写回新的链接数和变更时间，下一窗口能读到更新。
    CO_RETURN_ON_ERROR(co_await inode.store(txn_));  // Other hardlinks still make it reachable.
  // 最后一个链接属于符号链接或特殊对象时无需调度存储删块。
  } else if (inode.isSymlink() || inode.isSpecial()) {
    // 直接在元数据事务内移除该对象。
    CO_RETURN_ON_ERROR(co_await inode.remove(txn_));
  // 最后一个 Blob 目录链接消失时交给专用延迟回收流程。
  } else if (inode.isBlobDir()) {
    // 先保存零链接对象，让后续 Blob 任务仍能读取它。
    CO_RETURN_ON_ERROR(co_await inode.store(txn_));
    // add 对 Blob 只保存目录编号，以当前时间进入 EntryBlob，传入的用户和路径不写入墓碑。
    CO_RETURN_ON_ERROR(co_await queues_.add(txn_, inode, GcInfo{user_.uid, result_.stack.back().path / child.name}));
  } else {
    // Persist busy files unlinked; otherwise only their execution record survives this commit.
    // reclaim 按开关和模式决定是否查写会话，判忙则单独重试，否则移除 inode 并收集删块描述。
    auto reclaimed = co_await queues_.reclaim(txn_, inode, files_, sessions_);
    // 文件状态不合法或会话读取、队列写入失败都阻止本批提交。
    CO_RETURN_ON_ERROR(reclaimed);
    // 返回假表示文件仍忙，须把零链接状态与等待重试记录一起保存。
    if (!*reclaimed) CO_RETURN_ON_ERROR(co_await inode.store(txn_));
  }
  // 本次摘链准备完毕，文件批次仍由尝试结束时统一写入。
  co_return Void{};
}

// 对无界列举确认为空的目录，同事务移除 inode 和对应引用。
CoTryTask<void> GcDirectoryTask::Attempt::removeEmptyDirectory(const Inode &inode) {
  // 当前栈顶决定应删除父目录项还是更新根任务。
  const auto &frame = result_.stack.back();
  // 仅删除根时需要重建尚未完成的任务载荷。
  GcDirectory task;
  // 没有父项说明已到被摘除的根，必须先核对当前任务归属。
  if (!frame.dentry) {
    // Only this transaction rewrites the task. Read it so a task moved to another node is not
    // written back here; the new owner retires this root, and this execution stops.
    // 冲突读原任务键，避免并发迁移后又在旧队列写回根列表。
    auto value = co_await txn_.get(entry_.taskKey);
    // 无法确认任务归属时不继续删除根。
    CO_RETURN_ON_ERROR(value);
    // 键已消失时当前执行不再有权移除此根。
    if (!*value) {
      // 通知整个任务停止，剩余根由持有记录的一方处理。
      result_.outcome = Outcome::Gone;
      // 在安排根删除及审计之前返回，不把缺键当成此次删除成功。
      co_return Void{};
    }
    // 从最新记录解析剩余根，解码失败则保留源数据。
    if (auto decoded = serde::deserialize(task, **value); !decoded) co_return makeError(std::move(decoded.error()));
    // 只允许依次移除队首，空列表或根编号不符都拒绝改写。
    if (task.directories.empty() || task.directories.front().dir != frame.dir) {
      // 上报任务与栈顶根不匹配，避免误删其他根的引用。
      co_return makeError(MetaCode::kInconsistent, fmt::format("GC task does not start at root {}", frame.dir));
    }
  }
  // Conflict with insertion, and retire the inode and its reference atomically. Subsequent
  // steps can see these deletions and continue at the parent within this same transaction.
  // 以目录编号和空名称生成该目录所有子项键的公共前缀。
  auto beginKey = DirEntry::packKey(frame.dir, "");
  // 为全部子项登记读冲突，判空后若有插入先提交，本次删除就须重新验证目录。
  CO_RETURN_ON_ERROR(co_await txn_.addReadConflictRange(beginKey, kv::TransactionHelper::prefixListEndKey(beginKey)));
  // 在本事务内移除空目录对象，随后还须去掉引用它的记录。
  CO_RETURN_ON_ERROR(co_await inode.remove(txn_));
  // 普通子目录由已在本事务核验过身份的父项引用。
  if (frame.dentry) {
    // validatePathOrPreserveAncestor has conflict-read this exact dentry's identity.
    // 删除该名称，回到父层后本事务的重读即可看到它已消失。
    CO_RETURN_ON_ERROR(co_await frame.dentry->remove(txn_));
  // 已摘除的根没有父项，改为缩短持久任务的根列表。
  } else {
    // 只移除已核实的首根，保持剩余执行顺序。
    task.directories.erase(task.directories.begin());
    // 列表耗尽时整个执行任务也可以一起移除。
    if (task.directories.empty()) {
      // 同事务清除原队列记录，避免留下无根可处理的任务。
      CO_RETURN_ON_ERROR(co_await GcQueues::erase(txn_, entry_));
    // 还有未完成的根时保留原任务键。
    } else {
      // 写回缩短后的载荷，重启时可直接从新的首根继续。
      CO_RETURN_ON_ERROR(co_await txn_.set(entry_.taskKey, serde::serialize(task)));
    }
    // 告知调度器本根已处理完，最终仍以事务提交结果为准。
    result_.outcome = Outcome::TreeDone;
  }
  // 暂存删除前的目录对象供提交确认后写审计，失败重试不复用此列表。
  result_.removed.push_back(inode);
  // 每个移除的空目录消耗一个条目预算，根也计入。
  ++result_.processed;
  // 返回后调用方同步退栈，若仍在子层可在本事务继续处理父目录。
  co_return Void{};
}

}  // namespace hf3fs::meta::server
