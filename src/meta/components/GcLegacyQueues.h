#pragma once

#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "common/utils/BackgroundRunner.h"
#include "meta/store/DirEntry.h"

namespace hf3fs::meta::server {

// 管理器提供节点身份、事务执行器和停机信号。
class GcManager;
// 旧任务经新队列入口重新计时，迁移器自身不删数据块。
class GcQueues;
// 仅在允许创建缺失的目标目录时借用编号分配器。
class InodeIdAllocator;

// Pre-v2 GC queues: `GC-Node-<node>.<shard>` directories under InodeId::gcRoot() whose entries are
// named `<prefix>-<timestamp>-<inode>`. They are never executed; each node migrates its own
// directories (and only those, as the pre-v2 consumer did) into GcQueues in the background,
// restarting the delay from migration time. Directories of nodes that left the cluster are left
// alone. This class can be deleted once every cluster has drained its legacy directories.
// 负责把本节点名下的旧目录项逐页转成持久化回收任务。
class GcLegacyQueues {
 public:
  // 两个引用均由管理器维持到后台迁移停止之后。
  GcLegacyQueues(GcManager &manager, GcQueues &queues)
      : manager_(manager),
        queues_(queues) {}
  // 在指定执行器上周期发现旧目录，兼顾旧版本后续写入。
  void start(CPUExecutorGroup &executor);
  // 等待迁移回调退出后再释放调度器。
  void stopAndJoin();

  // Legacy entry names, still shown by `gc-list` until every legacy directory is drained.
  static Result<std::pair<UtcTime, InodeId>> parseEntry(std::string_view entry);

  // Owner node of a legacy directory name, or nullopt for any other name.
  // 识别带分片号和省略分片号的旧目录名，节点零值由调用方另行判断。
  static std::optional<flat::NodeId> owner(std::string_view name);
  // Load and validate a queue directory. An allocator permits creating a missing directory;
  // the caller must provide a metadata-tracked transaction and commit it.
  // 在调用者事务内核验队列目录，缺失且提供分配器时才补建。
  static CoTryTask<DirEntry> open(IReadWriteTransaction &txn,
                                  std::string_view name,
                                  InodeIdAllocator *allocator = nullptr);
  // One raw page without decoding task values or loading their inodes. `after` is a full key.
  // Open the source first; move() also rechecks its persisted identity before calling this.
  // 按完整键续读旧目录的一页原始记录，保留范围读冲突。
  static CoTryTask<IReadOnlyTransaction::GetRangeResult> listRaw(IReadOnlyTransaction &txn,
                                                                 const DirEntry &source,
                                                                 size_t limit,
                                                                 std::string_view after = {});
  // Move one bounded raw page, changing only the DENT parent prefix. Queue identities are
  // rechecked in this transaction; task names, values and referenced inodes are untouched.
  // The caller commits the transaction and must not retry an ambiguous commit.
  // 在旧队列间轮转搬移，提交结果不明时须停止，否则重读队首可能搬走下一批。
  static CoTryTask<size_t> move(IReadWriteTransaction &txn,
                                const DirEntry &source,
                                std::span<const DirEntry> targets,
                                size_t limit,
                                size_t targetOffset = 0);

 private:
  friend class TestGcLegacyQueues;
  // 重读同名目录并比较编号，防止误操作删除后重建的目录。
  static CoTryTask<flat::NodeId> checkIdentity(IReadWriteTransaction &txn, const DirEntry &expected);
  // 分页收集旧队列根下归本节点所有的目录项。
  CoTryTask<std::vector<DirEntry>> discover();
  // 轮流推进各目录，失败的目录留到下次发现时重试。
  CoTryTask<void> migrate();
  // 返回真只表示本次快照已读尽，返回假时下轮重读队首，不保存跨事务游标。
  CoTryTask<bool> migrateDirectory(const DirEntry &dir);

  // 借用管理器读取配置并执行带重试的元数据事务。
  GcManager &manager_;
  // 借用新队列把文件、普通目录和对象目录分流到各自入口。
  GcQueues &queues_;
  // 独占迁移调度器，未启动或停止完成后为空。
  std::unique_ptr<BackgroundRunner> runner_;
};

}  // namespace hf3fs::meta::server
