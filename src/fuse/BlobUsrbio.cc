#include "fuse/BlobUsrbio.h"

#include <folly/experimental/coro/Collect.h>
#include <map>
#include <vector>

#include "client/blobdir/PutSession.h"
#include "common/utils/StatusCode.h"
#include "fuse/AsyncFuse.h"
#include "fuse/BlobDir.h"
#include "fuse/BlobUsrbioRecord.h"
#include "fuse/virt/BlobDirNode.h"
#include "fuse/virt/BlobUsrbioNode.h"

namespace hf3fs::fuse {
namespace {

// 读、写和删除沿用路径操作使用的单对象客户端协议。
using blobdir::BlobDirectory;

// Blob operations of one ring job in flight at once.
// 每个环作业最多同时执行 64 个对象操作，单个对象还可能拆成多个块请求。
constexpr size_t kConcurrency = 64;

// 准备阶段把已校验的记录与结果槽和目录快照关联起来。
struct Op {
  // 借用原提交项，异步完成时直接写回对应结果。
  BlobUsrbioIo *io;
  // 独占名称副本，数据指针仍指向提交者的缓冲区。
  BlobUsrbioRecord record;
  // 指向作业内按目录缓存的值，所有任务结束前缓存都保留在外层协程中。
  const meta::Inode *dir;  // owned by the job's DirCache
};

// A read of the current generation; ESTALE when it is replaced or deleted meanwhile.
// 每次读独立查询当前索引，以这次查到的版本确定数据块。
CoTryTask<uint64_t> readOne(FuseClients &d, const meta::UserInfo &ui, const Op &op) {
  // 用目录布局定位索引，数据块还可使用索引记录指定的布局。
  const auto &layout = op.dir->asDirectory().layout;
  // 按真实目录号和对象名获取长度、代次和数据寻址信息。
  auto attr = co_await d.blobDir->statBlob(ui, op.dir->id, layout, op.record.name);
  // 查询失败时保留存储错误，不把它解释成对象不存在。
  CO_RETURN_ON_ERROR(attr);
  // 查询成功但没有索引记录，无法为本次读选择代次。
  if (!*attr) {
    // 名称缺失须向提交者报错，与读到文件尾的零字节成功区分。
    co_return makeError(MetaCode::kNotFound, "blob not found");
  }
  // 即使只请求小片段，整个对象的长度也必须能写入记录头。
  if ((*attr)->length > kBlobUsrbioMaxLength) {
    // 超限时在读取数据前退出，防止回填总长时截断。
    co_return makeError(MetaCode::kFileTooLarge, "blob exceeds the 4 GiB USRBIO limit");
  }
  // 各切片读足就返回该版本的数据，只有缺块或切片长度不符才复查索引。
  // 复查发现名称消失或版本变化时，完成项报告 -ESTALE，本项不会换代重读。
  auto read = co_await d.blobDir->readBlob(ui,
                                           op.dir->id,
                                           layout,
                                           op.record.name,
                                           **attr,
                                           op.record.blobOff,
                                           op.record.data,
                                           op.record.dataLen,
                                           op.io->buffer);
  // 只有读成功才更新共享头，读到末尾返回零也会回填。
  if (!read.hasError()) {
    // 写回索引里的完整长度，供提交者区分剩余数据与本次实际读量。
    setBlobUsrbioLength(op.io->record, uint32_t((*attr)->length));
  }
  // 把按对象末尾裁剪后的字节数或读取错误传给结果槽。
  co_return read;
}

// A whole-blob put straight from the ring buffer.
// 一个写提交项自带完整载荷，在同一协程内创建会话并尝试发布索引。
CoTryTask<uint64_t> putOne(FuseClients &d, const meta::UserInfo &ui, const Op &op) {
  // 从准备创建会话开始计时，不计入此前等待执行名额和校验记录的时间。
  const auto started = boottimeNow();
  // 从同一目录快照取得索引布局和新对象可用的数据布局。
  const auto &dir = op.dir->asDirectory();
  // 排他写要求索引不存在，普通写允许替换并由提交协议处理并发冲突。
  const auto mode =
      op.record.op == HF3FS_BLOB_IO_PUT_EXCL ? BlobDirectory::PutMode::kFailIfExists : BlobDirectory::PutMode::kReplace;
  // 不提供旧代提示，交给客户端校验布局并按配置决定是否使用提交标记。
  auto session = co_await d.blobDir->beginPut(ui,
                                              op.dir->id,
                                              dir.layout,
                                              op.record.name,
                                              mode,
                                              std::nullopt,
                                              d.config->blob_dir().enable_commit_marker(),
                                              BlobDirectory::putDataLayout(dir));
  // 会话创建失败时还未进入整对象写入阶段。
  CO_RETURN_ON_ERROR(session);
  // The commit gate of the kernel path's puts: the
  // session age cap the scrub's stale-uuid TTL relies on, and, as puts bypass meta, an
  // index only in a directory confirmed alive after the data phase, or directory GC
  // could miss it.
  // 首块与索引同链且允许合批时，只先写其余块，首块直接借用注册区随索引提交。
  auto committed =
      // 数据准备完成后只检查一次，拒绝时关闭会话并尽力清理本代，后续索引重试不再调用此检查。
      co_await session->commitWhole(op.record.data, op.record.dataLen, op.io->buffer, [&]() -> CoTryTask<void> {
        // 在查询目录存活状态前比较会话年龄，系统休眠也计入，恰好等于上限仍可继续。
        if (boottimeNow() - started > d.config->blob_dir().max_put_duration()) {
          // 超时阻止本代进入索引，避免过老的数据重新变得可见。
          co_return makeError(MetaCode::kOperationTimeout, "blob put exceeded max_put_duration");
        }
        // 复用有效的目录存活确认，过期则按真实目录号查询元数据服务。
        co_return co_await d.ensureBlobDirAlive(op.dir->id, ui);
      });
  // 将条件提交遇到的已存在错误转换为文件系统的同名冲突。
  if (committed.hasError() && BlobDirectory::isAlreadyExists(committed.error().code())) {
    // 排他创建失败时让调用方看到名称已被占用。
    co_return makeError(MetaCode::kExists, "blob already exists");
  }
  // 其他提交错误原样上报，这里不自行重发或清除结果未定的数据。
  CO_RETURN_ON_ERROR(committed);
  // 普通覆盖若在条件写冲突中先后见到两个不同的已有代，也按整笔成功返回，本代可能从未发布。
  co_return op.record.dataLen;
}

// 删除直接作用于名称索引，无需创建由文件句柄持有的删除会话。
CoTryTask<uint64_t> deleteOne(FuseClients &d, const meta::UserInfo &ui, const Op &op) {
  // 条件删除遇到标签不匹配才重读索引，最多尝试八轮，最终删掉的可能是重读时看到的新代。
  auto removed = co_await d.blobDir->removeBlob(ui, op.dir->id, op.dir->asDirectory().layout, op.record.name);
  // 存储失败或不支持的索引版本保留原错误。
  CO_RETURN_ON_ERROR(removed);
  // 名称缺失、并发删除先完成或去重应答未确认删掉索引时，都拿不到被删代的 UUID。
  if (!*removed) {
    // 环接口向调用者明确报告未找到目标。
    co_return makeError(MetaCode::kNotFound, "blob not found");
  }
  // 零字节表示已删索引，旧代数据只尽力清理，直通路径也不主动使内核名称缓存失效。
  co_return 0;
}

// 每个协程只更新自身提交项，操作完成次序可以不同于提交次序。
CoTask<void> runOne(FuseClients &d, const meta::UserInfo &ui, const Op &op) {
  // 已排除未知操作码，依次分派读、删除和两种写入。
  auto result = op.record.op == HF3FS_BLOB_IO_READ     ? co_await readOne(d, ui, op)
                : op.record.op == HF3FS_BLOB_IO_DELETE ? co_await deleteOne(d, ui, op)
                                                       : co_await putOne(d, ui, op);
  // 负值携带内部错误码，非负值为完成字节数，外层再按原下标归并。
  op.io->result = result.hasError() ? -static_cast<ssize_t>(result.error().code()) : static_cast<ssize_t>(*result);
}

// A directory looked up once per ring job: its SQEs usually all target the same one.
// 同一作业内既缓存目录查询成功的快照，也缓存失败结果。
struct CachedDir {
  // 保留目录运行时对象，以便每条记录都能检查该用户当前的打开权限。
  std::shared_ptr<RcInode> rcinode;  // set unless inode has an error
  // 值副本固定本批所见的目录属性，查询失败时保存对应状态。
  Result<meta::Inode> inode;
};
// 映射按真实目录号去重，插入其他目录不会使已借出的元素地址失效。
using DirCache = std::map<meta::InodeId, CachedDir>;

// The record of `io`, checked against the ring direction, the user's opens of the
// control file and the directory ACL.
// 将调用者提供的控制文件号和记录转换成已通过目录权限检查的操作。
CoTryTask<Op> prepare(const meta::UserInfo &ui, bool forRead, BlobUsrbioIo &io, DirCache &dirs) {
  // 在访问目录之前先检查记录边界、操作方向、名称及对象范围。
  auto record = parseBlobUsrbioRecord(io.record, io.length, io.fileOff, forRead);
  // 无效记录只影响当前提交项，不占用目录缓存。
  CO_RETURN_ON_ERROR(record);
  // 从控制文件虚拟编号的载荷还原真正用于索引寻址的目录号。
  const auto dirId = BlobUsrbioNode::dirOf(meta::InodeId(io.fileIid));
  // 同一目录的后续提交复用首次取得的快照或错误。
  auto it = dirs.find(dirId);
  // 缓存缺失时才访问挂载进程的 inode 表。
  if (it == dirs.end()) {
    // 接收目录的共享引用，使后续打开计数检查不依赖表锁。
    std::shared_ptr<RcInode> rcinode;
    // 提交编号来自用户，按非内部路由查询并检查目录类型和格式。
    auto inode = co_await blobDirInode(dirId, false, &rcinode);
    // 将目录引用与查询结果一起移入缓存，失败时也记录此次查找。
    it = dirs.emplace(dirId, CachedDir{std::move(rcinode), std::move(inode)}).first;
  }
  // 成功时同时使用动态打开计数和固定的目录属性快照。
  const auto &[rcinode, dir] = it->second;
  // 先传播目录错误，避免在查询失败时解引用空的运行时对象。
  CO_RETURN_ON_ERROR(dir);
  // The submission id is caller-controlled. Like the files of other SQEs, the directory
  // must be held open by the ring's user (through its control file, so the kernel checked
  // the path to it); the directory ACL is checked again like the path operation's.
  // 按名读取要求目录搜索权限，写入或删除还要求目录写权限。
  const auto access = record->op == HF3FS_BLOB_IO_READ
                          ? meta::AccessType::EXEC
                          : meta::AccessType(meta::AccessType::WRITE | meta::AccessType::EXEC);
  // 即使关闭 usrbio_enforce_access，这里也逐项要求环用户有相应方向的打开记录，检查后不持有打开凭据。
  if (!rcinode->userOpens.allows(ui.uid, forRead)) {
    // 缺少相应打开权限时禁止凭虚拟编号访问该目录。
    co_return makeError(MetaCode::kNoPermission, "the ring's user does not hold the blob usrbio file open");
  }
  // 即使控制文件仍打开，也要按缓存的目录权限复核本次操作。
  CO_RETURN_ON_ERROR(dir->acl.checkPermission(ui, access));
  // 把名称副本移入操作，原结果槽和目录快照由外层作业继续持有。
  co_return Op{&io, std::move(*record), &*dir};
}

}  // namespace

// 先逐项准备，再限流执行有效操作，等待全部结果写回后才归还整批。
CoTask<void> processBlobUsrbio(const meta::UserInfo &ui, bool forRead, std::span<BlobUsrbioIo> ios) {
  // 复用当前挂载实例的对象客户端、目录存活缓存和配置。
  auto &d = AsyncFuse::getFuseClientsInstance();
  // 未启用对象目录、未协商原子截断或启用了内核写回缓存时，整批对象请求都不可用。
  if (!d.blobDirActive()) {
    // 为每个提交项填写未找到，避免默认的零值被误当成成功。
    for (auto &io : ios) io.result = -static_cast<ssize_t>(MetaCode::kNotFound);
    co_return;
  }
  // 仅收集通过记录和权限校验的操作。
  std::vector<Op> ops;
  // 按提交总量预留槽位，全部准备完成后才借出元素引用。
  ops.reserve(ios.size());
  // 缓存与本批协程同寿命，作业结束后释放目录引用。
  DirCache dirs;
  // 按提交顺序准备各项，串行复用目录映射，无需并发插入。
  for (auto &io : ios) {
    // 等待本项的目录查找和访问校验完成再决定是否排入执行集合。
    auto op = co_await prepare(ui, forRead, io, dirs);
    // 准备失败的项不启动对象操作，其他项仍可继续。
    if (op.hasError()) {
      // 直接在原槽保存负状态码，后续执行集合不会覆盖它。
      io.result = -static_cast<ssize_t>(op.error().code());
    } else {
      // 移入有效操作，保留其指向原提交项的指针。
      ops.push_back(std::move(*op));
    }
  }
  // Each op runs the single-blob protocol; the storage client batches its chunk IOs.
  // 任务持有操作引用，执行期间不再改变操作数组。
  std::vector<CoTask<void>> tasks;
  // 只为通过准备的操作预留协程任务位置。
  tasks.reserve(ops.size());
  // 每条有效记录独立执行，同名操作也不串行，有先后依赖时应用须等前一项完成再提交。
  for (const auto &op : ops) tasks.push_back(runOne(d, ui, op));
  // 等所有对象任务写回后返回，IoRing 还要等普通文件分支结束，才按原下标覆盖该分支可能写入的批次错误。
  co_await folly::coro::collectAllWindowed(std::move(tasks), kConcurrency);
}

}  // namespace hf3fs::fuse
