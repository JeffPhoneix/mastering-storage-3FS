#pragma once

#include <folly/logging/xlog.h>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "common/app/ClientId.h"
#include "common/kv/ITransaction.h"
#include "common/serde/Serde.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Schema.h"

namespace hf3fs::meta::server {

// 点查和分页只借用调用方事务，读取方式决定是否留下冲突记录。
using kv::IReadOnlyTransaction;
// 登记、清理和保护空范围需要能追加变更或读冲突的事务。
using kv::IReadWriteTransaction;

// 打开时直接更新调用方持有的服务端节点，便于与会话一同提交。
class Inode;

// 表示按文件登记的写会话或待清理标记，同一客户端的多个句柄可以共用一个会话。
struct FileSession {
  // 普通记录按文件编号聚集，各位均为一的特殊编号单独存放清理请求。
  SERDE_STRUCT_FIELD(inodeId, InodeId());
  // 客户端标识随值保存，供后台判断活跃状态和同步时核对写者身份。
  SERDE_STRUCT_FIELD(clientId, ClientId::zero());
  // 会话编号构成键的末段，同一文件下重复登记相同编号会覆盖原值。
  SERDE_STRUCT_FIELD(sessionId, Uuid::zero());
  // 登记时间按 Unix 纪元以来的微秒数保存，后台按客户端汇总最新时间，单条会话超时不足以判定客户端失活。
  SERDE_STRUCT_FIELD(timestamp, UtcTime());
  // 预留的序列化字段，当前构造路径保留默认空串。
  SERDE_STRUCT_FIELD(payload, std::string());  // for placeholder

 public:
  // 返回一个文件所有写会话共有的键前缀。
  static std::string prefix(InodeId inodeId);
  // 用文件编号和会话编号定位单条记录，客户端标识不参与寻址。
  static std::string packKey(InodeId inodeId, Uuid session);
  // 拆出键中的文件与会话编号，单独解键不会核对记录值。
  static Result<std::pair<InodeId, Uuid>> unpackByInodeKey(std::string_view key);

  // 从打开请求携带的身份构造会话，省略时间时使用服务端当前时刻。
  static FileSession create(InodeId inodeId, SessionInfo session, UtcTime timestamp = UtcClock::now()) {
    // 关闭时凭文件编号和打开时的会话编号即可删键，无需还原登记时间。
    return {inodeId, session.client, session.session, timestamp};
  }
  // 已分别持有客户端和会话编号时可直接构造，写入仍需另调存储接口。
  static FileSession create(InodeId inodeId, ClientId clientId, Uuid sessionId, UtcTime timestamp = UtcClock::now()) {
    // 依照持久化字段顺序组装记录，清理标记也复用此格式。
    return {inodeId, clientId, sessionId, timestamp};
  }

  // 后台清理若要推进文件时间，先在删除事务内点查会话，缺键时跳过时间更新。
  static CoTryTask<std::optional<FileSession>> load(IReadOnlyTransaction &txn, InodeId inodeId, Uuid session);
  // 按文件列举会话，快照模式不登记范围读冲突，条数上限为零表示不限量。
  static CoTryTask<std::vector<FileSession>> list(IReadOnlyTransaction &txn,
                                                  InodeId inodeId,
                                                  bool snapshot,
                                                  size_t limit = 0);
  // The only write session of the inode, if exactly one exists (a conflict read).
  // 只有恰好一条写会话才返回其身份，截断同步还要核对客户端，创建重放则核对会话编号。
  static CoTryTask<std::optional<FileSession>> onlyWriter(IReadOnlyTransaction &txn, InodeId inodeId);

  // 快照探测至多返回一条记录，空结果不阻止并发打开。
  static CoTryTask<std::optional<FileSession>> snapshotCheckExists(IReadOnlyTransaction &txn, const InodeId inodeId);
  // 仅在查无会话时补范围读冲突，供回收或迁移事务据此继续写入。
  static CoTryTask<std::optional<FileSession>> checkExists(IReadWriteTransaction &txn, const InodeId inodeId);
  // 在同一事务内枚举并逐条清除该文件的会话，不修改节点上的凭证。
  static CoTryTask<void> removeAll(IReadWriteTransaction &txn, InodeId inodeId);

  // 文件编号按小端编码，首字节的所有取值对应这些扫描分片。
  static constexpr size_t kShard = 256;
  // 固定为八位分片，扫描边界依赖编号的最低字节。
  static_assert(kShard == (1 << 8));
  // Reserved inode IDs [0, kShard) lie in the gaps skipped by scanPage.
  // Requires shard < kShard; invalid shards terminate even in Release builds.
  // Do not call list/snapshotCheckExists/checkExists on these reserved inode IDs:
  // padding cannot be unpacked as sessions and triggers DFATAL/kDataCorruption.
  // Padding has its own prefix and must never be decoded as a FileSession.
  static std::string paddingPrefix(size_t shard);
  static std::string paddingKey(size_t shard, uint32_t index);
  // 普通分片扫描和清理队列分页共用同一返回结构。
  struct ScanResult;
  // 从上页最后一条记录之后读取指定分片，越界分片返回终止空页。
  static CoTryTask<ScanResult> scanPage(IReadOnlyTransaction &txn,
                                        size_t shard,
                                        std::optional<FileSession> prev,
                                        size_t limit);

  // Register a writable session and maintain the writer credential in `inode`
  // (File::exclusiveWriteToken). With `grant`, the open gets a fresh credential if
  // the inode has no write session yet; this is the only case that reads the
  // sessions. Otherwise the credential is revoked, so any later writable open ends
  // a grant. Returns whether the inode changed; the caller stores it in this
  // transaction.
  // 登记写会话并按授权条件更新内存凭证，返回真时调用方须在同一事务写回节点。
  CoTryTask<bool> storeForOpen(IReadWriteTransaction &txn, Inode &inode, bool grant = false) const;
  // 将当前记录加入事务，清理标记可直接走此入口而无需更新文件凭证。
  CoTryTask<void> store(IReadWriteTransaction &txn) const;
  // 按文件和会话编号清除记录，关闭和后台清理共用此操作。
  CoTryTask<void> remove(IReadWriteTransaction &txn) const;

  // prune, store FileSessions need to be pruned under special InodeId(-1)
  // 为待清理的会话生成标记，后台按会话编号匹配普通记录。
  static FileSession createPrune(ClientId clientId, Uuid sessionId) {
    // 借用各位均为一的文件编号，把清理标记隔离在普通分片扫描范围外。
    return FileSession::create(InodeId(-1), clientId, sessionId);
  }

  // One page of prune records after `prev` (exclusive), a snapshot read.
  // 每页以会话编号续读，后台达到本轮标记数上限即停止，即使还有下一页。
  static CoTryTask<ScanResult> listPrunePage(IReadOnlyTransaction &txn, std::optional<Uuid> prev, size_t limit);

  // static CoTryTask<std::optional<FileSession>> load(IReadOnlyTransaction &txn, ClientId clientId, Uuid session);
  // static CoTryTask<std::vector<FileSession>> list(IReadOnlyTransaction &txn, Uuid clientId, bool snapshot);
  // static std::string prefix(Uuid clientId);
  // static std::string packKey(Uuid clientId, Uuid session);
  // static Result<std::pair<Uuid, Uuid>> unpackByClientKey(std::string_view key);
};

// 页面拥有已解码的记录，原始键值缓冲释放后仍可拿末项续扫。
struct FileSession::ScanResult {
  // 按数据库返回顺序保存会话，末项提供下一页的排他起点。
  std::vector<FileSession> sessions;
  // 默认空页表示扫描结束，只有底层提示尚有结果才需要续读。
  bool hasMore = false;
};

}  // namespace hf3fs::meta::server
