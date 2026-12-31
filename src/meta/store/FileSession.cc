#include "meta/store/FileSession.h"

#include <algorithm>
#include <cassert>
#include <optional>
#include <vector>

#include "common/kv/ITransaction.h"
#include "common/kv/KeyPrefix.h"
#include "common/serde/Serde.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/SerDeser.h"
#include "fbs/meta/Common.h"
#include "meta/store/Inode.h"

// todo: move ito meta/utils
#define FMT_KEY(key) fmt::join((const uint8_t *)key.data(), (const uint8_t *)key.data() + key.size(), ",")

namespace hf3fs::meta::server {

namespace {

// 将同一文件的写会话排在连续键区间，供打开、回收和后台扫描共用。
struct SessionByInode {
  // 用独立的键空间隔开会话记录与文件属性。
  static constexpr auto keyPrefix = kv::KeyPrefix::InodeSession;

  // 省去末尾的会话编号即可圈定该文件下的全部记录。
  static std::string prefixOf(const InodeId inodeId) { return Serializer::serRawArgs(keyPrefix, inodeId.packKey()); }
  // 点查、覆盖和删除必须使用相同的二进制字段顺序。
  static std::string packKey(InodeId inodeId, Uuid sessionId) {
    // 文件编号按小端写入，紧随其后的会话编号区分同一文件的不同写者。
    return Serializer::serRawArgs(keyPrefix, inodeId.packKey(), sessionId);
  }
  // 按编码顺序拆键，返回的是文件编号和会话编号这一对定位信息。
  static std::pair<InodeId, Uuid> unpackKey(std::string_view key) {
    // 前缀仅用于下方的 DFATAL 检查，调用方须先限定会话键空间。
    kv::KeyPrefix prefix;
    // 暂存文件编号的八字节小端表示，待完整拆键后再转回数值。
    InodeId::Key inodeId;
    // 末段保存客户端在打开时选定的会话编号。
    Uuid sessionId;
    // 一次按原始字段布局读取，后续检查分别针对解码状态和键空间。
    auto result = Deserializer::deserRawArgs(key, prefix, inodeId, sessionId);
    // 解码失败走调试致命日志，此接口本身没有可返回的错误分支。
    XLOGF_IF(DFATAL, result.hasError(), "Failed to unpack key {:02x}, err {}", FMT_KEY(key), result.error());
    // 即使字节布局能解析，前缀不同也说明传入了其他键空间的记录。
    XLOGF_IF(DFATAL,
             prefix != keyPrefix,
             "SessionByInode prefix not match {} != {}",
             (uint32_t)prefix,
             (uint32_t)keyPrefix);
    // 还原主机可用的文件编号，保留会话编号用于后续键值核对。
    return {InodeId::unpackKey(inodeId), sessionId};
  }

  // 将数据库的一对键值还原为可交给关闭或清理流程的会话。
  static Result<FileSession> unpack(std::string_view key, std::string_view value) {
    // 先从键独立取得两项身份，避免直接信任值里重复保存的编号。
    auto [inodeId, sessionId] = unpackKey(key);
    // 用独立对象接收记录，返回后无需保留原始值的视图。
    FileSession session;
    // 解码值失败时原样返回错误，不能按会话已关闭处理。
    RETURN_ON_ERROR(serde::deserialize(session, value));
    // 文件或会话编号任一不符，都不能用解出的对象生成删除键。
    if (session.inodeId != inodeId || session.sessionId != sessionId) {
      XLOGF(DFATAL,
            "SessionByInode KV not match, key {} -> {} {}, value {}",
            FMT_KEY(key),
            inodeId,
            sessionId,
            session);
      // 把键值身份不一致报告为数据损坏，阻止调用方继续使用该记录。
      return makeError(StatusCode::kDataCorruption);
    }
    // 返回通过核对的完整记录，包含键中没有的客户端和时间。
    return session;
  }
};

// struct SessionByClient {
//   static constexpr auto keyPrefix = kv::KeyPrefix::ClientSession;
//   static std::string prefixOf(const Uuid &clientId) { return Serializer::serRawArgs(keyPrefix, clientId); }
//   static std::string packKey(const Uuid &clientId, const Uuid &sessionId) {
//     return Serializer::serRawArgs(keyPrefix, clientId, sessionId);
//   }
//   static std::pair<Uuid, Uuid> unpackKey(std::string_view key) {
//     kv::KeyPrefix prefix;
//     Uuid clientId;
//     Uuid sessionId;
//     auto result = Deserializer::deserRawArgs(key, prefix, clientId, sessionId);
//     XLOGF_IF(DFATAL, result.hasError(), "Failed to unpack key {:02x}, err {}", FMT_KEY(key), result.error());
//     XLOGF_IF(DFATAL,
//              prefix != keyPrefix,
//              "SessionByInode prefix not match {} != {}",
//              (uint32_t)prefix,
//              (uint32_t)keyPrefix);
//     return {clientId, sessionId};
//   }
//   static Result<FileSession> unpack(std::string_view key, std::string_view value) {
//     auto [clientId, sessionId] = unpackKey(key);
//     FileSession session;
//     RETURN_ON_ERROR(serde::deserialize(session, value));
//     if (session.clientId.uuid != clientId || session.sessionId != sessionId) {
//       XLOGF(DFATAL,
//             "SessionByClient KV not match, key {} -> {} {}, value {}",
//             FMT_KEY(key),
//             clientId,
//             sessionId,
//             session);
//       return makeError(StatusCode::kDataCorruption);
//     }
//     return session;
//   }
// };

// 由索引类型提供前缀与解码方法，在调用方事务里按需跨页汇总会话。
template <typename SessionType, typename Id>
CoTryTask<std::vector<FileSession>> listSessions(IReadOnlyTransaction &txn, Id id, bool snapshot, size_t limit) {
  // 把查询限定在给定编号的键空间内，避免读到相邻文件。
  auto prefix = SessionType::prefixOf(id);
  // 让每条结果都经过该索引的键值一致性检查。
  auto unpack = SessionType::unpack;
  // 快照开关控制读冲突，非零上限约束所有页面合计返回的记录数。
  auto options = kv::TransactionHelper::ListByPrefixOptions().withSnapshot(snapshot).withLimit(limit);
  // 等待前缀扫描及逐条解码结束，任一步失败都不返回部分列表。
  co_return co_await kv::TransactionHelper::listByPrefix<FileSession>(txn, prefix, options, unpack);
}

// Callers continue after the last returned session, so an empty page must end the range.
// 把一次范围查询转换为后台可按末条记录继续读取的页面。
Result<FileSession::ScanResult> toScanResult(IReadOnlyTransaction::GetRangeResult result) {
  // 空页没有可用于推进的末键，若仍声称有下一页就会重复读取原范围。
  if (result.kvs.empty() && result.hasMore) {
    // 将无法推进的分页结果判为损坏，让扫描任务放弃这一轮结果。
    return makeError(StatusCode::kDataCorruption, "empty session page has more results");
  }
  // 先在局部页面积累记录，全部解码成功后才交给扫描方。
  FileSession::ScanResult page;
  // 续页依据数据库的提示，不能根据本页是否达到条数上限推断。
  page.hasMore = result.hasMore;
  // 按实际返回数量预留空间，避免按请求上限为短页分配内存。
  page.sessions.reserve(result.kvs.size());
  // 按键序逐条转换，保持最后一条会话可直接用作续扫游标。
  for (auto &[key, value] : result.kvs) {
    // 普通写会话和清理标记都按文件索引的格式校验。
    auto session = SessionByInode::unpack(key, value);
    // 任一条损坏就停止整页转换，避免跳过坏记录推进游标。
    RETURN_ON_ERROR(session);
    // 将解码后的对象移入页面，使其生命周期独立于底层键值缓冲。
    page.sessions.push_back(std::move(*session));
  }
  // 完整页面交由调用方汇总或按会话编号匹配清理请求。
  return page;
}

// 精确查询指定会话，区分读取失败、记录存在和记录已消失三种结果。
template <typename SessionType, typename Id>
CoTryTask<std::optional<FileSession>> loadSession(IReadOnlyTransaction &txn, Id id, Uuid sessionId) {
  XLOGF(DBG, "Load session {}, {}", id, sessionId);
  // 按索引和会话编号生成完整键，同一文件的其他会话不参与点查。
  auto key = SessionType::packKey(id, sessionId);
  // 若关闭在点读后先提交，清理事务会因该键冲突而无法按旧记录推进文件时间。
  auto value = co_await txn.get(key);
  // 数据库错误直接交给外层事务处理，不能当作记录不存在。
  CO_RETURN_ON_ERROR(value);
  // 只有命中才有值可解码，缺失时无需构造空会话对象。
  if (value->has_value()) {
    // 把查询键和存储值一起交给索引校验身份。
    auto result = SessionType::unpack(key, **value);
    // 解析失败时阻止清理方据此删除会话或推进文件时间。
    CO_RETURN_ON_ERROR(result);
    XLOGF(DBG, "Load session found {}", *result);
    // 将已核验的会话交给调用方，保留客户端和登记时间。
    co_return result;
  }
  // 扫描和清理分属不同事务，轮到清理时会话可能已经关闭。
  co_return std::nullopt;
}

}  // namespace

/** FileSession */
std::string FileSession::paddingPrefix(size_t shard) {
  XLOGF_IF(FATAL, shard >= kShard, "Invalid padding shard {} (must be < {})", shard, kShard);
  // Strictly between UUID zero (the preceding shard's end) and UUID max
  // (this shard's scan start), including shard 0 and shard 255.
  return prefix(InodeId(shard)) + "\x01padding/";
}

std::string FileSession::paddingKey(size_t shard, uint32_t index) {
  auto key = paddingPrefix(shard);
  for (int shift = 24; shift >= 0; shift -= 8) key.push_back(static_cast<char>(index >> shift));
  return key;
}

// 对外提供与内部范围扫描一致的文件会话前缀。
std::string FileSession::prefix(InodeId inodeId) { return SessionByInode::prefixOf(inodeId); }

// 生成单个会话的完整存储键，避免调用方自行拼接编号字节。
std::string FileSession::packKey(InodeId inodeId, Uuid sessionId) {
  return SessionByInode::packKey(inodeId, sessionId);
}

// 仅提取键中两项编号，不读取客户端信息或校验记录值。
Result<std::pair<InodeId, Uuid>> FileSession::unpackByInodeKey(std::string_view key) {
  // 底层直接返回编号对，外层结果类型不会把调试日志转成错误。
  return SessionByInode::unpackKey(key);
}

// 为后台清理提供指定文件和会话的普通点读入口。
CoTryTask<std::optional<FileSession>> FileSession::load(IReadOnlyTransaction &txn, InodeId inodeId, Uuid session) {
  return loadSession<SessionByInode, InodeId>(txn, inodeId, session);
}

// 列出单个文件的写会话，供凭证判断和批量关闭分别选择读取方式。
CoTryTask<std::vector<FileSession>> FileSession::list(IReadOnlyTransaction &txn,
                                                      InodeId inodeId,
                                                      bool snapshot,
                                                      size_t limit) {
  // 批量关闭检查延迟文件长度时，快照最多取待删会话数加一条，再按会话编号判断是否还有写者。
  return listSessions<SessionByInode>(txn, inodeId, snapshot, limit);
}

// 回收或开始迁移前检查文件是否仍有登记的写者。
CoTryTask<std::optional<FileSession>> FileSession::checkExists(IReadWriteTransaction &txn, const InodeId inodeId) {
  // 快照命中时，事务模式的 GC 为该文件安排重试，迁移请求则返回 kMigrationFailed。
  auto exists = co_await snapshotCheckExists(dynamic_cast<IReadOnlyTransaction &>(txn), inodeId);
  // 探测失败时没有可靠的空闲结论，直接中止本次判断。
  CO_RETURN_ON_ERROR(exists);

  // 仅当调用方可能依赖空结果继续修改文件时，才需防范并发新增会话。
  if (!exists->has_value()) {
    // Protect the absence of sessions against a writable open that commits first.
    // 以文件编号限定保护范围，其他文件的打开无需因此冲突。
    auto prefix = SessionByInode::prefixOf(inodeId);
    // 取整个前缀区间之后的首个边界，覆盖尚未分配的会话编号。
    auto end = kv::TransactionHelper::prefixListEndKey(prefix);
    // 从前缀追加零字节处开始登记读冲突，先提交的并发登记会使当前写事务冲突。
    CO_RETURN_ON_ERROR(co_await txn.addReadConflictRange(kv::TransactionHelper::keyAfter(prefix), end));
  }

  // 返回首条会话或受冲突范围保护的空结果，命中记录本身仍是快照读。
  co_return exists;
}

// 探测是否至少存在一条会话，避免为了判断忙闲枚举所有写者。
CoTryTask<std::optional<FileSession>> FileSession::snapshotCheckExists(IReadOnlyTransaction &txn,
                                                                       const InodeId inodeId) {
  // 用文件前缀作排他下界，合法会话键还带有编号后缀。
  auto prefix = SessionByInode::prefixOf(inodeId);
  // 上界排除下一个前缀，防止把别的文件误判为当前文件的写者。
  auto end = kv::TransactionHelper::prefixListEndKey(prefix);
  // 一次最多取一条，快照读自身不会保护空范围。
  auto result = co_await txn.snapshotGetRange({prefix, false}, {end, false}, 1);
  // 首次范围查询失败时立即返回底层错误。
  CO_RETURN_ON_ERROR(result);

  XLOGF(DBG, "Check session for inodeId {}, cnt {} hasMore {}", inodeId, result->kvs.size(), result->hasMore);

  // 空批次仍提示有后续数据时尚不能认定文件空闲。
  while (result->kvs.empty() && result->hasMore) {
    // 没有末键可推进，沿用同一范围直到命中记录或确认耗尽。
    result = co_await txn.snapshotGetRange({prefix, false}, {end, false}, 1);
    // 再读失败同样不能转为空结果。
    CO_RETURN_ON_ERROR(result);
    XLOGF(DBG, "Check session for inodeId {}, cnt {} hasMore {}", inodeId, result->kvs.size(), result->hasMore);
  }

  // 首条记录已能证明存在写会话，无需查看余下页面。
  if (!result->kvs.empty()) {
    // 借用结果中的第一对键值，在查询结果释放前完成解码。
    auto &kv = result->kvs.at(0);
    // 仍需校验记录身份，损坏数据不能作为有效写者返回。
    co_return SessionByInode::unpack(kv.key, kv.value);
  }

  // 只有范围耗尽且无记录才向调用方报告未找到会话。
  co_return std::nullopt;
}

// 在调用方提供的一个事务内清除指定文件下的所有写会话。
CoTryTask<void> FileSession::removeAll(IReadWriteTransaction &txn, InodeId inodeId) {
  /* todo: may be can't remove all sessions in 1 transactions */
  XLOGF(DBG, "SessionManager remove all sessions for {}", inodeId);
  // 用普通范围读枚举全部会话，使并发变动参与提交冲突检查。
  auto sessions = co_await list(txn, inodeId, false);
  // 枚举不完整时不开始逐键清除。
  CO_RETURN_ON_ERROR(sessions);
  // 遍历已解码列表，每轮仅清除该会话对应的键。
  for (const auto &session : *sessions) {
    // 首次清除失败就退出，先前追加的清除仍属于尚未提交的事务。
    CO_RETURN_ON_ERROR(co_await session.remove(txn));
  }
  XLOGF_IF(DBG, !sessions->empty(), "SessionManager remove {} sessions of inodeId {}.", sessions->size(), inodeId);
  // 空列表和全部清除已登记都算成功，最终提交仍由上层执行。
  co_return Void{};
}

// 为截断同步和创建重放判断文件是否恰有一个写会话。
CoTryTask<std::optional<FileSession>> FileSession::onlyWriter(IReadOnlyTransaction &txn, InodeId inodeId) {
  // 用普通读最多取两条，第二条已经足以否定唯一性。
  auto sessions = co_await list(txn, inodeId, false /* snapshot */, 2);
  // 无法确认数量时传播错误，避免将查询失败当作没有写者。
  CO_RETURN_ON_ERROR(sessions);
  // 没有写者或至少有两个写者时都不返回候选身份。
  if (sessions->size() != 1) co_return std::nullopt;
  // 截断同步比对 clientId，创建重放比对 sessionId，二者都不能从记录数推断句柄数。
  co_return std::move(sessions->front());
}

// 在打开事务内登记写会话，并更新调用方节点中的独占写凭证。
CoTryTask<bool> FileSession::storeForOpen(IReadWriteTransaction &txn, Inode &inode, bool grant) const {
  // 调试时检查会话确实属于传入的普通文件，才能修改其文件分支。
  assert(inode.id == inodeId && inode.isFile());
  // Even an open that sees no credential must conflict with a concurrent open
  // that installs one; snapshot reads alone cannot protect a delayed open.
  // 即使快照里没有旧凭证、此次只写会话键，也要让先提交的新授权使本次打开冲突。
  CO_RETURN_ON_ERROR(co_await inode.addIntoReadConflict(txn));
  // 默认目标是无凭证，未请求授权或已有会话都会撤销旧凭证。
  std::optional<Uuid> token;
  // 对已有文件，只有带 O_TRUNC 且启用截断完成提示的写打开才尝试授权，批量创建还要求只有一个创建请求。
  if (grant) {
    // 在本次登记之前普通读一条即可判空，保护首次授权免受并发登记影响。
    auto sessions = co_await list(txn, inodeId, false /* snapshot */, 1);
    // 无法判断是否首个写者时停止，尚未写入本次会话。
    CO_RETURN_ON_ERROR(sessions);
    // Require a fresh session: other handles of a reopened one may be writing.
    // 仅空集合允许签发新随机凭证，共享已有会话的重开也不能获授。
    if (sessions->empty()) token = Uuid::random();
  }
  // 无论能否授权都要登记写会话，登记失败时不改内存中的凭证。
  CO_RETURN_ON_ERROR(co_await store(txn));
  // 直接引用调用方文件属性，避免只更新局部副本。
  auto &current = inode.asFile().exclusiveWriteToken;
  // 在覆盖前比较新旧凭证，判断凭证变化是否要求额外写回节点。
  const bool dirty = current != token;
  // 打开响应可带回新凭证，截断同步验证该凭证时要在同批会话被删除前查出唯一写者。
  current = token;
  // 返回的是节点是否变化，即使为假也已有待提交的会话写入。
  co_return dirty;
}

// 将普通会话或清理标记按同一格式加入事务。
CoTryTask<void> FileSession::store(IReadWriteTransaction &txn) const {
  XLOGF(DBG, "Store session {}", *this);

  // TODO: what if two client generate the same sessionId? should we check its existence at first?
  // 序列化完整记录，保留客户端标识和时间供后台扫描。
  auto value = serde::serialize(*this);
  // 客户端标识不在键中，相同文件和会话编号会定位到同一记录。
  auto keyByInode = SessionByInode::packKey(inodeId, sessionId);
  // 直接设置键值，不先检查重名，也不在此处提交事务。
  CO_RETURN_ON_ERROR(co_await txn.set(keyByInode, value));
  // auto keyByClient = SessionByClient::packKey(clientId.uuid, sessionId);
  // CO_RETURN_ON_ERROR(co_await txn.set(keyByClient, value));
  // 成功只说明变更已交给事务，打开流程还可能需要写回节点。
  co_return Void{};
}

// 关闭和后台清理都通过精确键删除一条会话。
CoTryTask<void> FileSession::remove(IReadWriteTransaction &txn) const {
  XLOGF(DBG, "Remove session {}", *this);

  // 只需两项编号即可重建键，无需重新读取时间和客户端字段。
  auto keyByInode = SessionByInode::packKey(inodeId, sessionId);
  // 批量关闭在调用前已撤销凭证，后台清理可留下旧凭证，但会话消失后它无法通过唯一写者检查。
  CO_RETURN_ON_ERROR(co_await txn.clear(keyByInode));
  // auto keyByClient = SessionByClient::packKey(clientId.uuid, sessionId);
  // CO_RETURN_ON_ERROR(co_await txn.clear(keyByClient));

  // 清除已登记，是否与其他元数据变更一起生效取决于事务提交。
  co_return Void{};
}

// 按文件编号低字节扫描普通写会话，刷新快照和清理失效会话各自从头遍历分片。
CoTryTask<FileSession::ScanResult> FileSession::scanPage(IReadOnlyTransaction &txn,
                                                         size_t shard,
                                                         std::optional<FileSession> prev,
                                                         size_t limit) {
  // 分片编号超出一个字节时没有对应扫描区间。
  if (shard >= kShard) {
    // 返回默认终止页，使扫描方无需再推进游标。
    co_return ScanResult{};
  }

  // 从保留编号的最大会话键之后起扫，跳过这个分片边界的填充区。
  auto beginKey = SessionByInode::packKey(InodeId(shard), Uuid::max());
  // 续扫时还要排除上页已经处理过的会话。
  if (prev) {
    // 用上一条记录的两个编号重建完整游标，同一文件的其他会话仍可读到。
    auto prevKey = SessionByInode::packKey(prev->inodeId, prev->sessionId);
    // 选择较大的下界，避免较早分片的游标让扫描退回本片起点之前。
    beginKey = std::max(beginKey, prevKey);
  }
  // 下一低字节分片的最小会话键作为排他上界。
  auto endKey = SessionByInode::packKey(InodeId(shard + 1), Uuid::zero());
  // 最后一片再递增会使小端编码的首字节回到零，必须另设终点。
  if (shard + 1 >= kShard) {
    // 以各位均为一的文件编号的最小会话键截断，排除所有待清理标记。
    endKey = SessionByInode::packKey(InodeId(~0ULL), Uuid::zero());
  }
  // 游标已到达或越过本片上界时没有可读的剩余区间。
  if (beginKey >= endKey) {
    // 直接结束本片，避免向数据库发出反向或空范围请求。
    co_return ScanResult{};
  }

  // 两端都排除，按本页条数上限执行一次普通范围读。
  auto result = co_await txn.getRange({beginKey, false}, {endKey, false}, static_cast<int32_t>(limit));
  // loadSessions 按页执行事务重试，重试仍失败时本轮刷新不会替换已发布的快照。
  CO_RETURN_ON_ERROR(result);
  // 刷新时在写锁内合并本页，清理时逐条检查超时和清理标记，后续页失败不会撤销已提交的删除。
  co_return toScanResult(std::move(*result));
}

// 单独分页读取清理标记，后台按会话编号关联需要清除的普通记录。
CoTryTask<FileSession::ScanResult> FileSession::listPrunePage(IReadOnlyTransaction &txn,
                                                              std::optional<Uuid> prev,
                                                              size_t limit) {
  // 清理标记统一挂在 InodeId(-1) 下，后台按会话编号匹配普通记录，不再比对客户端。
  auto prefix = SessionByInode::prefixOf(InodeId(-1));
  // 计算该特殊前缀之后的排他上界，避免跨到其他键空间。
  auto endKey = kv::TransactionHelper::prefixListEndKey(prefix);
  // KeySelector holds a string_view, so the begin key must outlive the read.
  // 首次从前缀开始，续页则持有上次末键的完整字符串直到异步读取完成。
  auto beginKey = prev ? SessionByInode::packKey(InodeId(-1), *prev) : prefix;
  // 首次包含前缀起点，续读排除已消费的会话编号。
  IReadOnlyTransaction::KeySelector begin(beginKey, /*inclusive=*/!prev.has_value());
  // 上界始终排除，所有页使用相同的结束位置。
  IReadOnlyTransaction::KeySelector end(endKey, false);
  // 每次只读一页快照，后台可跨事务续读，各页不保证共享同一读版本。
  auto result = co_await txn.snapshotGetRange(begin, end, static_cast<int32_t>(limit));
  // 查询错误不能视为队列耗尽，交由加载清理标记的调用方处理。
  CO_RETURN_ON_ERROR(result);
  // 复用普通扫描的键值核对和游标可推进性检查。
  co_return toScanResult(std::move(*result));
}

// std::string FileSession::prefix(Uuid clientId) { return SessionByClient::prefixOf(clientId); }
//
// std::string FileSession::packKey(Uuid clientId, Uuid sessionId) {
//   return SessionByClient::packKey(clientId, sessionId);
// }
//
// Result<std::pair<Uuid, Uuid>> FileSession::unpackByClientKey(std::string_view key) {
//   return SessionByClient::unpackKey(key);
// }
//
// CoTryTask<std::optional<FileSession>> FileSession::load(IReadOnlyTransaction &txn, ClientId clientId, Uuid session) {
//   co_return co_await loadSession<SessionByClient, Uuid>(txn, clientId.uuid, session);
// }
//
// CoTryTask<std::vector<FileSession>> FileSession::list(IReadOnlyTransaction &txn, Uuid clientId, bool snapshot) {
//   co_return co_await listSessions<SessionByClient>(txn, clientId, snapshot);
// }

}  // namespace hf3fs::meta::server
