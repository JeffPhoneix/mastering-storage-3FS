#pragma once

#include <folly/logging/xlog.h>
#include <optional>
#include <utility>

#include "common/utils/Coroutine.h"
#include "fbs/meta/Service.h"
#include "meta/store/DirEntry.h"
#include "meta/store/FileSession.h"
#include "meta/store/Inode.h"

namespace hf3fs::meta::server {

// 单次和批量创建共用此判定，命中后恢复原创建结果，跳过再次打开和截断。
inline bool isCreateReplay(const DirEntry &entry, const CreateReq &req) {
  // 只认普通文件目录项上与请求相同的非零标识，避免把两个未设置的标识当成同一次创建。
  return entry.isFile() && entry.uuid != Uuid::zero() && entry.uuid == req.uuid;
}

// Trusted clients generate a fresh UUID per logical create and preserve the
// request semantics when retrying. A matching UUID recovers that creation,
// including its original access despite restrictive file mode bits.
// Call after the type, parent, capability and file-state checks.
// Replay must not open or truncate the file again.
// A writable retry keeps the writer credential only if its session is still the
// only write session, as when the original response was lost. It never registers
// the session again. A sessionless writable retry revokes a credential granted since,
// as its original open did. The caller persists any change.
// 复查可写重试能否保留独占写凭证，返回值表示调用方是否需要写回 inode。
inline CoTryTask<bool> prepareCreateReplay(IReadWriteTransaction &txn, Inode &inode, const CreateReq &req) {
  XLOGF(DBG, "Replay committed create {}, inode {}", req.uuid, inode.id);
  // 只读重试不参与写会话竞争，直接沿用当前凭证状态。
  if (req.flags.accessType() == AccessType::READ) co_return false;
  // 即使快照里没有凭证，也要让并发授予凭证的 inode 写入触发提交冲突检查。
  CO_RETURN_ON_ERROR(co_await inode.addIntoReadConflict(txn));
  // 直接引用调用方持有的文件字段，撤销操作会改变后续响应和写回使用的同一份 inode。
  auto &token = inode.asFile().exclusiveWriteToken;
  // 没有可撤销的凭证时无需扫描会话，也不补发凭证。
  if (!token) co_return false;
  // 无会话的写请求无法证明自己是独占写者，重试时也要撤销后来授予的凭证。
  if (!req.session) {
    // 只清除内存中的凭证，不删除其他请求登记的会话。
    token.reset();
    // 通知单次创建写回 inode，批量创建则把改动并入本批的写回标记。
    co_return true;
  }
  // 以非快照方式最多读取两条会话，零条或多条都无法确定唯一写者。
  auto only = co_await FileSession::onlyWriter(txn, inode.id);
  // 查询失败不能当作没有写者，交给外层决定是否重试事务。
  CO_RETURN_ON_ERROR(only);
  // 仅当唯一写会话仍属于原请求时保留凭证，不重新登记会话。
  if (*only && (*only)->sessionId == req.session->session) co_return false;
  // 原会话消失、被替换或不再独占时，旧请求不能带回现有凭证。
  token.reset();
  // 将撤销结果交给调用方在同一事务内持久化。
  co_return true;
}

}  // namespace hf3fs::meta::server
