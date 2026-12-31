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

// 多级路径的 tryOpen 和按父目录合批的创建都据此识别重放，命中时 O_EXCL 不再触发重名错误。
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
// 重放沿用当前 inode，成功返回 true 仅表示本次撤销了独占写凭证，调用方需写回。
inline CoTryTask<bool> prepareCreateReplay(IReadWriteTransaction &txn, Inode &inode, const CreateReq &req) {
  XLOGF(DBG, "Replay committed create {}, inode {}", req.uuid, inode.id);
  // 只读重试不参与写会话竞争，直接沿用当前凭证状态。
  if (req.flags.accessType() == AccessType::READ) co_return false;
  // 在判空前就登记 inode 读冲突，让本事务有写入时也能检测快照之后的并发授予。
  CO_RETURN_ON_ERROR(co_await inode.addIntoReadConflict(txn));
  // 直接修改调用方构造响应和写回时共用的 inode。
  auto &token = inode.asFile().exclusiveWriteToken;
  // 没有可撤销的凭证时无需扫描会话，也不补发凭证。
  if (!token) co_return false;
  // 无会话的写请求无法证明自己是独占写者，重试时也要撤销后来授予的凭证。
  if (!req.session) {
    // 只清除内存中的凭证，不删除其他请求登记的会话。
    token.reset();
    // OpenOp 立即暂存改动，BatchedOp 则在同名请求处理完后统一写回。
    co_return true;
  }
  // 以非快照方式最多读取两条会话，零条或多条都无法确定唯一写者。
  auto only = co_await FileSession::onlyWriter(txn, inode.id);
  // 查询错误原样上送，不能按没有写者撤销凭证。
  CO_RETURN_ON_ERROR(only);
  // 只比较该 inode 下唯一会话的 sessionId，同一会话可由多个句柄共用。
  if (*only && (*only)->sessionId == req.session->session) co_return false;
  // 原会话消失、被替换或不再独占时，旧请求不能带回现有凭证。
  token.reset();
  // 将撤销结果交给调用方在同一事务内持久化。
  co_return true;
}

}  // namespace hf3fs::meta::server
