#pragma once

#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "fbs/core/user/User.h"

namespace hf3fs::core {
// 按给定的用户编号和盐值生成读写令牌，相同输入得到相同文本。
String encodeUserToken(uint32_t uid, uint64_t salt);
// encode with a salt drawn from a CSPRNG
// 创建用户或轮换令牌时由此重载随机选盐，返回值由 UserStore 写入用户属性。
String encodeUserToken(uint32_t uid);

// 只保存从令牌中解析出的值，原文本释放后仍可使用这些字段。
struct DecodedUserToken {
  // 令牌所属用户的编号，服务端据此查找用户记录，代理请求的执行身份可能不同。
  uint32_t uid;
  // 读写令牌携带签发时的盐值，只读令牌在同一位置携带源令牌摘要的前八字节。
  uint64_t salt;
  // 只读魔数对应 true，客户端可据此提前拒绝写入，服务端仍须核对用户记录。
  bool readonly;
};
// 检查编码、长度、魔数和校验和，成功只表示格式可解析，不保证令牌仍然有效。
Result<DecodedUserToken> decodeUserToken(std::string_view token);
// 供查找用户记录前提取强类型 UID，格式错误时返回解码错误。
Result<flat::Uid> decodeUidFromUserToken(std::string_view token);

// Derives a read-only token from a read-write token. The derived token embeds the first
// 8 bytes of sha256(rwToken), so it can be recomputed from the stored read-write tokens
// during validation and is never persisted; rotating or expiring the read-write token
// invalidates all tokens derived from it.
// 仅接受读写格式的源令牌，轮换后若旧令牌仍在宽限期内，其派生令牌也仍可通过校验。
Result<String> deriveReadonlyToken(std::string_view rwToken);

// Validates a presented token (read-write or derived read-only) against the user's stored
// read-write tokens. Returns whether the matched token is a read-only token.
// 调用方按令牌中的 UID 提供用户属性和校验时刻，成功值 true 表示只读，false 表示读写。
Result<bool> validateUserToken(const flat::UserAttr &attr, std::string_view token, UtcTime now);
}  // namespace hf3fs::core
