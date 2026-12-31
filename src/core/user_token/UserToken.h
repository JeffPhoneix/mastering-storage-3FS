#pragma once

#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "fbs/core/user/User.h"

namespace hf3fs::core {
// 按给定的用户编号和盐值生成读写令牌，相同输入得到相同文本。
String encodeUserToken(uint32_t uid, uint64_t salt);
// encode with a salt drawn from a CSPRNG
// UserStore 创建用户或轮换令牌时，只有未指定令牌文本才调用此重载随机选盐。
String encodeUserToken(uint32_t uid);

// 只保存从令牌中解析出的值，原文本释放后仍可使用这些字段。
struct DecodedUserToken {
  // 令牌所属用户的编号，服务端据此查找用户记录，代理请求的执行身份可能不同。
  uint32_t uid;
  // 读写令牌携带签发时的盐值，只读令牌在同一位置携带源令牌摘要的前八字节。
  uint64_t salt;
  // 只读魔数对应 true，客户端检查 Blob 目录写权限时可据此提前拒绝请求。
  bool readonly;
};
// 检查编码、长度、魔数和校验和，成功只表示格式可解析，不保证令牌仍然有效。
Result<DecodedUserToken> decodeUserToken(std::string_view token);
// 返回查找候选用户记录的 UID，不能据此认定请求有权以该用户身份执行。
Result<flat::Uid> decodeUidFromUserToken(std::string_view token);

// Derives a read-only token from a read-write token. The derived token embeds the first
// 8 bytes of sha256(rwToken), so it can be recomputed from the stored read-write tokens
// during validation and is never persisted; rotating or expiring the read-write token
// invalidates all tokens derived from it.
// 只检查源令牌是否符合读写格式，即使源令牌已过期也能派生出只读文本。
Result<String> deriveReadonlyToken(std::string_view rwToken);

// Validates a presented token (read-write or derived read-only) against the user's stored
// read-write tokens. Returns whether the matched token is a read-only token.
// 调用方须按令牌中的 UID 选取用户属性，此处只匹配令牌并按 now 检查期限，不另比对 attr.uid。
// 校验成功时 true 表示只读，false 表示读写，轮换后仍在宽限期内的旧令牌及其派生值都可通过。
Result<bool> validateUserToken(const flat::UserAttr &attr, std::string_view token, UtcTime now);
}  // namespace hf3fs::core
