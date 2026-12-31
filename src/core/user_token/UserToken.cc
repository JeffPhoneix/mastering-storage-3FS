#include "UserToken.h"

#include <folly/Random.h>
#include <folly/base64.h>
#include <folly/hash/Checksum.h>
#include <folly/lang/Bits.h>
#include <folly/ssl/OpenSSLHash.h>

namespace hf3fs::core {
namespace {
// 用户记录中保存的读写令牌使用此标记，校验时可直接比较文本。
const uint16_t magicNum = 0xF1DB;          // read-write token
// 派生令牌使用独立标记，校验时需要从用户记录中的读写令牌重新派生。
const uint16_t readonlyMagicNum = 0xF1DC;  // read-only token derived from a read-write token
// 下标是字段顺序中的字节位置，表值是该字节在 Base64 编码前的位置，解码也按此表取回。
// clang-format off
constexpr std::array<uint8_t, 18> mapping = {
  12, 6, 0,
  13, 7, 1,
  14, 8, 2,
  15, 9, 3,
  16, 10, 4,
  17, 11, 5,
};
// clang-format on

// 两种令牌共用同一布局，调用方通过魔数和盐值区分签发与派生。
String packToken(uint16_t magic, uint32_t uid, uint64_t salt) {
  // 下方直接复制整数的内存表示，限定小端序才能保持既有令牌的字节顺序。
  static_assert(folly::Endian::order == folly::Endian::Order::LITTLE);

  // 前十四字节容纳三个字段，末四字节留给校验和。
  std::array<uint8_t, 18> tmp;
  // 写入游标始终指向下一个字段的起点。
  auto *p = tmp.data();

  // 首字段固定占两字节，读写和只读令牌的后续字段偏移相同。
  static_assert(sizeof(magic) == 2);
  // 把令牌类型纳入后续校验和的计算范围。
  std::memcpy(p, &magic, sizeof(magic));
  // 跳过魔数，紧接着写用户编号。
  p += sizeof(magic);

  // 用户编号占四字节，保证盐值从偏移六开始。
  static_assert(sizeof(uid) == 4);
  // 按字节复制，避免在偏移二处通过未对齐的整数指针写入。
  std::memcpy(p, &uid, sizeof(uid));
  // 游标越过用户编号后直接写盐值，不插入结构体对齐填充。
  p += sizeof(uid);

  // 随机盐和派生摘要前缀都必须填满八字节。
  static_assert(sizeof(salt) == 8);
  // 即使用户编号相同，不同盐值也会改变令牌正文。
  std::memcpy(p, &salt, sizeof(salt));
  // 此时游标位于偏移十四，指向正文后的校验字段。
  p += sizeof(salt);

  // 以零为初值对尚未重排的正文计算 CRC，解码端按同一顺序复算。
  auto crc = folly::crc32(tmp.data(), 14, 0);
  // 校验值必须恰好占用缓冲区剩余的四字节。
  static_assert(sizeof(crc) == 4);
  // 将校验值附在正文后，一并参与位置重排。
  std::memcpy(p, &crc, sizeof(crc));

  // 单独存放重排结果，避免覆盖尚未读取的源字节。
  std::array<char, 18> buffer;
  // 遍历正文和校验和的全部字节，每个目标位置只写一次。
  for (size_t i = 0; i < 18; ++i) {
    // 将原始位置 i 的字节放到解码端约定的读取位置。
    buffer[mapping[i]] = tmp[i];
  }
  // 按完整长度编码，以免二进制字段中的零字节截断令牌。
  return folly::base64Encode(std::string_view(buffer.data(), buffer.size()));
}
}  // namespace

// 显式给盐时直接封装为读写令牌，不再抽取新的随机数。
String encodeUserToken(uint32_t uid, uint64_t salt) { return packToken(magicNum, uid, salt); }

// 还原并检查令牌字段，整个过程不查询用户记录或有效期。
Result<DecodedUserToken> decodeUserToken(std::string_view token) {
  // 将 Folly 报告的 Base64 解码异常转换为调用方可传播的格式错误。
  try {
    // 先得到重排后的二进制内容，长度检查针对解码结果。
    auto decoded = folly::base64Decode(token);
    // 固定位置表只适用于完整的十八字节，过短或带多余内容都直接拒绝。
    if (decoded.size() != 18) return makeError(StatusCode::kInvalidFormat, "Decode token fail: invalid format");

    // 恢复打包时计算 CRC 所用的字段顺序。
    std::array<uint8_t, 18> tmp;
    // 按原始位置依次取回字节，直到末尾的校验和也恢复完整。
    for (size_t i = 0; i < 18; ++i) {
      // 打包时写入 mapping[i] 的正是原始位置 i 的内容。
      tmp[i] = decoded[mapping[i]];
    }

    // 用两字节魔数判断后续应按哪种令牌校验。
    uint16_t mn = 0;
    // 用户编号和随令牌传来的校验值各占四字节。
    uint32_t uid = 0, crc = 0;
    // 两种令牌都先原样读取八字节，具体含义由魔数决定。
    uint64_t salt = 0;
    // 从已恢复顺序的缓冲区起点逐字段读取。
    auto *p = tmp.data();
    // 先取出类型标记，稍后只接受两种已知取值。
    std::memcpy(&mn, p, sizeof(mn));
    // 越过魔数到达用户编号的起点。
    p += sizeof(mn);
    // 取出供 UserStoreEx 查找用户属性的编号。
    std::memcpy(&uid, p, sizeof(uid));
    // 按打包宽度前进到偏移六。
    p += sizeof(uid);
    // 保留盐值或摘要前缀，解码本身无法确认对应的源令牌。
    std::memcpy(&salt, p, sizeof(salt));
    // 跳过正文最后一个字段，定位到随包校验值。
    p += sizeof(salt);
    // 单独读取末四字节，复算时不把它们计入正文。
    std::memcpy(&crc, p, sizeof(crc));

    // 未知标记不能默认归入读写分支。
    if (mn != magicNum && mn != readonlyMagicNum) {
      // 与长度错误一样按格式错误返回，不交出已读取的用户编号。
      return makeError(StatusCode::kInvalidFormat, "Decode token fail: invalid format");
    }

    // 复用打包时的长度和初值，在还原后的十四字节上计算期望值。
    auto expectedCrc = folly::crc32(tmp.data(), 14, 0);
    // 校验值不一致时，调用方不能使用这次解析出的字段。
    if (crc != expectedCrc) {
      // 保留 CRC 失败的具体原因，错误码仍与其他解码失败一致。
      return makeError(StatusCode::kInvalidFormat, "Decode token fail: invalid crc");
    }
    // 只有已识别的只读魔数会使返回结构中的 readonly 为真。
    return DecodedUserToken{uid, salt, mn == readonlyMagicNum};
  } catch (const folly::base64_decode_error &e) {
    // 将解码器的诊断附在格式错误中，调用方无需捕获第三方异常。
    return makeError(StatusCode::kInvalidFormat, "Decode token fail: {}", e.what());
  }
}

// 用户查询只需要编号，但仍须先通过完整的格式检查。
Result<flat::Uid> decodeUidFromUserToken(std::string_view token) {
  // 两种令牌都携带源用户编号，使用同一解码路径。
  auto r = decodeUserToken(token);
  // 解码失败时直接传回错误，避免用未验证的字段查询用户。
  RETURN_ON_ERROR(r);
  // 转成用户存储接口使用的强类型，后续仍须核对令牌文本。
  return flat::Uid{r->uid};
}

// 管理命令展示和服务端验证共用此确定性派生过程，无需保存只读副本。
Result<String> deriveReadonlyToken(std::string_view rwToken) {
  // 从源文本提取所属用户和类型，摘要计算仍使用原文本。
  auto decoded = decodeUserToken(rwToken);
  // 源令牌格式有误时不生成派生结果。
  RETURN_ON_ERROR(decoded);
  // 服务端只从存储的读写令牌重算一次，不能再从只读令牌继续派生。
  if (decoded->readonly) {
    // 即使解码成功，只读类型也不符合此接口的输入约定。
    return makeError(StatusCode::kInvalidFormat, "Cannot derive from a read-only token");
  }

  // 为 SHA-256 的完整输出预留空间，再截取令牌字段能容纳的部分。
  std::array<uint8_t, 32> digest;
  // 对读写令牌的完整 Base64 文本求摘要，验证端必须使用相同文本才能复现结果。
  folly::ssl::OpenSSLHash::sha256(folly::MutableByteRange(digest.data(), digest.size()),
                                  folly::ByteRange(reinterpret_cast<const uint8_t *>(rwToken.data()), rwToken.size()));

  // 复用盐值字段承载摘要前缀，派生过程不引入新的随机量。
  uint64_t salt = 0;
  // 编译期确认读取一个盐值不会越过摘要末尾。
  static_assert(sizeof(salt) <= digest.size());
  // 直接复制开头八字节，后续打包会按相同内存顺序写回。
  std::memcpy(&salt, digest.data(), sizeof(salt));
  // 沿用源用户编号并换成只读魔数，使服务端仍能定位同一用户记录。
  return packToken(readonlyMagicNum, decoded->uid, salt);
}

// 在调用方提供的用户属性快照上同步校验，成功值供 UserStoreEx 设置本次请求的只读标志。
Result<bool> validateUserToken(const flat::UserAttr &attr, std::string_view token, UtcTime now) {
  // 根据提交的令牌格式选择直接比较或重新派生。
  auto decoded = decodeUserToken(token);
  // 格式失败先于匹配检查，保留解码器的错误码。
  RETURN_ON_ERROR(decoded);
  // 读写令牌在用户记录中有原文，无需计算派生摘要。
  if (!decoded->readonly) {
    // 先查当前令牌，再按 now 检查匹配的历史令牌，透传过期或不匹配错误。
    RETURN_ON_ERROR(attr.validateToken(token, now));
    // false 是成功结果，表示令牌本身没有附加只读限制。
    return false;
  }

  // read-only tokens are not stored: recompute the derivation from each stored read-write token.
  // 在本次调用内逐个检查候选源令牌，匹配和有效期判断分开进行。
  auto matches = [&](const flat::Token &rwToken) {
    // 用记录中的读写文本重算该用户对应的只读令牌。
    auto derived = deriveReadonlyToken(rwToken);
    // 候选无法派生时视为未命中，否则要求整个派生文本与请求一致。
    return derived.hasValue() && *derived == token;
  };
  // 当前读写令牌没有截止时间，其派生值命中后无需检查历史记录。
  if (matches(attr.token)) {
    // true 表示令牌校验通过且仅限只读，调用方还需按请求身份做权限检查。
    return true;
  }
  // 轮换时保留的旧令牌追加在末尾，从最近一次保留的记录开始查找。
  for (auto it = attr.tokens.rbegin(); it != attr.tokens.rend(); ++it) {
    // 仅在派生值命中时检查期限，其他过期记录不影响本次校验。
    if (matches(it->token)) {
      // 截止时间为零或严格晚于 now 才有效，等于非零截止时间时已过期。
      if (it->active(now)) {
        // 旧读写令牌仍有效，其派生令牌继续沿用只读限制。
        return true;
      }
      // 首个匹配项已过期就立即返回，不再查找更早的记录。
      return makeError(StatusCode::kTokenStale);
    }
  }
  // 当前和历史令牌都无法复现请求文本，区别于找到来源但已过期。
  return makeError(StatusCode::kTokenMismatch);
}

// The salt only needs to make tokens issued for the same uid distinct, but it is also the
// only secret part of the token, so draw it from a CSPRNG for full 64-bit entropy instead
// of the (predictable, wall-clock correlated) FDB read version used before.
// 每次自动签发都为该 UID 抽取一个安全随机的 64 位盐值，再走统一的读写封装路径。
String encodeUserToken(uint32_t uid) { return encodeUserToken(uid, folly::Random::secureRandom<uint64_t>()); }
}  // namespace hf3fs::core
