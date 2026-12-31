#include "fbs/storage/Common.h"

#include <cctype>
#include <fmt/format.h>
#include <folly/String.h>
#include <folly/base64.h>

#include "common/utils/Result.h"
#include "fbs/meta/Schema.h"
#include "fbs/storage/ChunkIdPrefix.h"
#include "scn/tuple_return/tuple_return.h"

namespace hf3fs::storage {

// 将两个无符号整数按高位在前的顺序编码为可按字节比较的定长块键。
ChunkId::ChunkId(uint64_t high, uint64_t low) {
  // 一次留足两个半部的空间，后续直接写入字符串存储。
  data_.resize(sizeof(high) + sizeof(low));
  // 小端主机要分别翻转两个整数，保持高半部仍排在前面。
  if constexpr (std::endian::native == std::endian::little) {
    // 高半部决定不同前缀之间的顺序。
    high = __builtin_bswap64(high);
    // 低半部也按大端排列，保证同前缀下按数值排序。
    low = __builtin_bswap64(low);
  }
  // 从首字节写入高八字节。
  *(reinterpret_cast<uint64_t *>(&data_[0])) = high;
  // 紧接高半部写入低八字节，不插入分隔符。
  *(reinterpret_cast<uint64_t *>(&data_[sizeof(high)])) = low;
}

// 基键至少八字节时，把末八字节当作一个大端整数累加，进位可能越过文件键的四字节块号。
ChunkId::ChunkId(const ChunkId &baseChunkId, uint64_t chunkIndex)
    : data_(baseChunkId.data_) {
  // 短键无法直接读取完整的低半部，走单独的补齐路径。
  if (data_.size() < sizeof(uint64_t)) {
    // 在左侧补零以保留已有字节的低位位置。
    data_.insert(data_.begin(), sizeof(uint64_t) - data_.size(), 0);
    // 此分支直接返回，即使序号非零也不会执行下面的加法。
    return;
  }

  // 只有末八字节之前的部分保证不变，恰好八字节时整个键都参与加法。
  auto lowPtr = reinterpret_cast<uint64_t *>(&data_[data_.size() - sizeof(uint64_t)]);

  // 小端机器上直接累加会把最低有效字节放错位置。
  if constexpr (std::endian::native == std::endian::little) {
    // 先还原主机整数，加上序号后转回大端，溢出不进到前缀。
    *lowPtr = __builtin_bswap64(__builtin_bswap64(*lowPtr) + chunkIndex);
  } else {
    // 大端主机可直接在原位置完成无符号加法。
    *lowPtr = *lowPtr + chunkIndex;
  }
}

// 按原宽度做大端加一，未回绕时可用作整个前缀的排他上界，全为 0xFF 时回绕为全零。
ChunkId ChunkId::incrementedAsBigEndian() const {
  // 保留原键供调用者继续用作范围起点。
  auto data = data_;
  // 从最低有效字节向前逐位传播进位。
  for (auto it = data.rbegin(); it != data.rend(); ++it) {
    // 自增后非零说明当前位已吸收进位。
    if (++*it != 0) {
      // 更高位保持原值即可结束。
      break;
    }
  }
  // 将改好的副本交给新键，空键仍为空。
  return ChunkId{std::move(data)};
}

// 在原键后追加零，升序续扫用它作下界，客户端也据此识别精确到单个键的删除请求。
ChunkId ChunkId::rangeEndForCurrentChunk() const {
  std::string data;
  // 为原键和额外的最小字节一次预留空间。
  data.reserve(data_.size() + 1);
  // 先保留全部前缀，即使其中含有零字节。
  data.append(data_);
  // 追加零得到字典序下紧邻的更大字符串。
  data.push_back(0);
  // 返回独立边界，原键仍可作为包含式下界。
  return ChunkId{std::move(data)};
}

// 在已有输出末尾追加分组十六进制，便于多个块键共用输出缓冲区。
void ChunkId::describeTo(std::string &out) const {
  // 两个半字节共用大写数字表。
  static constexpr char kHexDigits[] = "0123456789ABCDEF";
  // 按二进制长度处理，嵌入的零也要编码。
  const auto size = data_.size();
  // 空键不追加分隔符，也避免后面无符号长度减一回绕。
  if (size == 0) return;
  // 记住原内容末端以免覆盖调用者已写入的文本。
  const auto begin = out.size();
  // appended chars are pre-filled with the '-' separators; hex pairs skip over them
  // 每字节占两位，每四字节之间多留一个短横线。
  out.resize(begin + 2 * size + (size - 1) / 4, '-');
  // 扩容可能移动存储，完成后再取得写指针。
  char *o = out.data() + begin;
  // 按原始键顺序输出，保留数值前导零。
  for (size_t i = 0; i < size; ++i) {
    // 新组开始时跳过预填的分隔符，首组前无需跳过。
    if (i && i % 4 == 0) ++o;
    // 先转成无符号字节，避免右移时扩展符号位。
    const auto byte = uint8_t(data_[i]);
    // 先写高四位以匹配解析时的拼接顺序。
    *o++ = kHexDigits[byte >> 4];
    // 再写低四位并移动到下一对数字。
    *o++ = kHexDigits[byte & 0xF];
  }
}

// 为可读序列化生成不带语义说明的块键文本。
std::string ChunkId::describe() const {
  std::string ret;
  // 与追加接口共用分组规则，供 fromString 读回。
  describeTo(ret);
  return ret;
}

// 仅向采用文件布局的前缀开放类型名查询。
std::string_view blobChunkTypeName(uint8_t prefix) {
  // 超出 EC 的前缀即使已注册也不按 inode 布局解释。
  return prefix <= static_cast<uint8_t>(ChunkIdPrefix::EC) ? chunkIdPrefixName(prefix) : std::string_view{};
}

// 按前缀和长度选择块键解释方式，未知布局保留原十六进制表示。
std::string ChunkId::describeVerbose() const {
  // 先生成通用表示，文件块的语义说明将追加在其后。
  auto ret = describe();
  // 空键没有可供分派的类型字节。
  if (data_.empty()) return ret;

  // 将首字节作为无符号命名空间编号。
  auto prefix = static_cast<uint8_t>(data_[0]);

  // Range boundary: single prefix byte used by blobIdRange()/kvBlobIdRange() etc.
  // 单字节常用作范围边界，不能从中提取块号。
  if (data_.size() == 1) {
    // 仅为注册表中已知的边界追加名称。
    if (auto typeName = chunkIdPrefixName(prefix); !typeName.empty()) {
      fmt::format_to(std::back_inserter(ret), " [{} prefix]", typeName);
    }
    // 未注册的单字节边界仍能通过十六进制读回。
    return ret;
  }

  // Blob/File chunks: one of the blob layout prefixes (Data..EC), exactly 16 bytes.
  // Layout: [ChunkType:1][reserved:1][inodeId:8][layoutVer:2][chunkIdx:4]
  // 这里只按首字节和长度推断布局，未像 meta::ChunkId::unpack 那样校验第二字节。
  if (prefix <= static_cast<uint8_t>(ChunkIdPrefix::EC) && data_.size() == 16) {
    // 取与语义解析器共用的类型名。
    auto typeName = blobChunkTypeName(prefix);
    // 跳过类型和子类型，后者不会出现在语义文本中。
    uint64_t inodeId = 0;
    // 逐字节左移拼出大端的八字节 inode。
    for (int i = 2; i < 10; ++i) inodeId = (inodeId << 8) | uint8_t(data_[i]);
    // 布局版本占块号前的两个字节。
    uint16_t ver = (uint16_t(uint8_t(data_[10])) << 8) | uint8_t(data_[11]);
    // 块号单独累积，避免混入布局版本。
    uint32_t chunk = 0;
    // 末四字节按最高位在前恢复块序号。
    for (int i = 12; i < 16; ++i) chunk = (chunk << 8) | uint8_t(data_[i]);
    // 解析器默认版本为零，因此显示时可省略零版本。
    if (ver == 0) {
      fmt::format_to(std::back_inserter(ret), " [{} inode={:#x} chunk={}]", typeName, inodeId, chunk);
    } else {
      // 非零版本必须保留，否则同一 inode 会指向不同布局。
      fmt::format_to(std::back_inserter(ret), " [{} inode={:#x} ver={} chunk={}]", typeName, inodeId, ver, chunk);
    }
  }
  // KvCache chunks: prefix 0x10~0x13.
  // Layout: [KvChunkType:1][physicalKey = table + ':' + logicalKey]
  // 只有缓存类型区间内且带有键内容时才尝试拆表名。
  else if (prefix >= static_cast<uint8_t>(ChunkIdPrefix::KvData) &&
           prefix <= static_cast<uint8_t>(ChunkIdPrefix::KvEC) && data_.size() > 1) {
    // 使用注册名称标明缓存块的用途。
    auto typeName = chunkIdPrefixName(prefix);
    // 借用首字节之后的内容，视图只在当前键存活期间有效。
    std::string_view physicalKey(data_.data() + 1, data_.size() - 1);
    // 仅第一个冒号分隔表名，后续冒号属于逻辑键。
    auto colonPos = physicalKey.find(':');
    // Display a key string: printable ASCII as-is, otherwise b[hex] (same as kvcache displayKey).
    // Uses b[...] (brackets) because " and ' are stripped by ArgsParser's shell-style tokenizer.
    // 按整个逻辑键决定是否切换到二进制表示。
    auto kvDisplayKey = [](std::string_view s) -> std::string {
      // 用无符号值逐字节检查可打印范围。
      for (unsigned char c : s) {
        // 出现任一控制字节或非 ASCII 字节就编码整个键。
        if (c < 0x20 || c > 0x7e) {
          // 方括号内保留每个字节的十六进制，供语义解析器解码。
          return fmt::format("b[{}]", folly::hexlify(s));
        }
      }
      // 可打印空格会原样输出，但语义解析按空白分词，含空格的键不能靠这段显示文本可靠还原。
      return std::string(s);
    };
    // 找到分隔符时分别展示表名和逻辑键。
    if (colonPos != std::string_view::npos) {
      // 分隔符之前的字节作为表名原样显示。
      auto table = physicalKey.substr(0, colonPos);
      // 跳过冒号后允许逻辑键为空。
      auto logicalKey = physicalKey.substr(colonPos + 1);
      // 缓存键直接返回语义文本，不再追加前面生成的十六进制。
      return fmt::format("[{} table={} key={}]", typeName, table, kvDisplayKey(logicalKey));
    } else {
      // No table prefix — print whole physicalKey as key.
      // 无表名时整个物理键都按逻辑键展示。
      return fmt::format("[{} key={}]", typeName, kvDisplayKey(physicalKey));
    }
  }

  // 文件键返回带说明的文本，其余未识别布局只留下十六进制。
  return ret;
}

// 将可读序列化中的十六进制字节对还原为二进制块键。
Result<ChunkId> ChunkId::fromString(std::string_view str) {
  // 空文本可表示空键，无需类型前缀。
  if (str.empty()) {
    return ChunkId{};
  }
  ChunkId out;
  // 用可选值区分尚未读入高位与高位恰好为零。
  std::optional<uint8_t> half;
  // 顺序扫描数字，分隔符不消耗半字节位置。
  for (auto ch : str) {
    uint8_t value = 0;
    // 十进制数字直接映射到零至九。
    if ('0' <= ch && ch <= '9') {
      value = ch - '0';
    // 接受标准输出使用的大写十六进制字母。
    } else if ('A' <= ch && ch <= 'F') {
      value = ch - 'A' + 10;
    // 同时兼容小写输入。
    } else if ('a' <= ch && ch <= 'f') {
      value = ch - 'a' + 10;
    // 短横线可出现在任意位置，不校验分组宽度。
    } else if (ch == '-') {
      // 跳过分隔符时保留尚未配对的高位。
      continue;
    } else {
      // 其他字符使整个键解析失败，丢弃已拼出的部分。
      return makeError(StatusCode::kInvalidFormat, fmt::format("invalid chunk id: {}", str));
    }
    // 已存高位时，当前数字补齐一个字节。
    if (half) {
      // 按高位在前的顺序合并后追加到键尾。
      out.data_.push_back(*half * 16u + value);
      // 清空暂存，下一位重新作为高位。
      half = std::nullopt;
    } else {
      // 等待下一个有效数字补齐低位。
      half = value;
    }
  }
  // 末尾未配对的单个数字不会写入结果，也不会触发错误。
  return out;
}

namespace {

// Parse a decimal or 0x-hex integer from a string_view.
// 为 inode、布局版本和块号共用无符号数字解析。
std::optional<uint64_t> parseSemanticNumber(std::string_view s) {
  // 字段有名无值时向上层报告解析失败。
  if (s.empty()) return std::nullopt;
  // 累积使用无符号运算，未另行检测超出六十四位的输入。
  uint64_t val = 0;
  // 仅显式的两种十六进制前缀会改变基数。
  if (s.size() >= 2 && (s[0] == '0' && (s[1] == 'x' || s[1] == 'X'))) {
    // 跳过前缀后逐位读取，只有前缀时循环为空并得到零。
    for (size_t i = 2; i < s.size(); ++i) {
      char c = s[i];
      // 为下一位十六进制数字腾出低四位。
      val <<= 4;
      // 数字字符直接提供低位。
      if (c >= '0' && c <= '9')
        val |= (c - '0');
      // 小写字母从数值十起算。
      else if (c >= 'a' && c <= 'f')
        val |= (c - 'a' + 10);
      // 大写字母按相同数值范围接收。
      else if (c >= 'A' && c <= 'F')
        val |= (c - 'A' + 10);
      else
        // 非法位使调用者能按字段名报告格式错误。
        return std::nullopt;
    }
  } else {
    // 无前缀时按十进制逐位累积，包括前导零。
    for (char c : s) {
      // 符号、空格和其他非数字均不在此语法内。
      if (c < '0' || c > '9') return std::nullopt;
      // 先提升已有位的权重再纳入新数字。
      val = val * 10 + (c - '0');
    }
  }
  // 返回已解析数值，字段宽度由组装块键时决定。
  return val;
}

// Parse a string value, supporting b[hex] encoding for non-printable bytes
// (same convention as kvcache::displayKey/parseDisplayKey). Also accepts b'hex'
// and b"hex" for backward compatibility.
// 将表名或逻辑键解析成可含零字节的字符串。
std::optional<std::string> parseSemanticString(std::string_view s) {
  // 对明确标为二进制的字段严格按字节对解码。
  auto tryUnhex = [](std::string_view hex) -> std::optional<std::string> {
    // 奇数个数字无法组成完整字节，拒绝整个字段。
    if (hex.size() % 2 != 0) return std::nullopt;
    std::string out;
    // 每轮读取两位，已检查偶数长度以保证低位存在。
    for (size_t i = 0; i < hex.size(); i += 2) {
      // 逐位返回可选值，非法字符与数值零可区分。
      auto nibble = [](char c) -> std::optional<uint8_t> {
        // 数字位直接按字符差值解码。
        if (c >= '0' && c <= '9') return c - '0';
        // 小写字母允许读回 hexlify 的输出。
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        // 大写字母同样可表示十至十五。
        if (c >= 'A' && c <= 'F') return c - 'A' + 10;
        // 未识别字符不参与后续移位。
        return std::nullopt;
      };
      // 第一位将占输出字节的高四位。
      auto hi = nibble(hex[i]);
      // 第二位补齐同一字节的低四位。
      auto lo = nibble(hex[i + 1]);
      // 任一位非法都放弃已解出的前缀。
      if (!hi || !lo) return std::nullopt;
      // 拼成单字节写入，保留二进制零。
      out.push_back(static_cast<char>((*hi << 4) | *lo));
    }
    // 仅在全部字节对合法时交回解码结果。
    return out;
  };

  // 方括号形式至少要有一个内容字符才进入解码分支。
  if (s.size() >= 4 && s.starts_with("b[") && s.ends_with("]")) {
    // 去掉二进制标记和闭括号，只解析中间数字。
    return tryUnhex(s.substr(2, s.size() - 3));
  }
  // 单引号包裹的旧格式沿用相同字节对规则。
  if (s.size() >= 4 && s.starts_with("b'") && s.ends_with("'")) {
    return tryUnhex(s.substr(2, s.size() - 3));
  }
  // 双引号包裹的旧格式也只解码内部内容。
  if (s.size() >= 4 && s.starts_with("b\"") && s.ends_with("\"")) {
    return tryUnhex(s.substr(2, s.size() - 3));
  }
  // 未匹配完整包装时按字面值保存，包括过短的包装。
  return std::string(s);
}

// Map a type name to its prefix byte via the central registry, restricted to the
// namespaces whose layout the semantic parser can construct: blob/file (0x00~0x03)
// and KvCache (0x10~0x13). Other registered prefixes have their own id layouts
// that this parser does not understand, so their names are rejected here.
// 将语义类型限制在本文件能实际组装的两种键布局内。
std::optional<uint8_t> typeNameToPrefix(std::string_view name) {
  // 通过统一注册表解析名字，避免自行维护编号映射。
  auto prefix = chunkIdPrefixFromName(name);
  // 未知名称不能用作开头的类型标记。
  if (!prefix) return std::nullopt;
  // 文件类和缓存类各占一个连续区间，其间的编号不接受。
  if (*prefix <= static_cast<uint8_t>(ChunkIdPrefix::EC) || (*prefix >= static_cast<uint8_t>(ChunkIdPrefix::KvData) &&
                                                             *prefix <= static_cast<uint8_t>(ChunkIdPrefix::KvEC))) {
    // 合法前缀将直接写入最终键的首字节。
    return prefix;
  }
  // 其他已注册布局仍需调用者提供原始十六进制。
  return std::nullopt;
}

// 用注册名的缓存前缀选择可变长物理键布局。
bool isKvTypeName(std::string_view name) { return name.starts_with("Kv:"); }

// 解析可选类型名和空白分隔的字段，最后按命名空间组装键。
Result<ChunkId> fromSemanticString(std::string_view str) {
  // Trim.
  // 去除首部空白，字符分类前先消除符号扩展。
  while (!str.empty() && std::isspace(static_cast<unsigned char>(str.front()))) str.remove_prefix(1);
  // 从尾部去掉字段外的空白。
  while (!str.empty() && std::isspace(static_cast<unsigned char>(str.back()))) str.remove_suffix(1);
  // 纯空白内容没有可组装的语义字段。
  if (str.empty()) return makeError(StatusCode::kInvalidFormat, "empty semantic chunk id");

  // Tokenize by whitespace.
  // 分词只借用本次输入，最终二进制键另行持有内容。
  std::vector<std::string_view> tokens;
  {
    // 从修剪后的首字节开始推进游标。
    size_t pos = 0;
    // 每轮提取一个类型名或完整的字段赋值。
    while (pos < str.size()) {
      // 连续空白只充当一次分隔，值内空白也会切分词元。
      while (pos < str.size() && std::isspace(static_cast<unsigned char>(str[pos]))) ++pos;
      // 跳过空白后若已到末尾就不产生空词元。
      if (pos >= str.size()) break;
      // 记录本词起点以便随后截取视图。
      size_t start = pos;
      // 一直扫描到下一个空白或输入末尾。
      while (pos < str.size() && !std::isspace(static_cast<unsigned char>(str[pos]))) ++pos;
      // 保留等号和后面的内容，交给字段解析阶段拆分。
      tokens.push_back(str.substr(start, pos - start));
    }
  }
  // 缺少首词时不能继续探测类型。
  if (tokens.empty()) return makeError(StatusCode::kInvalidFormat, "empty semantic chunk id");

  // Determine if the first token is a type name.
  // 默认第一个词就参与字段解析。
  size_t kvStart = 0;
  // 省略类型名时采用文件数据块布局。
  std::string_view typeName = "Data";  // default
  // 只有能转换为受支持前缀的首词才被消费为类型。
  if (typeNameToPrefix(tokens[0])) {
    // 保存明确指定的命名空间供最终组装。
    typeName = tokens[0];
    // 跳过类型名，后续每个词都必须含等号。
    kvStart = 1;
  }

  // Parse key=value pairs.
  // 文件布局必须显式提供 inode，零值与缺失分开记录。
  std::optional<uint64_t> inode;
  // 版本先存为三十二位，组装时再收窄到十六位。
  std::optional<uint32_t> ver;
  // 块号先保留解析宽度，写入文件键时取低三十二位。
  std::optional<uint64_t> chunk;
  // 表名是否出现决定物理键是否需要分隔符。
  std::optional<std::string> table;
  // 逻辑键允许包含通过十六进制恢复的任意字节。
  std::optional<std::string> key;

  // 按输入次序赋值，重复字段以后一次为准。
  for (size_t i = kvStart; i < tokens.size(); ++i) {
    // 只在首个等号处分割，值中可继续包含等号。
    auto eqPos = tokens[i].find('=');
    // 缺少等号的词无法归入任何字段。
    if (eqPos == std::string_view::npos) {
      // 返回出错词元以便定位语法错误。
      return makeError(StatusCode::kInvalidFormat, fmt::format("expected key=value, got '{}'", tokens[i]));
    }
    // 等号左侧按字段名精确匹配。
    auto k = tokens[i].substr(0, eqPos);
    // 右侧保留空值，由具体字段决定是否接受。
    auto v = tokens[i].substr(eqPos + 1);

    // 文件标识可用十进制或带前缀的十六进制。
    if (k == "inode") {
      // 复用整数语法读取完整 inode。
      auto num = parseSemanticNumber(v);
      // 格式错误时立即返回，避免将无效输入当作零号 inode。
      if (!num) return makeError(StatusCode::kInvalidFormat, fmt::format("invalid inode: {}", v));
      // 保存数值供文件布局构造使用。
      inode = *num;
    // 版本字段用于区分同一文件的不同布局。
    } else if (k == "ver") {
      // 按与 inode 相同的进制规则读取版本。
      auto num = parseSemanticNumber(v);
      // 显式给出的非法版本不能按缺省版本处理。
      if (!num) return makeError(StatusCode::kInvalidFormat, fmt::format("invalid ver: {}", v));
      // 此处直接收窄，未检查高位是否丢失。
      ver = static_cast<uint32_t>(*num);
    // 块序号独立于 inode 和版本解析。
    } else if (k == "chunk") {
      // 按无符号数接收块索引。
      auto num = parseSemanticNumber(v);
      // 非法块号会中止解析，只有省略时才默认零。
      if (!num) return makeError(StatusCode::kInvalidFormat, fmt::format("invalid chunk: {}", v));
      // 组装前暂存完整数值。
      chunk = *num;
    // 表名和逻辑键均支持二进制表示。
    } else if (k == "table") {
      // 解开表名可能携带的十六进制包装。
      auto s = parseSemanticString(v);
      // 表名解码失败时不再拼接物理键。
      if (!s) return makeError(StatusCode::kInvalidFormat, fmt::format("invalid table: {}", v));
      // 接管表名字节，保留显式空表名的存在性。
      table = std::move(*s);
    // 缓存键字段提供物理键的逻辑部分。
    } else if (k == "key") {
      // 将逻辑键还原为原始字节序列。
      auto s = parseSemanticString(v);
      // 拒绝含错误十六进制字节对的键。
      if (!s) return makeError(StatusCode::kInvalidFormat, fmt::format("invalid key: {}", v));
      // 将解码结果移入可选字段以区别于未指定。
      key = std::move(*s);
    } else {
      // 未登记的字段名直接报错，避免静默忽略拼写错误。
      return makeError(StatusCode::kInvalidFormat, fmt::format("unknown field: {}", k));
    }
  }

  // 缓存布局使用表名和键，不消费前面读到的文件字段。
  if (isKvTypeName(typeName)) {
    // KV chunk: [prefix][physicalKey] where physicalKey = table:key or just key.
    // 首词已验证可解析，此处取得对应的类型字节。
    auto prefix = typeNameToPrefix(typeName);
    // 实际条件仅拒绝两项都缺失，单独给出表名也能通过。
    if (!table && !key)
      return makeError(StatusCode::kInvalidFormat, "KV chunk requires 'key=' (and optionally 'table=')");
    // 先构造不含类型前缀的物理键。
    std::string physicalKey;
    // 表名存在时放在最前面。
    if (table) physicalKey += *table;
    // 两字段都出现时才加入冒号，空字段也算出现。
    if (table && key) physicalKey += ':';
    // 逻辑键按原始长度追加，不受内部零字节影响。
    if (key) physicalKey += *key;
    std::string data;
    // 先写缓存命名空间，使不同类型的同名键可区分。
    data.push_back(static_cast<char>(*prefix));
    // 紧接类型字节追加物理键。
    data += physicalKey;
    // 将完整变长键的所有权移交给返回对象。
    return ChunkId{std::move(data)};
  }

  // Blob/file chunk: [prefix][reserved=0][inode BE8][ver BE2][chunk BE4]  (16 bytes).
  // 文件和对象布局都依赖 inode，缺失时拒绝构造。
  if (!inode) return makeError(StatusCode::kInvalidFormat, "blob chunk requires 'inode='");
  // 取出默认数据类型或显式对象类型的前缀。
  auto prefix = typeNameToPrefix(typeName);
  // 保留全部八字节 inode。
  uint64_t inodeVal = *inode;
  // 未提供版本时取零，提供时只保留布局容纳的低十六位。
  uint16_t verVal = ver.value_or(0);
  // 省略序号时定位到首块。
  uint64_t chunkVal = chunk.value_or(0);

  // We can use meta::ChunkId to handle the big-endian encoding, then fix up byte 0.
  // 复用元数据层的文件键构造规则，块号收窄为四字节。
  meta::ChunkId metaChunk(meta::InodeId(inodeVal), meta::LayoutVersion(verVal), static_cast<uint32_t>(chunkVal));
  // 打包得到与文件布局相同的大端字节串。
  std::string data = metaChunk.pack();
  // 只替换类型字节，第二字节仍为普通文件的 0x00，无法恢复其他子类型。
  data[0] = static_cast<char>(*prefix);
  // 返回独立持有打包结果的块键。
  return ChunkId{std::move(data)};
}

}  // namespace

// 接受格式化输出、裸字段和十六进制三种输入，按语法选择解析入口。
Result<ChunkId> ChunkId::fromVerboseString(std::string_view str) {
  // Trim whitespace.
  // 先去掉开头空白以识别外层包装。
  while (!str.empty() && std::isspace(static_cast<unsigned char>(str.front()))) str.remove_prefix(1);
  // 去掉结尾空白以准确判断闭括号。
  while (!str.empty() && std::isspace(static_cast<unsigned char>(str.back()))) str.remove_suffix(1);
  // 与裸十六进制入口一致，空输入表示空键。
  if (str.empty()) return ChunkId{};

  // Strip ChunkId(...) wrapper if present (copy-paste from describeVerbose output).
  // 仅在首尾都匹配时剥离格式化器添加的外壳。
  if (str.starts_with("ChunkId(") && str.ends_with(")")) {
    // 截取括号内部视图，保留可能同时存在的十六进制和说明。
    str = str.substr(8, str.size() - 9);
  }

  // Extract semantic part in brackets [...] if present (describeVerbose output).
  // Skip when '=' appears before the bracket — then the bracket belongs to a bare
  // semantic value like key=b[hex], handled below.
  // 以首个左方括号定位可能的语义说明。
  auto bracketPos = str.find('[');
  // 等号后的方括号属于二进制字段值，不能当成外层说明。
  if (bracketPos != std::string_view::npos && str.substr(0, bracketPos).find('=') == std::string_view::npos) {
    // 从末尾找闭括号，以容纳内部的二进制键包装。
    auto closePos = str.rfind(']');
    // 只有配对且方向正确的括号才可提取内容。
    if (closePos != std::string_view::npos && closePos > bracketPos) {
      // 去掉最外层括号，内部字段交由分词器处理。
      auto semantic = str.substr(bracketPos + 1, closePos - bracketPos - 1);
      // 优先尝试按字段重建块键。
      auto result = fromSemanticString(semantic);
      // 成功后直接采用语义值，不与前面的十六进制交叉核对。
      if (result) return result;
    }
    // Semantic parsing failed (e.g. a "[BlobKv:Meta prefix]" annotation whose layout
    // this parser doesn't understand). Parse only the hex prefix before the bracket,
    // so describeVerbose() output such as "20 [BlobKv:Meta prefix]" round-trips back
    // to the single 0x20 byte.
    // 括号内容解析失败时丢弃该错误，若左括号前只剩空白或没有字符，最终会读成空键。
    str = str.substr(0, bracketPos);
    // 清除数字与说明之间的分隔空白。
    while (!str.empty() && std::isspace(static_cast<unsigned char>(str.back()))) str.remove_suffix(1);
    // 外壳内若有前导空白也一并去掉。
    while (!str.empty() && std::isspace(static_cast<unsigned char>(str.front()))) str.remove_prefix(1);
  }

  // Bare semantic string without brackets, e.g. "Data inode=0x346 chunk=11".
  // 剩余文本含赋值符时按裸字段解析。
  if (str.find('=') != std::string_view::npos) {
    // 裸字段错误直接传给调用方，不再尝试十六进制。
    return fromSemanticString(str);
  }

  // No semantic part (or semantic parsing failed) — parse as raw hex.
  // 最后兼容带短横线的原始键，包括回退后为空的前缀。
  return fromString(str);
}

// 按块号直接索引调用方已排好的链数组，文件条带选链另由 meta::File::getChainId 完成。
GlobalKey GlobalKey::fromFileOffset(const std::vector<VersionedChainId> &chainIds,
                                    const ChunkId &baseChunkId,
                                    const size_t chunkSize,
                                    const size_t fileOffset) {
  // 调用者须提供非零块大小，整除舍去块内偏移。
  size_t chunkIndex = fileOffset / chunkSize;
  // 超出四字节块号范围时返回默认键，接口没有单独的错误码。
  if (chunkIndex > UINT32_MAX) return {};

  // 以文件基键和从零开始的块序号计算实际键。
  ChunkId chunkId(baseChunkId, chunkIndex);
  // 即使块号能用四字节表示，调用方仍须保证它小于数组长度。
  return {chainIds[chunkIndex], chunkId};
}

}  // namespace hf3fs::storage

namespace hf3fs::serde {
namespace {

// 为传输缓冲区和元数据内联内容共用先解码后替换的流程。
template <typename Buffer>
Result<Void> decodeBase64(Buffer &bytes, In<JsonObject> &in) {
  // 从 RPC JSON 中读取承载二进制内容的字符串。
  auto encoded = in.parseString();
  // 输入类型错误时原样传递解析状态，目标保持原值。
  RETURN_ON_ERROR(encoded);
  // 按预计解码长度分配临时容器，隔离尚未验证的数据。
  Buffer decoded(folly::base64DecodedSize(*encoded), 0);
  // 检查解码器的成功标志，避免把部分输出交给上层。
  if (!folly::base64DecodeRuntime(*encoded, reinterpret_cast<char *>(decoded.data())).is_success) {
    // 非法编码统一映射为 RPC JSON 格式错误。
    return makeError(StatusCode::kSerdeInvalidJson, "invalid base64 data");
  }
  // 完整解码成功后才替换调用者持有的字节。
  bytes = std::move(decoded);
  // 空内容也能作为成功结果交回。
  return Void{};
}

}  // namespace

// RPC JSON 需要传输实际数据，不能使用只显示长度的可读摘要。
void SerdeMethod<storage::UInt8Vector>::serializeRpcJson(const storage::UInt8Vector &o, Out<JsonObject> &out) {
  // 按向量的完整字节视图编码，嵌入零不会截断内容。
  out.value(folly::base64Encode(o));
}

// 从 RPC JSON 恢复随请求或响应传输的字节向量。
Result<Void> SerdeMethod<storage::UInt8Vector>::deserializeRpcJson(storage::UInt8Vector &o, In<JsonObject> &in) {
  // 将解码结果写入向量成员并透传错误状态。
  return decodeBase64(o.data, in);
}

// 将块元数据中的内联正文编码成 JSON 可承载的字符串。
void SerdeMethod<storage::InlineData>::serializeRpcJson(const storage::InlineData &o, Out<JsonObject> &out) {
  // 对完整正文做 Base64 编码，保留非文本字节。
  out.value(folly::base64Encode(o));
}

// 还原元数据所携带的内联块内容。
Result<Void> SerdeMethod<storage::InlineData>::deserializeRpcJson(storage::InlineData &o, In<JsonObject> &in) {
  // 直接以字符串派生容器接收结果，失败时保留原正文。
  return decodeBase64(o, in);
}

}  // namespace hf3fs::serde
