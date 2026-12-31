#pragma once

#include <cstdint>
#include <folly/String.h>
#include <optional>
#include <string>
#include <string_view>

#include "client/kvcache/KvCacheBlobMeta.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "fbs/storage/Common.h"
#include "fmt/core.h"

namespace hf3fs::kvcache {

// 物理键加上类型字节后使用存储层的块标识传递。
using hf3fs::storage::ChunkId;

// ============================================================================
// BinaryKey — string wrapper that prints as hex when containing non-printable bytes
// ============================================================================

/// Thin wrapper around std::string for keys that may contain binary data.
/// fmt prints printable ASCII as-is, otherwise as b'hex'.
// 让二进制键按原字节参与寻址，仅在格式化时转换成可读文本。
struct BinaryKey {
  // 自持完整字节串，内嵌零字节也属于键的一部分。
  std::string str;

  // 默认构造产生空串，是否允许空键由业务校验决定。
  BinaryKey() = default;
  // 接收拥有存储空间的字符串，直接接管其内容。
  BinaryKey(std::string s)
      : str(std::move(s)) {}
  // 按视图长度复制字节，结果不再依赖原缓冲区寿命。
  BinaryKey(std::string_view s)
      : str(s) {}
  // 指针重载按零终止字符串读取，带内嵌零的键需使用有长度的重载。
  BinaryKey(const char *s)
      : str(s) {}

  // 向接受字符串引用的寻址函数借出原始字节，引用依赖当前对象。
  operator const std::string &() const { return str; }

  // 判断是否完全没有字节，单个零字节仍算非空。
  bool empty() const { return str.empty(); }
  // 返回实际字节数，供哈希函数与数据指针配对使用。
  size_t size() const { return str.size(); }
  // 借出连续存储的起点，计算哈希时不依赖终止符。
  const char *data() const { return str.data(); }
  // 提供零终止表示，按 C 字符串消费时只能看到首个零之前的部分。
  const char *c_str() const { return str.c_str(); }
  // 只读遍历从键的首字节开始。
  auto begin() const { return str.begin(); }
  // 尾迭代器按实际长度界定范围，不把结尾终止符算进键。
  auto end() const { return str.end(); }
};

// ============================================================================
// KvBlobKey — unique key identifying a blob in the KvCache tree
// ============================================================================

/// Unique key identifying a blob in the KvCache tree.
// 把对象标识与树内位置一起交给客户端，不同映射策略会使用其中不同字段。
struct KvBlobKey {
  // 表名和逻辑键决定块号后缀，根键和深度即使参与选链，也无法区分同链同表下的同名对象。
  std::string key;                  // Blob unique identifier
  // 同树节点共用的逻辑根键，用于确定链窗口或分区。
  std::string root;                 // Root key of the tree
  // 根深度为零，文件布局按深度在分区内逐链推进。
  uint32_t depth = 0;               // Depth in the tree (root node depth=0)
  // 此字段只校验非空，写入重试用 BlobWriteCtx 的标签，条件删除用 KvBlobInfo.meta.etag。
  std::optional<std::string> etag;  // Optional ETag for conditional read/write. Must be globally unique (UUID).

  // 空对象可先构造再填充，默认键值无法通过校验。
  KvBlobKey() = default;
  // 接管键、根和可选版本并记下深度，构造本身不检查一致性。
  KvBlobKey(std::string key, std::string root, uint32_t depth, std::optional<std::string> etag = std::nullopt)
      : key(std::move(key)),
        root(std::move(root)),
        depth(depth),
        etag(std::move(etag)) {}

  /// Validate key consistency.
  // 在发起按键操作前检查必要字段和根节点约束。
  Result<Void> validate() const {
    // 缺少对象键时无法生成有效的表内记录。
    if (key.empty()) {
      // 把空键归为参数错误，调用方可在路由前退出。
      return makeError(StorageClientCode::kInvalidArg, "blob key is empty");
    }
    // 非根节点也需要根键来定位同一棵树。
    if (root.empty()) {
      // 不从子键推测缺失的根，直接拒绝请求。
      return makeError(StorageClientCode::kInvalidArg, "blob root key is empty");
    }
    // 只在零深度要求当前键和根键相同。
    if (depth == 0 && key != root) {
      // 拒绝把其他节点描述成根的输入。
      return makeError(StorageClientCode::kInvalidArg, "depth=0 but key != root");
    }
    // 省略标签合法，显式传入时不检查 UUID 格式或全局唯一性。
    if (etag.has_value() && etag->empty()) {
      return makeError(StorageClientCode::kInvalidArg, "etag must not be empty when provided");
    }
    // 字段一致只表示参数通过检查，不代表对象已经存在。
    return Void{};
  }

  /// Parse "key@root:depth" (or simplified "key") back into a KvBlobKey.
  /// Key components in b'hex' format are automatically decoded.
  // 为命令行恢复逻辑键和树位置，返回值不包含条件版本。
  static Result<KvBlobKey> fromString(const std::string &s);
};

// ============================================================================
// Table name validation and physical key encoding/decoding
// ============================================================================

/// Validate table name: 1-16 bytes, no ':'.
// 检查表名能否作为已配置表和未知表共同识别的物理键前缀。
inline Result<Void> validateTableName(const std::string &table) {
  // 长度按字节计算，必须与未知表扫描允许的范围一致。
  if (table.empty() || table.size() > 16) {
    // 拒绝缺失或超过十六字节的表名。
    return makeError(StorageClientCode::kInvalidArg, "table name must be 1-16 bytes");
  }
  // 扫描按第一个冒号拆分，表名内出现冒号会改变实际归属。
  if (table.find(':') != std::string::npos) {
    // 在拼出歧义前缀前返回参数错误。
    return makeError(StorageClientCode::kInvalidArg, "table name must not contain ':'");
  }
  // 这里只检查命名规则，validateAndGetConfig 还会查表，未知表扫描只按键格式拆分。
  return Void{};
}

/// Construct physical key = table + ':' + logicalKey.
// 将表名与逻辑键编码成路由哈希和块寻址共用的字节串。
inline BinaryKey makePhysicalKey(const std::string &table, const std::string &logicalKey) {
  // 在独立缓冲区内拼接，不改变调用者的键。
  std::string result;
  // 为表名、单字节分隔符和完整逻辑键预留容量。
  result.reserve(table.size() + 1 + logicalKey.size());
  // 表名进入哈希输入，同名逻辑键可分属不同表。
  result.append(table);
  // 以首个冒号分隔表名与任意二进制后缀。
  result.push_back(':');
  // 按实际长度追加逻辑键，保留其中的冒号和零字节。
  result.append(logicalKey);
  // 移交物理键，类型字节由构造块标识的步骤另加。
  return BinaryKey(std::move(result));
}

/// Strip known table prefix from physical key, returns logical key.
// 已知表列举依靠扫描范围保证前缀正确，此处不再比对表名。
inline BinaryKey parsePhysicalKey(const std::string &physicalKey, const std::string &table) {
  // 前缀长度包含表名之后的一个分隔字节。
  auto prefixLen = table.size() + 1;  // table + ':'
  // 保留后缀中的冒号和零字节，恰好只有表名前缀时会得到空键，此处不调用 KvBlobKey::validate。
  return BinaryKey(physicalKey.substr(prefixLen));
}

/// Convert a KvBlobKey (key string) to a ChunkId with KvDataChunk (0x10) prefix.
///
/// The ChunkId is formed by prepending the KvDataChunk prefix byte to the key bytes.
///
/// @param key  The blob key string.
/// @return ChunkId with 0x10 prefix.
// 客户端传入带表名的物理键，得到能派生其他块类型的对象标识。
inline ChunkId blobKeyToChunkId(const std::string &key) {
  // 单独组装存储层使用的标识。
  std::string id;
  // 为物理键前面的类型字节多留一位。
  id.reserve(1 + key.size());
  // 数据块前缀也是后续转换元数据块和回收块的基准。
  id.push_back(static_cast<char>(KvChunkType::KvDataChunk));
  // 复制完整物理键，确保不同块类型可共用同一后缀。
  id.append(key);
  // 把组装好的字节串交给块标识持有。
  return ChunkId(std::move(id));
}

// ============================================================================
// Key display and parsing — binary-safe printing and round-trip serialization
// ============================================================================

/// Display a binary string: printable ASCII as-is, otherwise b[hex].
/// Uses b[...] (brackets) because " and ' are stripped by ArgsParser's shell-style tokenizer.
// 将任意键转换为命令行可显示的文本，方括号可避开引号剥离。
inline std::string displayKey(std::string_view s) {
  // 按无符号字节检查，避免高位字节被当成负字符。
  for (unsigned char c : s) {
    // 任一字节超出可打印 ASCII 范围就切换整串表示。
    if (c < 0x20 || c > 0x7e) {
      // 编码整个键，避免混合文本和转义片段造成边界不清。
      return fmt::format("b[{}]", folly::hexlify(s));
    }
  }
  // 纯可打印输入原样输出，不额外转义形似编码的字面量。
  return std::string(s);
}

/// Parse a display-formatted key: b[hex], b"hex", or b'hex' → unhexlify, otherwise as-is.
/// Inverse of displayKey(). Accepts b"..." and b'...' for backward compatibility.
// 识别三种完整的十六进制外壳，匹配外壳后不再回退成普通文本。
inline Result<std::string> parseDisplayKey(const std::string &s) {
  // 统一解码内部字符，由外层分支补充具体格式的错误信息。
  auto tryUnhex = [](const std::string &hex) -> std::optional<std::string> {
    // 解码输出可包含任意字节，包括零。
    std::string out;
    // 用空可选值区分解码失败和成功得到空串。
    if (!folly::unhexlify(hex, out)) return std::nullopt;
    // 把还原后的字节交给匹配该外壳的分支。
    return out;
  };
  // 方括号形式至少包含前导字母及一对括号。
  if (s.size() >= 3 && s.starts_with("b[") && s.ends_with("]")) {
    // 去掉两字节开头和末尾括号后尝试解码。
    if (auto r = tryUnhex(s.substr(2, s.size() - 3))) return *r;
    // 括号完整但内容非法时指出原始输入。
    return MAKE_ERROR_F(StorageClientCode::kInvalidArg, "invalid hex in b[...]: '{}'", s);
  }
  // 兼容旧的双引号表示，要求首尾配对。
  if (s.size() >= 3 && s.starts_with("b\"") && s.ends_with("\"")) {
    // 双引号不属于实际键字节。
    if (auto r = tryUnhex(s.substr(2, s.size() - 3))) return *r;
    // 双引号内的非法十六进制也按参数错误返回。
    return MAKE_ERROR_F(StorageClientCode::kInvalidArg, "invalid hex in b\"...\": '{}'", s);
  }
  // 旧的单引号形式走相同的字节还原流程。
  if (s.size() >= 3 && s.starts_with("b'") && s.ends_with("'")) {
    // 只对单引号内的负载解码。
    if (auto r = tryUnhex(s.substr(2, s.size() - 3))) return *r;
    // 解码失败时保留单引号形式便于定位输入。
    return MAKE_ERROR_F(StorageClientCode::kInvalidArg, "invalid hex in b'...': '{}'", s);
  }
  // 不匹配完整外壳的字符串直接作为逻辑字节串。
  return s;
}

/// Parse "key@root:depth" (or simplified "key") back into a KvBlobKey.
// 将命令行输入拆成对象键、根键和深度，字段合法性仍由请求校验。
inline Result<KvBlobKey> KvBlobKey::fromString(const std::string &s) {
  // Find '@' separator (not inside b[...], b"...", or b'...')
  // 尚未遇到外部的分隔符时按根节点简写处理。
  std::string::size_type atPos = std::string::npos;
  // 保存当前引号类型，零表示不在引号形式内。
  char bQuoteChar = 0;
  // 独立记录方括号范围，避免把内部字符当作树位置分隔符。
  bool inBracket = false;
  // 扫完整串以最后一个外部的 @ 为准，之前的仍留在键里。
  for (size_t i = 0; i < s.size(); i++) {
    // 仅把紧跟字母 b 的左括号视作编码开头。
    if (s[i] == '[' && i > 0 && s[i - 1] == 'b') {
      // 直到右括号出现前暂停识别外部分隔符。
      inBracket = true;  // enter b[...]
    // 只有已进入方括号范围才处理其结束符。
    } else if (s[i] == ']' && inBracket) {
      // 恢复对后续树位置分隔符的识别。
      inBracket = false;  // exit b[...]
    // 兼容紧跟字母 b 的单引号和双引号开头。
    } else if ((s[i] == '\'' || s[i] == '"') && i > 0 && s[i - 1] == 'b') {
      // 记录实际使用的引号，以便匹配结束字符。
      bQuoteChar = s[i];  // enter b'...' or b"..."
    // 遇到匹配字符时退出引号状态。
    } else if (s[i] == bQuoteChar) {
      // 清空引号标记，后面的 @ 可再次参与拆分。
      bQuoteChar = 0;  // exit
    }
    // 只有两种包裹状态都已结束，才接受当前位置。
    if (!inBracket && !bQuoteChar && s[i] == '@') {
      // 覆盖此前候选位置，最终保留最右侧分隔点。
      atPos = i;
    }
  }

  // 没有外部分隔符就把整个输入视作根键。
  if (atPos == std::string::npos) {
    // Simplified form: just key, depth=0, root=key
    // 简写也可以是十六进制包裹的二进制键。
    auto keyResult = parseDisplayKey(s);
    // 非法编码直接返回，避免用无效结果构造根节点。
    RETURN_ON_ERROR(keyResult);
    // 同一份解码内容同时作为当前键和根，深度置零。
    return KvBlobKey(*keyResult, *keyResult, 0);
  }

  // 保留分隔符之前的完整对象键表示。
  auto keyPart = s.substr(0, atPos);
  // 后半段仍需区分根键内容和深度。
  auto rest = s.substr(atPos + 1);  // root:depth

  // Find last ':' in rest for depth
  // 从右侧拆分，让根键内部的冒号得以保留。
  auto colonPos = rest.rfind(':');
  // 展开形式必须带深度分隔符。
  if (colonPos == std::string::npos) {
    // 缺少深度时不猜测节点所在层次。
    return MAKE_ERROR_F(StorageClientCode::kInvalidArg, "missing ':depth' in blob key: '{}'", s);
  }

  // 以最后一个冒号之前的文本作为根键表示。
  auto rootPart = rest.substr(0, colonPos);
  // 末尾字段交给数值转换，空字段也会进入该步骤。
  auto depthStr = rest.substr(colonPos + 1);

  // 对象键和根键可分别使用普通文本或二进制表示。
  auto keyResult = parseDisplayKey(keyPart);
  // 对象键解码失败时停止解析。
  RETURN_ON_ERROR(keyResult);
  // 独立还原用于定位树的根键字节。
  auto rootResult = parseDisplayKey(rootPart);
  // 根键损坏时不返回部分构造的对象。
  RETURN_ON_ERROR(rootResult);

  // 最终深度字段只有三十二位。
  uint32_t depth = 0;
  try {
    // 这里接受可转换的十进制前缀，未检查是否耗尽输入或缩窄后溢出。
    depth = std::stoul(depthStr);
  // 仅转换抛出的异常会进入参数错误分支。
  } catch (...) {
    // 保留深度字段及完整输入供命令行定位。
    return MAKE_ERROR_F(StorageClientCode::kInvalidArg, "invalid depth '{}' in blob key: '{}'", depthStr, s);
  }

  // 返回解析出的树位置，未在此调用一致性校验。
  return KvBlobKey(*keyResult, *rootResult, depth);
}

}  // namespace hf3fs::kvcache

FMT_BEGIN_NAMESPACE

// 为二进制物理键提供统一的日志显示规则。
template <>
struct formatter<hf3fs::kvcache::BinaryKey> : formatter<std::string_view> {
  // 格式化时只读取原始键，不改变后续寻址字节。
  template <typename FormatContext>
  auto format(const hf3fs::kvcache::BinaryKey &k, FormatContext &ctx) const {
    // 将可读表示直接写入调用方的格式化输出。
    return fmt::format_to(ctx.out(), "{}", hf3fs::kvcache::displayKey(k.str));
  }
};

// 为树节点选择根简写或含树位置的展开形式。
template <>
struct formatter<hf3fs::kvcache::KvBlobKey> : formatter<std::string_view> {
  // 输出只携带键和位置，条件版本不在显示串中。
  template <typename FormatContext>
  auto format(const hf3fs::kvcache::KvBlobKey &bk, FormatContext &ctx) const {
    // 先处理对象键的不可打印字节，两种形式都要使用。
    auto keyStr = hf3fs::kvcache::displayKey(bk.key);
    // 只有深度和键值都符合根约束时才省略树位置。
    if (bk.depth == 0 && bk.key == bk.root) {
      // 根节点可由单个键恢复，无需重复根名。
      return fmt::format_to(ctx.out(), "{}", keyStr);
    }
    // 展开形式单独编码根键并在最后附上十进制深度。
    return fmt::format_to(ctx.out(), "{}@{}:{}", keyStr, hf3fs::kvcache::displayKey(bk.root), bk.depth);
  }
};

FMT_END_NAMESPACE
