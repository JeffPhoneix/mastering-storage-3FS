#pragma once

#include <array>
#include <cstdint>
#include <string>
#include <string_view>

#include "common/serde/Serde.h"
#include "common/utils/Result.h"

namespace hf3fs::blob_kv {

// Ext4-style feature bitmasks persisted on TableRecord:
//   - compat: unknown bits are ignored.
//   - roCompat: unknown bits allow open/read, but reject put/delete with kReadOnlyMode.
//   - incompat: unknown bits reject open, read, write, and maintenance.
// Records predating this field decode with all bitmasks 0. Binaries predating this field
// drop it when rewriting a TableRecord; every Catalog writer (SDK, maintenance service, and
// CLI) must be upgraded before a table relies on any feature bit.
// 旧表记录缺少特性字段时按全零读取，尚不认识该字段的旧程序重写目录记录时会丢掉整组特性。
struct TableFeatures {
  // 未知的兼容位可以保留并继续读写。
  SERDE_STRUCT_FIELD(compat, uint64_t{0});
  // 不认识这里的位时仍可读表，但客户端表句柄要拒绝写入和删除。
  SERDE_STRUCT_FIELD(roCompat, uint64_t{0});
  // 未知的不兼容位意味着无法可靠解释表内容，打开时就要拒绝。
  SERDE_STRUCT_FIELD(incompat, uint64_t{0});

 public:
  // 类别值同时用作编译期去重数组的下标。
  enum class Category : uint8_t {
    // 能忽略未知语义的特性放在兼容组。
    kCompat = 0,
    // 仅写入方必须理解的特性放在只读兼容组。
    kRoCompat = 1,
    // 读取方也必须理解的特性放在不兼容组。
    kIncompat = 2,
  };

  // 一项已知特性由类别和组内位共同标识，名称用于诊断。
  struct Feature {
    // 选择对应的持久化掩码，不同类别允许重复使用同一位号。
    Category category;
    // 注册项只占一位，便于独立启用和剔除。
    uint64_t bit;
    // 借用静态名称，输出时直接拼入所在类别的列表。
    std::string_view name;
  };

  // 三组全空时输出这个标记，避免日志字段留白。
  static constexpr std::string_view kNoneName = "none";
  // 未识别的剩余位以此前缀和十六进制掩码显示。
  static constexpr std::string_view kUnknownPrefix = "unknown:";
  // 固定各组的展示顺序，跳过空组时其余组相对次序不变。
  static constexpr std::array<Category, 3> kCategories = {
      Category::kCompat,
      Category::kRoCompat,
      Category::kIncompat,
  };

  // 将分类映射为错误消息与目录展示共用的短名称。
  static constexpr std::string_view categoryName(Category category) noexcept {
    switch (category) {
      // 兼容组沿用持久化字段名。
      case Category::kCompat:
        return "compat";
      // 只读兼容组在输出时使用下划线分词。
      case Category::kRoCompat:
        return "ro_compat";
      // 标出会阻止旧客户端读取的类别。
      case Category::kIncompat:
        return "incompat";
    }
    // 枚举值不在注册类别中时给出兜底名称。
    return "unknown";
  }

  // Writers close Allocation outcomes and populate RemoveRef refs (required for journaled stats).
  // 此位要求写入方支持关闭分配组和记录被替换的引用，维护端用两类记录计算统计增量。
  static constexpr Feature kJournaledWrites{Category::kRoCompat, uint64_t{1} << 0, "journaled_writes"};
  // MetaChunks may store small value payloads inline after the KeyRecord (`KeyRecord.inlineSize > 0`).
  // 内联预算调回零后旧值仍可能留在索引尾部，此位保留，mergeStats 仍跳过键数和逻辑字节增量。
  static constexpr Feature kInlineValues{Category::kIncompat, uint64_t{1} << 0, "inline_values"};
  // Table permits user keys longer than default `kMaxKeyLen` (128 bytes), up to `TableRecord.maxKeyLen` (<= 1024).
  // 目录要求此位与 129 至 1024 字节的扩展键长同时出现，默认上限 128 字节在目录中用零表示。
  static constexpr Feature kLongKeys{Category::kIncompat, uint64_t{1} << 1, "long_keys"};

  // Single source of truth for every feature supported by this binary.
  // 支持掩码和名称展示都遍历这张注册表，登记特性本身不会启用表配置。
  static constexpr std::array<Feature, 3> kKnown = {
      kJournaledWrites,
      kInlineValues,
      kLongKeys,
  };

  // 逐组比较完整掩码，未知位的差异也会影响相等性。
  bool operator==(const TableFeatures &) const = default;
  // 任一组含未知位也算非空，诊断输出需展示这些位。
  constexpr bool empty() const noexcept { return compat == 0 && roCompat == 0 && incompat == 0; }

  // 按类别取出原始位集，保留尚未识别的位。
  constexpr uint64_t slot(Category category) const noexcept {
    switch (category) {
      // 兼容组不参与读写拒绝判断，但仍需展示。
      case Category::kCompat:
        return compat;
      // 写权限检查单独查看这组能力。
      case Category::kRoCompat:
        return roCompat;
      // 读写共同依赖这一组格式能力。
      case Category::kIncompat:
        return incompat;
    }
    // 未定义类别不匹配任何特性位。
    return 0;
  }

  // 先选组再查位，例如日志化写入和内联值都使用各自组的第零位。
  constexpr bool has(Feature feature) const noexcept { return (slot(feature.category) & feature.bit) != 0; }

  // 仅追加指定特性，重复启用同一位不会改变其他目录能力。
  constexpr TableFeatures &add(Feature feature) noexcept {
    switch (feature.category) {
      // 只合并兼容位，保留原有未知位。
      case Category::kCompat:
        compat |= feature.bit;
        break;
      // 追加写入要求时不改变读取要求。
      case Category::kRoCompat:
        roCompat |= feature.bit;
        break;
      // 将需要读者支持的格式位并入不兼容组。
      case Category::kIncompat:
        incompat |= feature.bit;
        break;
    }
    // 返回原对象，便于连续追加多项能力。
    return *this;
  }

  // 合并两份表特性时各类别独立取并集。
  constexpr TableFeatures &operator|=(const TableFeatures &other) noexcept {
    // 保留两边的兼容扩展。
    compat |= other.compat;
    // 任一侧的写入要求都要保留。
    roCompat |= other.roCompat;
    // 任一侧的读取要求都不能丢失。
    incompat |= other.incompat;
    // 返回已就地更新的特性集合。
    return *this;
  }

  // 汇总当前二进制能够识别的全部位，供兼容检查使用。
  static constexpr TableFeatures supported() noexcept {
    // 从空掩码开始，未登记的位不会自动获得支持。
    TableFeatures features{};
    // 逐项按所属类别累积注册位。
    for (const auto &feature : kKnown) {
      // 复用单项追加逻辑，确保每个位进入对应分组。
      features.add(feature);
    }
    // 返回三组支持范围，供未知位计算和错误提示共用。
    return features;
  }

  // Runtime 创建表记录时只默认启用已支持的只读兼容特性。
  static constexpr TableFeatures defaultForNewTable() noexcept {
    // 当前默认包含日志化写入，内联值和长键由表配置另行启用。
    return TableFeatures{.roCompat = supported().roCompat};
  }

  // 按组求出表要求但本客户端尚不支持的部分。
  constexpr TableFeatures unsupported() const noexcept {
    // 在编译期汇总注册表，作为逐组排除的依据。
    constexpr auto sup = supported();
    return TableFeatures{
        // 留下未知兼容位供诊断，读写检查均可忽略。
        .compat = compat & ~sup.compat,
        // 留下仅阻止写入的未知位。
        .roCompat = roCompat & ~sup.roCompat,
        // 留下阻止打开和读取的未知位。
        .incompat = incompat & ~sup.incompat,
    };
  }

  // Single-line representation for CLI output, startup logs, and error messages.
  // 将所有置位项按类别排成一行，未知项也保留原始位值。
  std::string toString() const;
  // Fails with kNotImplemented when carrying an unsupported incompat feature bit.
  // 打开表或维护扫描前检查读能力，表名只用于失败诊断。
  Result<Void> checkReadable(std::string_view tableName) const;
  // Fails with kNotImplemented on unsupported incompat bits, or kReadOnlyMode on unsupported ro_compat bits.
  // 先检查能否读取，再区分可读但不可写的表。
  Result<Void> checkWritable(std::string_view tableName) const;

  // 编译期核验每个注册项的类别、单比特掩码和可展示名称。
  static consteval bool validKnownFeatures() noexcept {
    // 每个类别分别记录已经占用的位号。
    std::array<uint64_t, 3> seen{};
    // 依次检查注册项，发现冲突立即判定注册表无效。
    for (const auto &feature : kKnown) {
      // 转成数组下标后仍需先检查范围才能访问已用位。
      const auto idx = static_cast<size_t>(feature.category);
      // 非零数清掉最低置位后为零，才恰好代表一个特性。
      const bool singleBit = feature.bit != 0 && (feature.bit & (feature.bit - 1)) == 0;
      // 按短路顺序排除越界下标、多位掩码、组内重复位和空名。
      if (idx >= seen.size() || !singleBit || (seen[idx] & feature.bit) != 0 || feature.name.empty() ||
          // 显式给出字符数以覆盖内嵌零及其后的空白符，禁止名称混入输出分隔符。
          feature.name.find_first_of(std::string_view(" ,:\0\t\r\n", 7)) != std::string_view::npos) {
        // 任一非法项都会使下方静态断言失败。
        return false;
      }
      // 校验通过再登记占位，供后续同组特性查重。
      seen[idx] |= feature.bit;
    }
    // 所有注册项均满足约束方可通过编译期检查。
    return true;
  }
};
// 在定义处阻止有歧义的位分配进入客户端。
static_assert(TableFeatures::validKnownFeatures());

}  // namespace hf3fs::blob_kv

FMT_BEGIN_NAMESPACE

// 让格式化库直接接受表特性对象，复用字符串的格式选项。
template <>
struct formatter<hf3fs::blob_kv::TableFeatures> : formatter<std::string_view> {
  // 兼容调用方提供的格式化输出上下文。
  template <typename FormatContext>
  // 将表特性转换成与直接调用相同的单行文本。
  auto format(const hf3fs::blob_kv::TableFeatures &features, FormatContext &ctx) const {
    // 在临时字符串仍有效时写入目标并返回新的输出位置。
    return formatter<std::string_view>::format(features.toString(), ctx);
  }
};

FMT_END_NAMESPACE
