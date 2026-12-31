#pragma once

#include <fmt/core.h>
#include <functional>

#include "MgmtdTypes.h"
#include "common/utils/StrongType.h"

namespace hf3fs::flat {

// 文件布局按条带槽位生成链引用，实际链号由使用该布局的路由快照解析。
class ChainRef {
 public:
  // 默认三项均为零，直接解析会得到零号链，能否找到链记录还需另查。
  ChainRef() {}
  // 原样记录布局给出的表号、版本和位置，构造时无需持有路由快照。
  ChainRef(ChainTableId tableId, ChainTableVersion tableVer, uint64_t index)
      : chainTableId(tableId),
        chainTableVersion(tableVer),
        chainIndex(index) {}

  // 按路由解析所需的顺序一次取出三项，保留零值的特殊含义。
  std::tuple<ChainTableId, ChainTableVersion, uint64_t> decode() const {
    // 返回值副本，解析时将位置换算为数组下标不会改动原引用。
    return std::make_tuple(chainTableId, chainTableVersion, chainIndex);
  }

  // 取出布局指定的表号，单看表号为零还不能决定是否跳过查表。
  ChainTableId tableId() const { return chainTableId; }

  // 返回请求的表版本，查表时零值由当前快照解释为最新版。
  ChainTableVersion tableVersion() const { return chainTableVersion; }

  // 返回未经减一或取模的原值，在直接引用中它就是链号。
  uint64_t index() const { return chainIndex; }

  // 按表号、表版本、位置依次比较，解析到同一条链的不同引用仍可能不等。
  auto operator<=>(const ChainRef &) const = default;

 private:
  // 与版本同时为零时绕过链表，其他组合以此选择版本集合。
  ChainTableId chainTableId{0};
  // 非零版本要求精确命中，避免表扩容后旧布局改用新的表长。
  ChainTableVersion chainTableVersion{0};
  // 查表引用的位置从一开始，直接引用则不受这个下限约束。
  uint64_t chainIndex{0};
};
}  // namespace hf3fs::flat

FMT_BEGIN_NAMESPACE

// 为布局解析失败的错误消息保留可复查的原始链引用。
template <>
struct formatter<hf3fs::flat::ChainRef> : formatter<std::string_view> {
  // 将引用写入调用者提供的格式化上下文，路由缺失时也能输出。
  template <typename FormatContext>
  auto format(const hf3fs::flat::ChainRef &ref, FormatContext &ctx) const {
    // 拆出原表号、版本和位置，便于区分表版本缺失与位置无效。
    auto [id, v, i] = ref.decode();
    // 把强类型编号还原为数值写到输出迭代器，并返回续写位置。
    return fmt::format_to(ctx.out(), "ChainRef({}@{}-{})", id.toUnderType(), v.toUnderType(), i);
  }
};

FMT_END_NAMESPACE
