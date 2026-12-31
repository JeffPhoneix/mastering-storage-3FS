#pragma once

#include <array>
#include <string>
#include <type_traits>
#include <utility>

#include "common/utils/TypeTraits.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client::detail {

// Audited opaque wire values, not request exemptions. Do not add a request or a
// wrapper containing an RDMA descriptor here to silence a failed safety check.
// Changes to these types' custom serialization still require manual RDMA review.
// 这些基础值的编码已经人工审查，修改其自定义编码时仍须复核是否引入远端描述符。
template <typename T>
inline constexpr bool kRemoteBufferFreeWireValue =
    std::is_same_v<T, Void> || std::is_same_v<T, std::string> || std::is_same_v<T, std::string_view> ||
    std::is_same_v<T, flat::Token> || std::is_same_v<T, ChunkId> || std::is_same_v<T, ETag> ||
    std::is_same_v<T, Uuid> || std::is_same_v<T, Size> || std::is_same_v<T, UtcTime>;

// RDMARemoteBuf is the remote-memory descriptor used by current business RPCs.
// If another remote descriptor type is introduced, extend this check explicitly.
// Proves absence of remote RDMA descriptors in serialized field types, independent
// of values (an empty vector/optional is not proof). Unknown types, custom
// serializers and recursive type cycles fail closed. This is only a guard for
// the explicit message-only RPC list, never a way to automatically exempt RPCs.
// 仅为 callSerdeRpcMethod 显式列出的纯消息请求排查 RDMARemoteBuf，通过检查不会自动豁免其他请求。
template <typename Type, typename... Seen>
consteval bool definitelyNoRdmaRemoteBuffer() {
  // 去掉引用和常量限定，避免同一种描述符被不同字段声明掩盖。
  using T = std::remove_cvref_t<Type>;
  // Seen 只记当前路径的祖先，同级字段可以同型，遇到递归环或远端描述符则拒绝放行。
  if constexpr (std::is_same_v<T, net::RDMARemoteBuf> || (std::is_same_v<T, Seen> || ...)) {
    // 拒绝让调用方把这类请求无条件归入纯消息路径。
    return false;
  // 未经单独核实的类型只要自定义了二进制输出，就不能仅靠反射字段判断。
  } else if constexpr (!kRemoteBufferFreeWireValue<T> &&
                       (
                           // 检查是否可以直接把对象序列化到字节流中。
                           requires(const T &value, serde::Out<std::string> &out) {
                             serde::SerdeMethod<T>::serialize(value, out);
                           } ||
                           // 还要识别先转换成另一种线上表示再编码的入口。
                           requires(const T &value) { serde::SerdeMethod<T>::serdeTo(value); })) {
    // Custom binary serialization takes precedence over the reflected fields.
    // 自定义编码可能额外携带描述符，要求调用方重新审查协议。
    return false;
  // 对可反射结构只检查序列化框架登记的成员。
  } else if constexpr (serde::SerdeType<T>) {
    // 为每个登记字段生成下标，逐个取出真实成员类型。
    return []<size_t... I>(std::index_sequence<I...>) {
      // 各分支独立记入当前结构类型，所有成员都通过才允许继续。
      return (definitelyNoRdmaRemoteBuffer<decltype(std::declval<T>().*serde::getter<T, I>()), Seen..., T>() && ...);
    }(std::make_index_sequence<serde::count<T>()>{});
  // 原生数组逐维剥离，维度大小不影响是否可能携带描述符。
  } else if constexpr (std::is_array_v<T>) {
    // 递归检查去掉最外层维度后的元素类型。
    return definitelyNoRdmaRemoteBuffer<std::remove_extent_t<T>, Seen..., T>();
  // 容器即使为空、可选值即使缺席，也要覆盖其可能存放的数据。
  } else if constexpr (is_linear_container_v<T> || is_map_v<T> || is_optional_v<T>) {
    // 映射的元素还会展开为键值对，不能只查映射值。
    return definitelyNoRdmaRemoteBuffer<typename T::value_type, Seen..., T>();
  // 智能指针按所指对象检查，空指针也不能作为类型安全的依据。
  } else if constexpr (is_smart_ptr_v<T>) {
    // 沿元素类型继续追踪，若指回祖先类型会触发环检测。
    return definitelyNoRdmaRemoteBuffer<typename T::element_type, Seen..., T>();
  // 成对存储的两个成员都可能嵌入远端缓冲区。
  } else if constexpr (is_pair_v<T>) {
    // 对映射元素而言，键和值任一侧检查失败都会否决整个请求。
    return definitelyNoRdmaRemoteBuffer<typename T::first_type, Seen..., T>() &&
           definitelyNoRdmaRemoteBuffer<typename T::second_type, Seen..., T>();
  // 变体运行时只选一项，编译期要覆盖所有候选类型。
  } else if constexpr (is_variant_v<T>) {
    // 根据候选数量展开全部下标。
    return []<size_t... I>(std::index_sequence<I...>) {
      // 任一分支无法证明安全，整个变体就不满足纯消息约束。
      return (definitelyNoRdmaRemoteBuffer<std::variant_alternative_t<I, T>, Seen..., T>() && ...);
    }(std::make_index_sequence<std::variant_size_v<T>>{});
  // 强类型包装改变类型身份，仍需审查其底层表示。
  } else if constexpr (is_specialization_of_v<T, StrongTypedef>) {
    // 递归展开底层值，防止包装隐藏远端描述符。
    return definitelyNoRdmaRemoteBuffer<typename T::UnderlyingType, Seen..., T>();
  // 对无法再展开的类型采用明确的放行范围。
  } else {
    // In particular, is_serde_copyable, trivial copyability, string conversions
    // and lack of reflection do NOT establish that an arbitrary class is safe.
    // 仅接受算术值、枚举和已审查的基础值，未知类会使调用点的静态断言失败。
    return std::is_arithmetic_v<T> || std::is_enum_v<T> || kRemoteBufferFreeWireValue<T>;
  }
}

}  // namespace hf3fs::storage::client::detail
