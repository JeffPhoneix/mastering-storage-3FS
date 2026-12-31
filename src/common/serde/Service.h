#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <type_traits>

#include "common/serde/MessagePacket.h"
#include "common/serde/Serde.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Reflection.h"

namespace hf3fs::net {
// 发送接口仅传递可空的单次调用选项指针，具体合并由客户端上下文完成。
struct UserRequestOptions;
}

namespace hf3fs::serde {

// Method access attribute for the per-peer-IP whitelist access control: under the
// read-only whitelist, Read methods are allowed, Write methods are rejected, and
// Admin methods are only callable from the admin whitelist (servers + admin hosts),
// regardless of read/write level. Dynamic methods need the request content to
// decide: after deserialization the service's dynamicAccess checker returns the
// access level (Read / Write / Admin) this particular request requires (e.g. meta
// open is a read or a write depending on the open flags, and meta remove as root
// with recursive=true is admin-only by default).
// Processor 先按方法类别筛选对端，动态类别留到请求解码之后判定。
enum class MethodAccess : uint8_t { Read, Write, Dynamic, Admin };

namespace detail {

// 为未声明只读表的协议提供统一查询接口。
template <class T, class = void>
struct ReadonlyMethodIds {
  // 保留声明状态，区分缺失与显式声明空表。
  static constexpr bool declared = false;
  // 默认没有任何方法获得只读豁免。
  static constexpr std::array<uint16_t, 0> value{};
};
// 检测到协议的只读编号表时选用此特化。
template <class T>
struct ReadonlyMethodIds<T, std::void_t<decltype(T::kReadonlyMethodIds)>> {
  // 即便表为空也表明服务选择参与权限检查。
  static constexpr bool declared = true;
  // 注册器将这组编号绑定到分类函数，Processor 鉴权时才按方法号查询。
  static constexpr auto value = T::kReadonlyMethodIds;
};

// 未提供动态表时，没有方法需要根据请求内容分类。
template <class T, class = void>
struct DynamicMethodIds {
  // 缺省动态表不计入服务主动声明的权限策略。
  static constexpr bool declared = false;
  // 空集合让通用注册逻辑可以直接查找方法号。
  static constexpr std::array<uint16_t, 0> value{};
};
// 从协议声明中提取需要延迟判定的编号。
template <class T>
struct DynamicMethodIds<T, std::void_t<decltype(T::kDynamicMethodIds)>> {
  // 动态表本身即可满足显式参与权限控制的要求。
  static constexpr bool declared = true;
  // 非空时还要求协议提供请求级检查函数。
  static constexpr auto value = T::kDynamicMethodIds;
};

// 协议未列出管理方法时使用空的管理集合。
template <class T, class = void>
struct AdminMethodIds {
  // 记录管理表缺失，供包装器合并三类声明状态。
  static constexpr bool declared = false;
  // 默认没有方法通过此表被限定为管理员专用。
  static constexpr std::array<uint16_t, 0> value{};
};
// 协议声明管理表后，以它为准提取编号。
template <class T>
struct AdminMethodIds<T, std::void_t<decltype(T::kAdminMethodIds)>> {
  // 显式空管理表同样算作已声明策略。
  static constexpr bool declared = true;
  // 注册时优先用此表识别管理员专用方法。
  static constexpr auto value = T::kAdminMethodIds;
};

// Explicit opt-out from the peer-IP whitelist: a service declares
// `static constexpr bool kAccessControl = false` to bypass access control entirely —
// its methods are callable even by non-whitelisted (kDenied) peers. Meant for
// connection-plumbing services that must always succeed (e.g. IBConnect: a GID-only
// whitelisted peer must be able to establish the RDMA connection, whose data-plane
// RPCs are then checked against its GID IP) and for services served by processes out
// of the whitelist's scope. This must be a conscious, documented decision — a service
// that declares neither method tables nor this marker fails to compile (see
// ServiceWrapper).
// 将协议是否明确退出对端白名单检查转成编译期常量。
template <class T, class = void>
struct AccessControlDisabled {
  // 未声明开关时仍须提供至少一种方法表。
  static constexpr bool value = false;  // not declared = not opted out
};
// 只有存在服务级开关时才能读取其值。
template <class T>
struct AccessControlDisabled<T, std::void_t<decltype(T::kAccessControl)>> {
  // 这里取反后表示禁用检查，注册到运行时表时再转回启用语义。
  static constexpr bool value = !T::kAccessControl;
};

// Request-level checker for dynamic methods:
// MethodAccess dynamicAccess(uint16_t methodId, const void *req) — returns the
// access level (Read / Write / Admin) the deserialized request requires. Only
// present when the base service defines a `dynamicAccess` static function.
// Services::addService prefers an implementation-level checker when provided,
// allowing it to consult live configuration instead of this default.
// 探测协议层能否为动态方法提供缺省判定函数。
template <class T, class = void>
struct DynamicChecker {
  // 保留空指针类型，便于包装器在编译期发现缺少检查器。
  static constexpr std::nullptr_t value = nullptr;
};
// 协议提供静态 dynamicAccess 时选取其地址。
template <class T>
struct DynamicChecker<T, std::void_t<decltype(T::dynamicAccess)>> {
  // 实现类未覆盖检查逻辑时，注册器将调用这个协议函数。
  static constexpr auto value = &T::dynamicAccess;
};

// True when no id appears in both lists. A readonly entry would shadow the dynamic
// request-level check (access() returns Read before Dynamic is ever considered).
// 在编译期验证两个权限集合不会给同一方法分配不同类别。
template <class A, class B>
constexpr bool disjointMethodIds(const A &a, const B &b) {
  // 逐个取出第一张表里的方法号。
  for (auto x : a) {
    // 对每个候选扫描第二张表，任意重合都违背互斥约束。
    for (auto y : b) {
      // 比较方法号本身，表内顺序无需一致。
      if (x == y) {
        // 首次发现冲突就让包装器对应的静态断言失败。
        return false;
      }
    }
  }
  // 两表中任意一张为空也满足互斥条件。
  return true;
}

}  // namespace detail

// 为收发两端提供同一份服务名称和线上编号。
template <NameWrapper NAME, uint32_t ID>
struct ServiceBase {
  // 保留可作模板实参的名字，供生成的发送入口实例化 call。
  static constexpr auto kServiceNameWrapper = NAME;
  // 字符串视图用于构造 HTTP 路径等可读标识。
  static constexpr std::string_view kServiceName = NAME;
  // 模板接收 32 位编号，但报文和注册表只使用低 16 位，高位不同的服务可能落入同一槽。
  static constexpr uint16_t kServiceID = ID;
};

// 把一个方法的协议类型、编号和可选实现指针组成反射描述。
template <NameWrapper NAME, class T, class REQ, class RSP, uint16_t ID, auto METHOD>
struct MethodInfo {
  // 编译期名称对象可直接作为其他模板的名称参数。
  static constexpr auto nameWrapper = NAME;
  // 路由注册使用此视图拼出路径的方法部分。
  static constexpr std::string_view name = NAME;
  // 实现类型决定分发时如何还原擦除类型的服务指针。
  using Object = T;
  // 接收端用此类型构造请求并选择对应的 UID 提取规则。
  using ReqType = REQ;
  // 发送端按此类型解码 Result，HTTP 也据此构造错误体。
  using RspType = RSP;
  // 方法号决定服务内部的查表位置，与反射声明次序无关。
  static constexpr auto id = ID;
  // 仅描述协议时为空，绑定实现后指向对应的成员协程。
  static constexpr auto method = METHOD;
};

// 非方法元组的缺省最大编号为零。
template <class T>
constexpr inline uint16_t MaxMethodId = 0;
// 对反射元组取最大编号，稀疏编号也要为中间空槽留位置。
template <class... T>
constexpr inline uint16_t MaxMethodId<std::tuple<T...>> = std::max({T::id...});

// 服务实现以自身和协议模板为参数，复用协议元数据并延迟绑定成员。
template <class T, template <class> class Service>
struct ServiceWrapper {
  // 取无实现版本的服务名供路由注册使用。
  static constexpr std::string_view kServiceName = Service<void>::kServiceName;
  // 以协议编号登记实现，保证与客户端构造的包头一致。
  static constexpr uint16_t kServiceID = Service<void>::kServiceID;

  // Readonly / dynamic / admin method id sets inherited from the base service
  // (compile-time). Methods in no set default to Write (rejected under the read-only
  // whitelist). Taken from Service<void> because Service<T> can't be instantiated
  // here: T (the CRTP-derived impl) is still incomplete.
  // 只读集合供注册器为普通读请求选择静态分类。
  static constexpr auto kReadonlyMethodIds = detail::ReadonlyMethodIds<Service<void>>::value;
  // 动态集合标识必须解码后才能最终决定权限的方法。
  static constexpr auto kDynamicMethodIds = detail::DynamicMethodIds<Service<void>>::value;
  // 管理集合在请求解码前就能排除非管理员。
  static constexpr auto kAdminMethodIds = detail::AdminMethodIds<Service<void>>::value;
  // Every servable service must make an explicit access-control decision: either
  // declare at least one method id set above (participate; unlisted methods default to
  // Write), or declare `static constexpr bool kAccessControl = false` (bypass the
  // whitelist entirely, see detail::AccessControlDisabled). A silent default is a
  // footgun for a security feature, so neither declaring anything nor declaring both
  // is accepted.
  // 任一表出现即选择参与白名单，判断依据是声明本身而非元素个数。
  static constexpr bool kAccessTablesDeclared = detail::ReadonlyMethodIds<Service<void>>::declared ||
                                                detail::DynamicMethodIds<Service<void>>::declared ||
                                                detail::AdminMethodIds<Service<void>>::declared;
  // 记录协议是否显式退出，供注册器设置整个服务的开关。
  static constexpr bool kAccessControlDisabled = detail::AccessControlDisabled<Service<void>>::value;
  // 缺少方法表和退出声明时阻止实例化，避免隐式选择权限策略。
  static_assert(kAccessTablesDeclared || kAccessControlDisabled,
                "the service must either declare access-control method tables (kReadonlyMethodIds / "
                "kDynamicMethodIds / kAdminMethodIds) or explicitly opt out with "
                "`static constexpr bool kAccessControl = false`");
  // 退出白名单与声明方法级分类不可同时生效。
  static_assert(!(kAccessTablesDeclared && kAccessControlDisabled),
                "`kAccessControl = false` contradicts the declared access-control method tables");
  // 排除只读命中后绕过动态判断的二义性。
  static_assert(detail::disjointMethodIds(kReadonlyMethodIds, kDynamicMethodIds),
                "a method id must not appear in both the readonly and the dynamic list");
  // An admin entry shadowed by a readonly / dynamic one would let non-admin peers call
  // it (access() would return Read / Dynamic before Admin is ever considered).
  // 禁止同一方法既允许只读访问又要求管理员。
  static_assert(detail::disjointMethodIds(kAdminMethodIds, kReadonlyMethodIds),
                "a method id must not appear in both the admin and the readonly list");
  // 管理权限也不能再交给请求内容决定。
  static_assert(detail::disjointMethodIds(kAdminMethodIds, kDynamicMethodIds),
                "a method id must not appear in both the admin and the dynamic list");
  // Request-level checker for dynamic methods; nullptr when the base service does
  // not define dynamicAccess.
  // 保存协议的静态检查器，供注册时选择实现覆盖或默认行为。
  static constexpr auto kDynamicAccess = detail::DynamicChecker<Service<void>>::value;
  // A dynamic method without a request-level checker would silently pass the entry
  // check and skip the request-level one — fully allowed for read-only peers.
  // 动态表非空时强制协议提供检查器，即便实现类另有覆盖。
  static_assert(kDynamicMethodIds.empty() || !std::is_null_pointer_v<decltype(kDynamicAccess)>,
                "kDynamicMethodIds declared but dynamicAccess is not defined (would fail open)");

 protected:
  // 允许反射辅助类读取受保护的方法列表入口。
  friend struct ::hf3fs::refl::Helper;
  // 到提取字段时才实例化带实现类型的协议，此时才能绑定成员地址。
  template <class U = T>
  static auto CollectField(::hf3fs::refl::Rank<> rank) -> refl::Helper::FieldInfoList<Service<U>>;
};

// 为服务 T 和上下文 C 预建编号表，DEFAULT 负责无效编号的回退。
template <class T, class C, auto DEFAULT = nullptr>
class MethodExtractor {
 public:
  // 按线上方法号返回长期有效的表项引用。
  static const auto &get(uint16_t id) {
    // 每种服务与上下文组合共享一份编译期生成的表。
    static constexpr MethodExtractor ins;
    // 超过最大编号时使用单独的默认表项。
    static constexpr Method invalid{DEFAULT};
    // 边界编号仍是合法下标，只有更大的编号走回退。
    return id <= ins.kMaxThreadId ? ins.table[id] : invalid;
  }

 protected:
  // 编译期为每个可能落入范围的编号生成入口。
  consteval MethodExtractor() {
    // 逐个填充到最大方法号，若上界为 65535，十六位循环变量递增后会回绕，无法结束常量求值。
    for (uint16_t i = 0; i <= kMaxThreadId; ++i) {
      // 把当前编号匹配到的调用入口存入同号位置。
      table[i] = calc(i);
    }
  }

  // 以元组位置 I 递归查找编号 id，两者不必相等。
  template <size_t I = 0>
  consteval auto calc(uint16_t id) {
    // 走完反射列表仍未匹配说明编号落在空槽。
    if constexpr (I == std::tuple_size_v<FieldInfoList>) {
      // 空槽与越界编号使用相同的无效方法处理逻辑。
      return Method{DEFAULT};
    } else {
      // 取出本轮方法的类型描述，供匹配成功后绑定。
      using FieldInfo = std::tuple_element_t<I, FieldInfoList>;
      // 命中即生成该方法的入口，否则继续查下一项。
      return FieldInfo::id == id ? bind<FieldInfo>() : calc<I + 1>(id);
    }
  }

 private:
  // 适配既可提供完整方法描述又可只提供调用函数的上下文。
  template <class F>
  static constexpr auto bind() {
    // 编译期检测上下文是否支持扩展绑定。
    if constexpr (requires { C::template bindMethod<F>(); }) {
      // CallContext 在此同时绑定业务分发和可选的排队前解码。
      return C::template bindMethod<F>();
    } else {
      // 简单上下文只保留按方法实例化的成员函数指针。
      return &C::template call<F>;
    }
  }

  // 反射元组包含服务实现对应的全部方法描述。
  using FieldInfoList = refl::Helper::FieldInfoList<T>;
  // 以首项推导统一表项类型，因此此处要求方法列表非空。
  using Method = decltype(bind<std::tuple_element_t<0, FieldInfoList>>());
  // 名称中的 Thread 在这里实际指表覆盖的最大方法编号。
  static constexpr auto kMaxThreadId = MaxMethodId<FieldInfoList>;
  // 加一以容纳编号零和最大编号两个端点。
  std::array<Method, kMaxThreadId + 1> table;
};

// 常规声明使用相同的 C++ 结构名和对外服务名。
#define SERDE_SERVICE(NAME, ID) SERDE_SERVICE_2(NAME, NAME, ID)

// 允许结构名与协议名分离，默认的 void 参数只收集协议描述。
#define SERDE_SERVICE_2(STRUCT_NAME, SERVICE_NAME, ID) \
  template <class T = void>                            \
  struct STRUCT_NAME : public ::hf3fs::serde::ServiceBase<#SERVICE_NAME, ID>

// 一处声明同时生成客户端发送接口和服务端反射条目。
#define SERDE_SERVICE_METHOD(NAME, ID, REQ, RSP)  \
  SERDE_SERVICE_METHOD_SENDER(NAME, ID, REQ, RSP) \
  SERDE_SERVICE_METHOD_REFL(NAME, ID, REQ, RSP)

// 固化方法号、请求与响应类型，异步入口等待 call，同步入口直接返回 callSync 的结果。
// 两个入口都把可空选项和时间戳输出指针转交上下文，同步名称额外带 Sync 后缀。
#define SERDE_SERVICE_METHOD_SENDER(NAME, ID, REQ, RSP)                                                    \
 public:                                                                                                   \
  static constexpr auto NAME##MethodId = ID;                                                               \
                                                                                                           \
  template <class Context>                                                                                 \
  static CoTryTask<RSP> NAME(Context &ctx,                                                                 \
                             const REQ &req,                                                               \
                             const ::hf3fs::net::UserRequestOptions *options = nullptr,                    \
                             ::hf3fs::serde::Timestamp *timestamp = nullptr) {                             \
    co_return co_await ctx.template call<kServiceNameWrapper, #NAME, REQ, RSP, kServiceID, ID>(req,        \
                                                                                               options,    \
                                                                                               timestamp); \
  }                                                                                                        \
                                                                                                           \
  template <class Context>                                                                                 \
  static Result<RSP> NAME##Sync(Context &ctx,                                                              \
                                const REQ &req,                                                            \
                                const ::hf3fs::net::UserRequestOptions *options = nullptr,                 \
                                ::hf3fs::serde::Timestamp *timestamp = nullptr) {                          \
    return ctx.template callSync<kServiceNameWrapper, #NAME "Sync", REQ, RSP, kServiceID, ID>(req,         \
                                                                                              options,     \
                                                                                              timestamp);  \
  }

// 协议视图保留空指针，指定实现类型后才取同名成员地址，供查表分发。
// 用当前反射列表长度选择下一层 Rank，将新方法追加到已有描述之后。
#define SERDE_SERVICE_METHOD_REFL(NAME, ID, REQ, RSP)                                                 \
 private:                                                                                             \
  struct MethodId##ID : std::type_identity<REFL_NOW> {};                                              \
  static auto CollectField(::hf3fs::refl::Rank<std::tuple_size_v<typename MethodId##ID::type> + 1>) { \
    if constexpr (std::is_void_v<T>) {                                                                \
      return ::hf3fs::refl::Append_t<typename MethodId##ID::type,                                     \
                                     ::hf3fs::serde::MethodInfo<#NAME, T, REQ, RSP, ID, nullptr>>{};  \
    } else {                                                                                          \
      return ::hf3fs::refl::Append_t<typename MethodId##ID::type,                                     \
                                     ::hf3fs::serde::MethodInfo<#NAME, T, REQ, RSP, ID, &T::NAME>>{}; \
    }                                                                                                 \
  }                                                                                                   \
  friend struct ::hf3fs::refl::Helper

// 按编译期方法名和请求类型筛选可调用的反射条目，由它补齐响应类型和方法号。
// 生成的 send 将请求、覆盖选项和时间戳指针交给上下文，返回对应调用任务。
#define SERDE_SERVICE_CLIENT(CLIENT_NAME, BASE_NAME)                                                    \
  template <class T = void>                                                                             \
  struct CLIENT_NAME {                                                                                  \
    static constexpr auto kServiceName = BASE_NAME<T>::kServiceName;                                    \
    static constexpr auto kServiceID = BASE_NAME<T>::kServiceID;                                        \
                                                                                                        \
    template <NameWrapper name, typename Context, typename Req>                                         \
    static auto send(Context &ctx,                                                                      \
                     const Req &req,                                                                    \
                     const ::hf3fs::net::UserRequestOptions *options = nullptr,                         \
                     ::hf3fs::serde::Timestamp *timestamp = nullptr) {                                  \
      auto handler = [&](auto type)                                                                     \
        requires(decltype(type)::name == name && std::is_same_v<Req, typename decltype(type)::ReqType>) \
      {                                                                                                 \
        using M = std::decay_t<decltype(type)>;                                                         \
        return ctx.template call<BASE_NAME<T>::kServiceNameWrapper,                                     \
                                 name,                                                                  \
                                 typename M::ReqType,                                                   \
                                 typename M::RspType,                                                   \
                                 BASE_NAME<T>::kServiceID,                                              \
                                 M::id>(req, options, timestamp);                                       \
      };                                                                                                \
      return ::hf3fs::refl::Helper::visit<BASE_NAME<T>>(std::move(handler));                            \
    }                                                                                                   \
  }

}  // namespace hf3fs::serde
