#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

#include "common/serde/Serde.h"

namespace hf3fs::flat {
// 这里只需声明用户类型，具体 UID 读取推迟到请求模板实例化时。
struct UserInfo;
}

namespace hf3fs::serde {

// By default, use the reflected field named userInfo with type flat::UserInfo.
// A specialization can set kSupported to false or supply get() for another
// layout. Returning nullptr from get() uses unkeyed admission for that request.
// A specialization can override the scheduling UID with
// uint32_t getUid(const Request &, const flat::UserInfo &).
// 为客户端携带超时和服务端选择预解码入口提供同一份类型判定。
template <class Request>
struct RequestUserInfo {
 private:
  // 访问器借用请求内部的用户字段，返回指针不能超过请求寿命。
  using Accessor = const flat::UserInfo *(*)(const Request &);

  // 在编译期查找字段，运行时提取调度键无需遍历反射表。
  static consteval Accessor findAccessor() {
    // 未发现匹配字段时保留空指针，普通请求可跳过预解码。
    Accessor accessor = nullptr;
    // 只对支持 Serde 反射的请求实例化字段遍历。
    if constexpr (SerdeType<Request>) {
      // 逐项查看字段描述，匹配时把对应成员指针固化到访问函数中。
      refl::Helper::iterate<Request>([&]<class Field>(Field) {
        // 同时核对字段名与去引用后的类型，排除同名的其他身份结构。
        if constexpr (Field::name == "userInfo" &&
                      std::is_same_v<std::remove_reference_t<decltype(std::declval<Request &>().*Field::getter)>,
                                     flat::UserInfo>) {
          // 从传入的具体请求取成员地址，避免复制用户信息。
          accessor = [](const Request &req) { return std::addressof(req.*Field::getter); };
        }
      });
    }
    // 将查找结果交给当前请求类型的静态常量保存。
    return accessor;
  }

  // 同类请求共享访问器，其中不保存任何一次调用的用户数据。
  static constexpr Accessor accessor_ = findAccessor();

 public:
  // 支持提取时，bindMethod 才为该方法登记 prepareRequest。
  static constexpr bool kSupported = accessor_ != nullptr;

  // 对外统一提供可空的只读借用，允许特化按请求内容决定是否分组。
  static const flat::UserInfo *get(const Request &req) {
    // 编译期排除没有访问器的调用路径。
    if constexpr (kSupported) {
      // 取出本次请求所携带的用户信息，尚未应用调度 UID 覆盖。
      return accessor_(req);
    }
    // 无对应字段时让调用方沿无键路径处理。
    return nullptr;
  }
};

// 为 Processor 的准入队列计算可选键，不改变业务请求里的用户身份。
template <class Request>
std::optional<uint32_t> requestUserUid(const Request &req) {
  // 先查类型策略，例如 BatchCopyReq 即使带有 userInfo 也显式退出按用户调度。
  using UserInfo = RequestUserInfo<Request>;
  // 显式禁用调度的请求无需提供可调用的 UID 提取逻辑。
  if constexpr (UserInfo::kSupported) {
    // 即使类型支持调度，单次请求也可能没有可用的用户信息。
    if (const auto *user = UserInfo::get(req)) {
      // 优先使用同时接收请求和用户字段的自定义规则。
      if constexpr (requires { UserInfo::getUid(req, *user); }) {
        // 要求覆盖值与队列的无符号键类型完全一致。
        static_assert(std::is_same_v<decltype(UserInfo::getUid(req, *user)), uint32_t>);
        // UpdateReq 将普通复制和重同步都排到 UID 3，业务方法仍能读到原请求用户。
        return UserInfo::getUid(req, *user);
      } else {
        // 默认将强类型 UID 还原为队列接受的整数，零仍是有效键。
        return user->uid.toUnderType();
      }
    }
  }
  // 空值使已预解码的任务进入普通队列，区别于按 UID 零排队。
  return std::nullopt;
}

}  // namespace hf3fs::serde
