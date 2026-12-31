#pragma once

#include "Serde.h"
#include "common/kv/ITransaction.h"

namespace hf3fs::serde {
// 让协议结构通过派生类型取得聚合构造和事务读写接口。
template <typename T>
struct SerdeHelper {
  // 以完整派生类型作为构造和解码的结果类型。
  using Self = T;

  // 接受按聚合成员顺序提供的初值，保留参数的值类别。
  template <typename... Args>
  static Self create(Args &&...args) {
    // 先初始化空基类，再将实参依次交给派生结构的字段。
    return Self{/* base */ {}, std::forward<Args>(args)...};
  }

  // 把当前记录写入调用方的读写事务，提交和重试仍由事务外层负责。
  CoTryTask<void> store(kv::IReadWriteTransaction &txn, std::string_view key) const {
    // 转回派生对象再编码，局部字节串随协程保留到 set 返回。
    auto value = serialize(*static_cast<const T *>(this));
    // 等待指定键的写入操作并透传状态，成功仅说明这一步被事务接受。
    co_return co_await txn.set(key, value);
  }

  // 按普通读取语义取回可选记录，供管理服务等区分缺键和读取失败。
  static CoTryTask<std::optional<T>> load(kv::IReadOnlyTransaction &txn, std::string_view key) {
    // 等待事务返回原始值，再统一处理错误、缺失和解码。
    co_return unpackFrom(co_await txn.get(key));
  }

  // MgmtdStore::loadChainInfo 在 snapshot 为真时走快照读，为假时用 load 让并发改链参与冲突检测。
  static CoTryTask<std::optional<T>> snapshotLoad(kv::IReadOnlyTransaction &txn, std::string_view key) {
    // 读取语义交给事务的 snapshotGet，字节格式与普通读取相同。
    co_return unpackFrom(co_await txn.snapshotGet(key));
  }

  // 将已有的二进制视图还原为一条记录，调用方负责维持输入有效。
  static Result<T> unpackFrom(std::string_view str) {
    // 先按类型约定建立解码起点，再由输入字段填充。
    auto o = defaultValue();
    // 解码失败立即传出错误，避免暴露只填了一部分的对象。
    RETURN_ON_ERROR(deserialize(o, str));
    // 返回已成功解码的派生对象。
    return o;
  }

  // 已持有字符串时借用其字节，复用视图入口。
  static Result<T> unpackFrom(const String &str) { return unpackFrom(std::string_view(str)); }

  // 将 KV 返回的可选字符串转换成相同缺失语义的可选对象。
  static Result<std::optional<T>> unpackFrom(const Result<std::optional<String>> &getResult) {
    // 先传播事务读取错误，失败结果不能当成缺键。
    RETURN_ON_ERROR(getResult);

    // 只有读取成功后才检查这一键是否存在。
    if (!getResult->has_value()) {
      // 缺键是成功的空结果，无需构造默认记录。
      return std::nullopt;
    } else {
      // 有值时也从类型指定的加载初值开始。
      auto o = defaultValue();
      // 损坏的记录返回解码错误，不能按键不存在处理。
      RETURN_ON_ERROR(deserialize(o, getResult->value()));
      // 将完整记录装入成功结果的可选值。
      return o;
    }
  }

  // 统一选择裸字节和事务读取两条路径的初始化方式。
  static T defaultValue() {
    // 在编译期检查派生类型是否另行定义加载初值。
    if constexpr (requires { T::defaultValueForLoad(); }) {
      // 使用类型提供的工厂为后续反序列化准备对象。
      return T::defaultValueForLoad();
    } else {
      // 没有专用工厂时按聚合自身的默认值初始化。
      return T{};
    }
  }
};
}  // namespace hf3fs::serde

// 声明记录时以自身为模板参数继承辅助接口，供链、节点等记录复用。
#define DEFINE_SERDE_HELPER_STRUCT(name) struct name : public ::hf3fs::serde::SerdeHelper<name>
