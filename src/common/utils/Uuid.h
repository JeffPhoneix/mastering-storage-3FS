#pragma once

#include <boost/lexical_cast.hpp>
#include <boost/lexical_cast/bad_lexical_cast.hpp>
#include <boost/uuid/nil_generator.hpp>
#include <boost/uuid/random_generator.hpp>
#include <boost/uuid/uuid.hpp>
#include <boost/uuid/uuid_io.hpp>
#include <cstring>
#include <optional>
#include <string>
#include <string_view>

#include "common/utils/Result.h"
#include "common/utils/String.h"

namespace hf3fs {
// 沿用 Boost 的十六字节布局与比较规则，供请求标识、会话和存储键共用。
struct Uuid : boost::uuids::uuid {
  // 二进制序列化可直接复制标识字节，可读模式另走十六进制文本。
  using is_serde_copyable = void;
  // 每个线程持有自己的随机生成器，同一线程上的多次调用复用该实例。
  static thread_local boost::uuids::random_generator uuidGenerator;

  // 全零用作未设置标记，目录创建重放判断会排除这个值。
  static constexpr Uuid zero() { return {{0}}; }
  // 新建逻辑请求时生成随机标识，重放匹配依赖调用方保留原值。
  static Uuid random() { return {uuidGenerator()}; }
  // 构造字节序比较下的最大标识，文件会话扫描用它拼接范围边界。
  static Uuid max() {
    // 在本地准备一个完整标识，随后覆盖全部数据字节。
    Uuid uuid;
    // 每个字节均置为最大值，这个边界值不遵循特定 UUID 版本布局。
    memset(uuid.data, 0xff, sizeof(uuid.data));
    // 按值返回，调用方可以直接将边界拼入键中。
    return uuid;
  }

  // 从块引擎给出的两个整数恢复客户端标识，按主机内存布局复制。
  static Uuid from(uint64_t low, uint64_t high) {
    // 两个整数各占一半，合起来覆盖整个标识。
    Uuid uuid;
    // 低半部放在起始八字节，此处不做网络字节序转换。
    memcpy(uuid.data, &low, sizeof(low));
    // 高半部紧接低半部，顺序与块引擎传入的字段对应。
    memcpy(uuid.data + sizeof(low), &high, sizeof(high));
    // 返回重组后的原始标识，不另行设置版本或变体位。
    return uuid;
  }

  // 通过 Boost 的 UUID 输出规则生成带连字符的十六进制文本。
  String toHexString() const { return boost::lexical_cast<String>(*this); }
  // 可读序列化与日志格式共用同一种文本表示。
  std::string serdeToReadable() const { return toHexString(); }

  // 借用对象内的十六字节，可含零字节，视图不能比对象活得更久。
  std::string_view asStringView() const { return std::string_view(reinterpret_cast<const char *>(data), sizeof(data)); }
  // 复制完整二进制内容，临时 UUID 销毁后返回的字符串仍拥有数据。
  std::string asString() const { return std::string(reinterpret_cast<const char *>(data), sizeof(data)); }

  // 解析完整文本标识，失败时通过项目的 Result 交给上层决定是否拒绝。
  static Result<Uuid> fromHexString(std::string_view str) {
    // 在 Boost 转换边界接住格式错误，调用方无需自行捕获该异常。
    try {
      // 先按 Boost 的 UUID 输入规则读取，不在此处限定为第七版。
      auto uuid = boost::lexical_cast<boost::uuids::uuid>(str);
      // 用解析出的字节初始化项目类型，保留输入携带的版本位。
      return Uuid{uuid};
    // 文本不能转换成 UUID 时进入项目错误映射。
    } catch (boost::bad_lexical_cast &ex) {
      // 携带转换诊断返回数据损坏，管理服务可按配置再映射为参数错误。
      return makeError(StatusCode::kDataCorruption, ex.what());
    }
  }

  // 可读反序列化复用同一解析器，避免另设一套文本校验规则。
  static Result<Uuid> serdeFromReadable(std::string_view str) { return fromHexString(str); }
};
}  // namespace hf3fs

// 为标准哈希容器提供按 UUID 内容分桶的特化。
template <>
struct std::hash<hf3fs::Uuid> {
  // 以只读引用接收键，散列值只用于定位桶，键相等仍需比较原值。
  size_t operator()(const hf3fs::Uuid &uuid) const;
};

FMT_BEGIN_NAMESPACE

// 复用字符串格式器，使日志可按文本宽度对齐 UUID。
template <>
struct formatter<hf3fs::Uuid> : formatter<std::string_view> {
  // 在写入上下文时将二进制标识展开为人可读文本。
  template <typename FormatContext>
  auto format(const hf3fs::Uuid &uuid, FormatContext &ctx) const {
    // 临时十六进制字符串在本次格式化调用内有效。
    return formatter<std::string_view>::format(uuid.toHexString(), ctx);
  }
};

FMT_END_NAMESPACE
