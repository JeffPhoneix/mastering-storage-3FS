#pragma once

#include <fmt/format.h>
#include <folly/experimental/symbolizer/Symbolizer.h>
#include <folly/logging/xlog.h>

#include "common/monitor/Recorder.h"
#include "common/utils/NameWrapper.h"
#include "common/utils/String.h"

// 同步校验失败时用调用方传入的操作上下文记录错误，并从当前函数返回错误结果。
#define RETURN_AND_LOG_OP_ERR(...) RETURN_AND_LOG_OP_ERR_IMPL(return, __VA_ARGS__)
// 协程校验失败时以 co_return 结束当前协程，等待方仍能按状态码判断失败原因。
#define CO_RETURN_AND_LOG_OP_ERR(...) RETURN_AND_LOG_OP_ERR_IMPL(co_return, __VA_ARGS__)

// 先把格式串 s 和可选参数合成一份消息，日志额外带上 op 的请求标识和状态码名称。
// RETURN 决定退出方式，code 同时用于日志和 makeError，调用方应避免传入有副作用的表达式。
#define RETURN_AND_LOG_OP_ERR_IMPL(RETURN, op, code, s, ...)             \
  do {                                                                   \
    auto _msg = fmt::format(s __VA_OPT__(, ) __VA_ARGS__);               \
    XLOG_OP_ERR((op), "error: {} {}", StatusCode::toString(code), _msg); \
    RETURN makeError(code, _msg);                                        \
  } while (false)

// 管理服务把频繁的请求开始和成功记录放在调试级别。
#define XLOG_OP_DBG(...) XLOG_OP_IMPL(DBG, __VA_ARGS__)
// 核心服务和管理后台任务可在信息级别记录正常执行过程。
#define XLOG_OP_INFO(...) XLOG_OP_IMPL(INFO, __VA_ARGS__)
// 告警只附带当前操作的上下文，是否继续执行由调用点决定。
#define XLOG_OP_WARN(...) XLOG_OP_IMPL(WARN, __VA_ARGS__)
// 调用包装器在返回失败结果前用此级别记录错误和耗时。
#define XLOG_OP_ERR(...) XLOG_OP_IMPL(ERR, __VA_ARGS__)
// 严重错误仍走普通日志路径，不附加下方致命日志的调用栈。
#define XLOG_OP_CRITICAL(...) XLOG_OP_IMPL(CRITICAL, __VA_ARGS__)
// 致命错误在请求描述和业务消息后附上当前栈，交给 FATAL 日志终止进程。
#define XLOG_OP_FATAL(op, fmt, ...)                 \
  XLOGF(FATAL,                                      \
        "{} " fmt ". stack trace:\n{}",             \
        (op).toString() __VA_OPT__(, ) __VA_ARGS__, \
        folly::symbolizer::getStackTraceStr())
// 使用调用点的日志类别，把操作描述放在业务格式串之前，无额外实参时省去分隔逗号。
#define XLOG_OP_IMPL(LEVEL, op, fmt, ...) XLOGF(LEVEL, "{} " fmt, (op).toString() __VA_OPT__(, ) __VA_ARGS__)

// EC 工作节点可通过操作自己的日志器记录调试细节，例如本机并非主节点。
#define LOG_OP_DBG(op, ...) LOG_OP_IMPL(op, DBG, __VA_ARGS__)
// 按操作所属的日志类别输出正常执行信息。
#define LOG_OP_INFO(op, ...) LOG_OP_IMPL(op, INFO, __VA_ARGS__)
// 让告警沿用该操作的日志类别，便于按操作筛选异常。
#define LOG_OP_WARN(op, ...) LOG_OP_IMPL(op, WARN, __VA_ARGS__)
// EC 请求失败时在对应操作的日志器中记录错误，返回结果由调用方处理。
#define LOG_OP_ERR(op, ...) LOG_OP_IMPL(op, ERR, __VA_ARGS__)
// 把严重错误交给操作指定的日志器，保留请求前缀。
#define LOG_OP_CRITICAL(op, ...) LOG_OP_IMPL(op, CRITICAL, __VA_ARGS__)
// 只求值一次 op，从同一对象取得日志器和请求描述，在致命退出前附加栈信息。
#define LOG_OP_FATAL(op, fmt, ...)                     \
  do {                                                 \
    auto &&_op = (op);                                 \
    FB_LOGF(_op.getLogger(),                           \
            FATAL,                                     \
            "{} " fmt ". stack trace:\n{}",            \
            _op.toString() __VA_OPT__(, ) __VA_ARGS__, \
            folly::symbolizer::getStackTraceStr());    \
  } while (false)
// op 需额外提供 getLogger，EC 工作节点据此区分请求、后台任务及各自的操作名。
#define LOG_OP_IMPL(op, LEVEL, fmt, ...)                                                   \
  do {                                                                                     \
    auto &&_op = (op);                                                                     \
    FB_LOGF(_op.getLogger(), LEVEL, "{} " fmt, _op.toString() __VA_OPT__(, ) __VA_ARGS__); \
  } while (false)

namespace hf3fs::core {
// 让不同服务的操作把同一份请求标识传给校验、执行和收尾日志。
struct ServiceOperation {
  // 经基类指针销毁时也要释放派生操作持有的请求等成员。
  virtual ~ServiceOperation() = default;

  // Static operation name (e.g. "UpdateChain"), usable as a bounded-cardinality metric tag.
  // ServiceOperationWithMetric overrides this with its compile-time opName.
  // 未提供固定名称的操作归到 Unknown，避免把含请求参数的描述用作指标标签。
  virtual std::string_view getOpName() const { return "Unknown"; }

  // 为同一操作的多条日志提供一致的前缀，按值返回以免调用方依赖缓存的寿命。
  String toString() const {
    // 首次取描述才调用派生实现，之后即使请求字段变化也沿用首次生成的文本。
    if (!cache) {
      // 服务名标明来源，派生描述补充业务参数，编号区分描述相同的并发操作。
      cache = fmt::format("[{}Op {} No.{}]", serviceNameImpl(), toStringImpl(), reqId);
    }
    // 首次填充和后续命中都从同一个可选值复制字符串。
    return *cache;
  }

  // 仅允许转换到操作继承体系内的类型，调用方须已知当前对象能作为 T 使用。
  template <typename T>
    requires(std::is_base_of_v<ServiceOperation, T>)
  T &as() {
    // 编译期的继承约束无法识别实际是哪种操作，运行时再检查对象类型。
    auto *p = dynamic_cast<T *>(this);
    // 类型不符属于调用方错误，记录目标类型并致命退出，避免解引用空指针。
    XLOG_IF(FATAL, !p, "invalid dynamic cast from ServiceOperation to {}", typeid(T).name());
    // 返回原对象的可写引用，操作的所有权仍归原持有者。
    return *p;
  }

  // 只读上下文也允许识别具体操作，但不能借转换修改请求。
  template <typename T>
    requires(std::is_base_of_v<ServiceOperation, T>)
  const T &as() const {
    // 保留 const 限定，实际对象无法转换为 T 时得到空指针。
    auto *p = dynamic_cast<const T *>(this);
    // 只读路径同样要求类型匹配，失败不会转成可重试的业务状态。
    XLOG_IF(FATAL, !p, "invalid dynamic cast from ServiceOperation to {}", typeid(T).name());
    // 引用仅在原操作对象存活期间有效。
    return *p;
  }

 private:
  // 派生类提供日志前缀中的服务名，基类统一追加 Op。
  virtual String serviceNameImpl() const = 0;
  // 具体操作决定展示哪些请求信息，例如 GetConfig 的节点类型和配置版本。
  virtual String toStringImpl() const = 0;

  // 各服务操作共用本地编号序列，客户端和服务端各自取号，不能据此跨进程配对。
  static int64_t nextReqId() {
    // 函数静态计数器从 1 起步，跨操作实例保留下一次待分配的值。
    static std::atomic<int64_t> id{1};
    // 原子递增并取回旧值，多个线程同时取号也不会读到同一个旧值。
    return id.fetch_add(1, std::memory_order_acq_rel);
  }

  // 默认初始化时取号，同一对象跨协程挂起和恢复仍使用这个编号。
  const int64_t reqId = nextReqId();
  // 初始为空，const 日志接口也会写入缓存，同一对象的首次填充没有锁保护。
  mutable std::optional<String> cache;
};

// 以编译期的服务名、操作名和指标前缀划分记录器，具体请求只需补充描述和执行逻辑。
template <NameWrapper ServiceName, NameWrapper OpName, NameWrapper MetricNamePrefix>
struct ServiceOperationWithMetric : ServiceOperation {
  // 日志和指标共用服务名，可区分同名操作的客户端与服务端。
  static constexpr std::string_view serviceName = ServiceName;
  // 固定操作名供同类请求聚合，排除每次变化的请求编号和参数。
  static constexpr std::string_view opName = OpName;
  // 管理服务用 op 归类请求，用 bg 归类后台任务。
  static constexpr std::string_view metricNamePrefix = MetricNamePrefix;

  // 缺少服务名会使日志和指标失去来源，实例化时即拒绝。
  static_assert(!serviceName.empty());
  // 操作名不能为空，否则同一服务下的实例标签无法标明操作。
  static_assert(!opName.empty());
  // 要求服务名之后还有指标分类，避免生成空的名称段。
  static_assert(!metricNamePrefix.empty());

  // 返回当前模板实例共享的只读标签集，供记录器初始化时使用。
  static const monitor::TagSet &getTagSet() {
    // 首次访问时一次性构造完整标签集，后续请求复用同一份静态对象。
    static auto tagSet = [] {
      // 在局部对象上组装固定标签，避免修改其他操作的标签。
      monitor::TagSet ts;
      // instance 列保存操作名，例如同属 MgmtdService.op 的 GetConfig 和 SetConfig。
      ts.addTag(monitor::TagKey::kInstance, String(opName));
      // 用填好操作名的集合初始化静态对象。
      return ts;
    }();
    // 共享引用的有效期不依赖发起本次调用的操作对象。
    return tagSet;
  }

  // 每次调用取得独立计时守卫，调用方应在拿到执行结果后报告实际状态码。
  static monitor::SimpleOperationRecorder::Guard startRecord() {
    // 每组模板参数只创建一个记录器，以服务名和分类为总量、在途数及耗时等指标的共同前缀。
    // 固定标签区分操作，开启 recordErrorCode 后失败计数还会按状态码细分。
    static monitor::SimpleOperationRecorder recorder(fmt::format("{}.{}", serviceName, metricNamePrefix),
                                                     getTagSet(),
                                                     /*recordErrorCode=*/true);
    // 在途数加一并开始计时，守卫首次报告时扣回，未显式报告就析构则按未知失败收尾。
    return recorder.record();
  }

  // 将编译期服务名转成基类拼接日志前缀所需的字符串。
  String serviceNameImpl() const final { return String(serviceName); }

  // 经基类引用也能取得固定操作名，管理服务据此标记触发路由版本递增的操作。
  std::string_view getOpName() const final { return opName; }
};

}  // namespace hf3fs::core
