#pragma once

#include "common/utils/Coroutine.h"
#include "core/utils/ServiceOperation.h"

namespace hf3fs::ec_worker::server {
// 操作只借用实现对象，声明基类时无需展开后台执行器和链状态。
struct EcWorkerOperatorImpl;
// 为具体操作提供服务日志上下文和访问工作节点资源的入口。
struct EcWorkerOperation : core::ServiceOperation {
  // LOG_OP 系列宏通过此引用选择该操作专属的日志类别。
  folly::Logger &getLogger() { return logger; }

 protected:
  // 派生类传入共享的工作节点实现和按操作类型创建的日志器。
  EcWorkerOperation(EcWorkerOperatorImpl &i, folly::Logger &l)
      // 同一次操作的各阶段都通过同一实现访问服务资源。
      : impl(i),
        // 日志器由模板中的静态对象持有，操作结束时无需释放。
        logger(l) {}

  // 实现由 EcWorkerOperator 独占，使用它的操作须在实现销毁前结束。
  EcWorkerOperatorImpl &impl;
  // 同一模板实例的多次调用共用日志类别，单次请求号由基类提供。
  folly::Logger &logger;
};

// 用编译期操作名和请求来源区分日志与统计，即使同名的前台和后台操作也各自记录。
template <NameWrapper OpName, bool IsUserRequest>
struct EcWorkerOperationTemplate : EcWorkerOperation {
  // 统一基类日志前缀和操作指标中的服务名。
  static constexpr std::string_view serviceName = "EcWorkerService";
  // 保留模板传入的名称，供日志正文和实例标签复用。
  static constexpr std::string_view opName = OpName;
  // 用户请求归入 op，后台任务归入 bg。
  static constexpr std::string_view metricNamePrefix = IsUserRequest ? "op" : "bg";

  // 编译时拒绝空服务名，避免丢失指标所属服务。
  static_assert(!serviceName.empty());
  // 操作名不能为空，否则实例标签无法区分操作。
  static_assert(!opName.empty());
  // 指标名必须含有区分请求来源的后缀。
  static_assert(!metricNamePrefix.empty());

  // 构造具体操作时自动选用该模板实例的日志器。
  explicit EcWorkerOperationTemplate(EcWorkerOperatorImpl &i)
      : EcWorkerOperation(i, getStaticLogger()) {}

  // 为同类操作缓存一份只读标签，避免逐请求拼装。
  static const monitor::TagSet &getTagSet() {
    // 首次调用时构造标签集，后续调用直接借用静态对象。
    static auto tagSet = [] {
      // 从空集合开始，仅在此处加入操作维度。
      monitor::TagSet ts;
      // 用固定操作名作为实例值，避免把逐次变化的请求号带入统计。
      ts.addTag(monitor::TagKey::kInstance, String(opName));
      // 将构造完的标签交给静态变量保存。
      return ts;
    }();
    // 返回引用供记录器初始化时取用。
    return tagSet;
  }

  // 为本次调用开启计时，调用方在得到处理结果后上报状态。
  static monitor::SimpleOperationRecorder::Guard startRecord() {
    // 同类操作共用记录器，开启错误码记录以区分失败原因。
    static monitor::SimpleOperationRecorder recorder(fmt::format("{}.{}", serviceName, metricNamePrefix),
                                                     getTagSet(),
                                                     /*recordErrorCode=*/true);
    // 每次调用单独持有计时守卫，可跨越 handle 的协程挂起点。
    return recorder.record();
  }

  // 为基类缓存的操作描述提供服务名。
  String serviceNameImpl() const final { return String(serviceName); }
  // 操作描述中使用模板名，请求编号由基类另行拼入。
  String toStringImpl() const final { return String(opName); }

 private:
  // 每种操作首次取日志器时确定类别，后续调用复用该对象。
  static folly::Logger &getStaticLogger() {
    // 将来源与操作名都放入日志类别，便于分别控制日志级别。
    static folly::Logger logger(fmt::format("ec_worker.{}.{}", IsUserRequest ? "op" : "bg", opName));
    // 返回静态引用供基类在操作存续期间借用。
    return logger;
  }
};

// 用户操作固定使用前台统计和日志类别。
template <NameWrapper OpName>
using EcWorkerOp = EcWorkerOperationTemplate<OpName, true>;

// 后台操作沿用同一套记录逻辑并切换到后台类别。
template <NameWrapper OpName>
using EcWorkerBg = EcWorkerOperationTemplate<OpName, false>;

// 将操作与请求原有的引用类别传给具体处理器。
inline auto runOpHandle(auto &&op, auto &&req) {
  // 直接交还 handle 的返回值，异步结果由外层调用者等待。
  return std::forward<decltype(op)>(op).handle(std::forward<decltype(req)>(req));
}

// 以方法名生成前台操作基类别名和派生类头，类体由展开处提供。
#define DEFINE_EC_WORKER_OP_CLASS(Method)                                 \
  using Method##OpBase = ::hf3fs::ec_worker::server::EcWorkerOp<#Method>; \
  struct Method##Op : public Method##OpBase

// 后台类沿用相同命名方式，但实例化的是后台操作模板。
#define DEFINE_EC_WORKER_BG_CLASS(Method)                                 \
  using Method##OpBase = ::hf3fs::ec_worker::server::EcWorkerBg<#Method>; \
  struct Method##Op : public Method##OpBase

// 展开时记录用户和对端，等待处理后按错误码或成功码结算耗时并返回原结果。
#define DEFINE_EC_WORKER_METHOD(method, Method, NORMAL_PATH_LOG_LEVEL)                                         \
  auto EcWorkerOperator::method(const Method##Req &req, const net::PeerInfo &peer) -> CoTryTask<Method##Rsp> { \
    Method##Op op(*impl_);                                                                                     \
    auto from = fmt::format("{} {}", UserIdentityFmt(req.user), peer.str);                                     \
    LOG_OP_##NORMAL_PATH_LOG_LEVEL(op, "start execution. from:{}", from);                                      \
    auto guard = op.startRecord();                                                                             \
    auto result = co_await op.handle(req);                                                                     \
    if (result.hasError()) {                                                                                   \
      guard.reportWithCode(result.error().code());                                                             \
      LOG_OP_ERR(op, "failed: {}. latency: {}", result.error(), guard.ellipse());                              \
      CO_RETURN_ERROR(result);                                                                                 \
    } else {                                                                                                   \
      guard.reportWithCode(StatusCode::kOK);                                                                   \
      LOG_OP_##NORMAL_PATH_LOG_LEVEL(op, "succeeded. latency: {}", guard.ellipse());                           \
      co_return result;                                                                                        \
    }                                                                                                          \
  }
}  // namespace hf3fs::ec_worker::server
