#pragma once

#include "common/utils/UtcTime.h"

// 宏直接结束所在协程，开始日志、计时和收尾日志多次使用 op，应传入能跨越等待的同一操作对象。
// peer 只用于开始日志，传给 handle 的是其后的实参，例如管理服务的共享状态 state_。
// 管理客户端出队后才开始计时，入队失败不会生成本次操作的耗时样本。
// 这里只调用一次 handle，路由刷新在 withRetry 内找主和重发的时间都算在这一次调用中。
// 两个分支都先报告状态码，守卫此时才保存可供日志读取的耗时并扣回在途数。
// 失败先记录原错误，CO_RETURN_ERROR 在消息非空时移交整个状态，消息为空时仅沿用原码并补上调用位置。
// 成功时上报 kOK 并原样返回结果，例如管理服务的 GetConfig 查询最新配置时，版本未变也算成功。
// 存储启动时，队列消费者等刷新操作返回后才通过 promise 唤醒等待方，刷新成功后还要在目标表副本上试装路由。
#define CO_INVOKE_OP(NORMAL_PATH_LOG_LEVEL, op, peer, ...)                           \
  XLOG_OP_##NORMAL_PATH_LOG_LEVEL(op, "start execution. from:{}", peer);             \
  auto guard = op.startRecord();                                                     \
  auto result = co_await op.handle(__VA_ARGS__);                                     \
  if (result.hasError()) {                                                           \
    guard.reportWithCode(result.error().code());                                     \
    XLOG_OP_ERR(op, "failed: {}. latency: {}", result.error(), *guard.latency());    \
    CO_RETURN_ERROR(result);                                                         \
  } else {                                                                           \
    guard.reportWithCode(StatusCode::kOK);                                           \
    XLOG_OP_##NORMAL_PATH_LOG_LEVEL(op, "succeeded. latency: {}", *guard.latency()); \
    co_return result;                                                                \
  }

// CoreService 请求和管理后台任务在信息级别记录开始与成功。
#define CO_INVOKE_OP_INFO(...) CO_INVOKE_OP(INFO, __VA_ARGS__)
// 管理客户端和服务端将高频正常日志降到调试级别，失败仍按 ERR 输出。
#define CO_INVOKE_OP_DBG(...) CO_INVOKE_OP(DBG, __VA_ARGS__)
