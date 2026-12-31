#pragma once

#include "common/utils/UtcTime.h"

// 在当前协程中执行一次操作并直接返回结果，调用方需让 op 及其借用的对象存活到等待结束。
// NORMAL_PATH_LOG_LEVEL 只选择开始和成功日志的级别，peer 标明请求来源，后台任务可传入 background。
// 开始日志之后才创建计时守卫，管理客户端在工作队列中等待出队的时间不计入这里的耗时。
// 其余实参传给 handle，守卫跨越 co_await，直到拿到业务结果才结算，包含 handle 内部的重试时间。
// 报告状态码时守卫保存耗时并扣回在途数，因此两条路径都先报告再解引用 latency，析构不会重复扣减。
// 失败时按实际错误码计数并写 ERR 日志，CO_RETURN_ERROR 保留错误码，消息为空时补充调用位置。
// 成功时按 kOK 记录耗时并返回整个结果，即使 GetConfig 没有更新可返回也算成功。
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
