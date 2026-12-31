#pragma once

#include <fmt/core.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/hash/Hash.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/coro/ServerSocket.h>
#include <folly/io/coro/Transport.h>
#include <folly/logging/xlog.h>
#include <folly/net/NetworkSocket.h>
#include <netinet/in.h>
#include <sys/socket.h>

#include "common/utils/Address.h"
#include "common/utils/UtcTime.h"

namespace hf3fs::net {

// 让网络代码可用标准时长字面量表示轮询和等待间隔。
using namespace std::chrono_literals;

// 沿用 Folly 事件循环类型，连接线程通过事件循环驱动异步套接字。
using EventBase = folly::EventBase;

// 缓冲队列可串接多段数据，区别于单个消息缓冲对象。
using IOBufQueue = folly::IOBufQueue;
// 收发路径以此缓冲类型保存序列化消息及其底层字节。
using IOBuf = folly::IOBuf;
// 请求由处理器接管缓冲，响应由 Waiter::post 移交给等待项，让解码时引用的载荷仍有效。
using IOBufPtr = std::unique_ptr<folly::IOBuf>;

// 线程工厂按指定前缀为执行器创建的线程命名。
using NamedThreadFactory = folly::NamedThreadFactory;
// 为网络层提供 Folly 的 CPU 任务执行器类型。
using CPUThreadPoolExecutor = folly::CPUThreadPoolExecutor;

// Transport::tryToSuspend 用挂起点名称区分读就绪、写就绪和待写消息三处的重试与挂起计数。
template <size_t N>
struct MethodName {
  // 按数组长度连同末尾空字符复制字面量，模板值自行保存名称。
  constexpr MethodName(const char (&str)[N]) { std::copy_n(str, N, string); }
  // 拼接计数器名称时复制有效字符，去掉字面量末尾的空字符。
  std::string str() const { return {string, N - 1}; }
  // 视图借用内部数组，使用期间名称对象需保持有效。
  constexpr std::string_view string_view() const { return {string, N - 1}; }
  // 数组随模板实参按值保存，两个访问接口均略去末尾的空字符。
  char string[N];
};

}  // namespace hf3fs::net
