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
// 通过独占指针把消息缓冲移交给处理器或等待项，维持载荷视图的有效期。
using IOBufPtr = std::unique_ptr<folly::IOBuf>;

// 线程工厂按指定前缀为执行器创建的线程命名。
using NamedThreadFactory = folly::NamedThreadFactory;
// 为网络层提供 Folly 的 CPU 任务执行器类型。
using CPUThreadPoolExecutor = folly::CPUThreadPoolExecutor;

// 将读就绪、写就绪或有消息待写等挂起点名称作为传输层模板实参。
template <size_t N>
struct MethodName {
  // 按数组长度连同末尾空字符复制字面量，模板值自行保存名称。
  constexpr MethodName(const char (&str)[N]) { std::copy_n(str, N, string); }
  // 生成独立字符串供传输层拼出重试和挂起计数器名称，长度扣除终止符。
  std::string str() const { return {string, N - 1}; }
  // 返回借用内部数组的编译期视图，调用方使用期间名称对象需保持有效。
  constexpr std::string_view string_view() const { return {string, N - 1}; }
  // 数组大小包含字面量末尾的空字符，两个访问接口均跳过该字符。
  char string[N];
};

}  // namespace hf3fs::net
