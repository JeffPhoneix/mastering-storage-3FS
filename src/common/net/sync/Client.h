#pragma once

#include "common/net/sync/ConnectionPool.h"
#include "common/serde/ClientContext.h"

namespace hf3fs::net::sync {

// 同步 RPC 客户端为多个调用上下文提供同一个连接池和可热更新的请求选项。
class Client {
 public:
  // 连接池直接读取子配置，其余默认值由客户端汇总成每次调用可复制的快照。
  struct Config : public ConfigBase<Config> {
    // 收发共用的一秒默认预算从序列化前算起，每次试读或试写后仍有字节待传才检查超时。
    CONFIG_HOT_UPDATED_ITEM(default_timeout, kClientRequestDefaultTimeout);
    // 配置要求重试次数为正，默认值为一，但 callSync 本身没有按此值重发请求的循环。
    CONFIG_HOT_UPDATED_ITEM(default_send_retry_times, kDefaultMaxRetryTimes, ConfigCheckers::checkPositive);
    // 级别为零时关闭请求压缩，即使序列化缓冲区达到阈值也跳过压缩。
    CONFIG_HOT_UPDATED_ITEM(default_compression_level, 0u);
    // 启用压缩后，SerdeBuffer 用分配的缓冲区容量与此阈值比较，达到阈值才尝试压缩。
    CONFIG_HOT_UPDATED_ITEM(default_compression_threshold, 128_KB);
    // 按地址缓存的空闲连接数和新建连接的等待时限由这组子配置控制。
    CONFIG_OBJ(connection_pool, ConnectionPool::Config);
    // 开启后 callSync 即使没有时间戳输出参数也会携带计时信息，同步路径本身不调用 reportMetrics 上报。
    CONFIG_HOT_UPDATED_ITEM(report_metrics, true);
  };

  // 调用者需让配置在客户端存续期间保持有效，后续建连和配置回调都会再次读取它。
  explicit Client(const Config &config)
      // 保留外部配置引用，热更新时从同一对象读取新值。
      : config_(config),
        // 连接池只借用子配置，首次访问具体地址时才为它分配队列。
        connectionPool_(config_.connection_pool()),
        // 注册捕获当前客户端的回调，配置变更时重新发布默认选项。
        clientConfigGuard_(config_.addCallbackGuard([&] { updateDefaultOptions(); })) {
    // 注册回调只登记监听者，首批请求所需的配置在构造时主动加载。
    updateDefaultOptions();
  }

  // callSync 只向排序后的首地址借连接，失败时不切换地址，空列表则把全零地址传给连接池。
  auto serdeCtx(AddressList serverAddrs) {
    // 上下文接管地址列表，但借用连接池和原子指针，使用上下文时客户端必须仍然存活。
    return serde::ClientContext(connectionPool_, std::move(serverAddrs), options_);
  }

 protected:
  // 构造和配置变更共用此入口，已复制选项的在途请求继续沿用原值。
  void updateDefaultOptions() {
    // 先在独立对象中填写配置，避免读者看见只更新了部分字段的快照。
    auto options = std::make_shared<CoreRequestOptions>();
    // 建连另有时限，但建连耗时也会占用这次请求的收发预算。
    options->timeout = config_.default_timeout();
    // 单次调用可覆盖此值，但同步路径直接调用 sendSync，不经过按次数重发的异步写队列。
    options->sendRetryTimes = config_.default_send_retry_times();
    // 成对设置压缩级别和容量阈值，供请求序列化后判断是否尝试整包压缩。
    options->compression = {config_.default_compression_level(), config_.default_compression_threshold()};
    // 即使关闭上报，显式传入时间戳、慢请求阈值非零或请求类型支持用户信息且超时为正，都会让请求携带时间戳。
    options->reportMetrics = config_.report_metrics();
    // 一次原子替换发布完整快照，已有上下文下次调用时也能加载新值。
    options_ = std::move(options);
  }

 private:
  // 配置由外部持有，回调注销时仍需访问它。
  const Config &config_;
  // 客户端拥有按服务地址共享的空闲队列，上下文只保存池指针。
  ConnectionPool connectionPool_;
  // 守卫在 options_ 销毁后才注销回调，调用方需避免配置回调与客户端析构并发。
  std::unique_ptr<ConfigCallbackGuard> clientConfigGuard_;
  // 上下文引用这个原子指针，每次 callSync 先载入并复制快照，再合并本次覆盖项。
  folly::atomic_shared_ptr<const CoreRequestOptions> options_{std::make_shared<CoreRequestOptions>()};
};

}  // namespace hf3fs::net::sync
