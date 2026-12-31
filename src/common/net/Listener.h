#pragma once

#include <atomic>
#include <folly/io/coro/ServerSocket.h>
#include <thread>

#include "common/net/IOWorker.h"
#include "common/net/Network.h"
#include "common/net/Transport.h"
#include "common/net/ib/IBConnectService.h"
#include "common/net/ib/IBSocket.h"
#include "common/utils/ConfigBase.h"

namespace hf3fs::net {

// RDMA 监听启动时需要向所属服务组登记建连服务。
class ServiceGroup;

// 每个服务组按一种网络类型准备监听地址，并把接入连接转给同组的 IOWorker。
class Listener {
 public:
  // 地址选择和绑定参数在准备阶段使用，握手超时可在运行时调整。
  class Config : public ConfigBase<Config> {
    // IP 监听传零由系统分配端口，域套接字传零则随机选择路径后缀。
    CONFIG_ITEM(listen_port, uint16_t{0});
    // 创建每个服务套接字时将端口复用选项传给 Folly。
    CONFIG_ITEM(reuse_port, false);
    // 限制监听套接字等待接入的队列深度，默认传入 4096。
    CONFIG_ITEM(listen_queue_depth, 4096u);
    // 非空时仅接受集合中的接口名，仍需通过启用状态和类型筛选。
    CONFIG_ITEM(filter_list, std::set<std::string>{});  // use all available network cards if filter is empty.
    // 当前网卡匹配直接按名称前缀选择 RDMA 建连接口，未读取此开关。
    CONFIG_ITEM(rdma_listen_ethernet, true);            // support setup RDMA connection with Ethernet by default.
    // 域套接字把该值放入地址的 IP 字段，用于选择路径前缀。
    CONFIG_ITEM(domain_socket_index, 1u);
    // IBSocket::accept 据此设首包截止时间，checkRDMA 开始休眠时另读一次，两次取值可不同。
    CONFIG_HOT_UPDATED_ITEM(rdma_accept_timeout, 15_s);
  };

  // 借用监听与设备配置、收发工作器及连接线程池，网络类型由服务组确定。
  Listener(const Config &config,
           const IBSocket::Config &ibconfig,
           IOWorker &ioWorker,
           folly::IOThreadPoolExecutor &connThreadPool,
           Address::Type networkType);
  // 析构时也处理已绑定但尚未启动接收的套接字。
  ~Listener() { stopAndJoin(); }

  // setup listener.
  // 逐地址绑定并回填实际端口，中途绑定失败不会清空候选地址和已建套接字。
  Result<Void> setup();

  // start listening.
  // 在所属服务组补齐握手入口，再为每个已绑定套接字调度接收协程。
  Result<Void> start(ServiceGroup &group);

  // stop listening.
  // 取消接收和延时检查，等待计数归零后清理域套接字路径。
  void stopAndJoin();

  // get listening address list.
  // 服务组经此向服务器提供实际监听地址，引用依赖监听器存活。
  const std::vector<Address> &addressList() const { return addressList_; }

 protected:
  // do listen with calcellation support.
  // 按值接管单个监听套接字，直到取消或接收异常才退出。
  CoTask<void> listen(folly::coro::ServerSocket socket);

  // accept a TCP connection.
  // 从 Folly 连接分离底层描述符，交给工作器管理后续读写。
  CoTask<void> acceptTCP(std::unique_ptr<folly::coro::Transport> tr);

  // accept a RDMA connection.
  // 接收建连服务移交的套接字，登记成功后安排握手检查。
  void acceptRDMA(std::unique_ptr<IBSocket> socket);
  // 仅弱持有待检查连接，避免超时任务推迟正常销毁。
  CoTask<void> checkRDMA(std::weak_ptr<Transport> weak);

  // release a TCP connection.
  // 通过协程参数把未启用的监听套接字带回原事件线程析构。
  CoTask<void> release(folly::coro::ServerSocket /* socket */);

 private:
  // 绑定时读取网卡和端口，后续检查还会访问热更新的超时值。
  const Config &config_;
  // 建连服务用该配置构造服务端 IBSocket。
  const IBSocket::Config &ibconfig_;
  // 同一工作器接管控制连接和完成接入的 RDMA 套接字。
  IOWorker &ioWorker_;
  // 提供套接字归属的 EventBase，也承载延时检查协程。
  folly::IOThreadPoolExecutor &connThreadPool_;
  // 区分网卡筛选、域套接字接入和 RDMA 服务注册路径。
  Address::Type networkType_;

  // 所有接收循环和握手检查共享停止信号。
  CancellationSource cancel_;
  // 按绑定次序保存地址，开始接收后仍保留供服务发现使用。
  std::vector<Address> addressList_;
  // 暂存已创建的监听套接字，启动或清理时逐一移交协程。
  std::vector<folly::coro::ServerSocket> serverSockets_;
  // 只统计接收循环、释放协程和延时检查，不含处理器中尚未调用 acceptRDMA 的握手请求。
  std::atomic<size_t> running_{0};
};

}  // namespace hf3fs::net
