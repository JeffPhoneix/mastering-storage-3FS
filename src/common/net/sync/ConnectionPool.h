#pragma once

#include <map>

#include "common/net/Network.h"
#include "common/net/tcp/TcpSocket.h"
#include "common/utils/BoundedQueue.h"
#include "common/utils/ConfigBase.h"

namespace hf3fs::net::sync {

// 同步 RPC 按目标地址复用流套接字，每次借出后由一个调用独占收发。
class ConnectionPool {
 public:
  // 两项配置分别在创建地址队列和开始获取连接时读取，生效时机不同。
  struct Config : public ConfigBase<Config> {
    // 每个新队列默认最多保留十六条空闲连接，修改此值不会调整已有队列或限制在途调用数。
    CONFIG_HOT_UPDATED_ITEM(max_connection_num, 16ul);
    // IPv4 和 Unix 域建连默认限时一秒，设为零时新连接一进入等待循环就超时，复用连接不受此限。
    CONFIG_HOT_UPDATED_ITEM(tcp_connect_timeout, 1000_ms);
  };

  // 只保存配置引用，调用方需保证配置比连接池存活更久。
  ConnectionPool(const Config &config)
      : config_(config) {}

  // 按地址尝试取出一条空闲连接，未命中就建连，成功时把套接字所有权交给调用方。
  Result<std::unique_ptr<TcpSocket>> acquire(Address addr);

  // 调用方须按原地址归还非空套接字，池只尝试入队一次，不等待空位。
  void restore(Address addr, std::unique_ptr<TcpSocket> socket);

 private:
  // 有界队列在多个线程间转移套接字的独占所有权，出队即腾出一个缓存名额。
  using Connections = BoundedQueue<std::unique_ptr<TcpSocket>>;
  // 返回池内该地址唯一的共享队列，借用指针的使用期不能超过连接池寿命。
  Connections *getConnections(Address addr);

 private:
  // 池不复制配置，已有队列仅在初始化时读取过容量。
  [[maybe_unused]] const Config &config_;
  // 线程缓存未命中时串行访问地址表，队列自身的并发出入队不持有此锁。
  std::mutex mutex_;
  // 地址键包含协议类型，即使 IP 和端口相同，不同协议也各自持有空闲队列。
  robin_hood::unordered_map<Address, std::unique_ptr<Connections>> map_;
  // 各线程只缓存共享队列的裸指针，地址表扩容时移动的是智能指针，堆上的队列仍在原处。
  folly::ThreadLocal<robin_hood::unordered_map<Address, Connections *>> tlsCache_;
};

}  // namespace hf3fs::net::sync
