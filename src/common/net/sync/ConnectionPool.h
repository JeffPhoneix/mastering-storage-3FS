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
    // 新建 IPv4 和 Unix 域连接都使用此等待时限，默认一秒。
    CONFIG_HOT_UPDATED_ITEM(tcp_connect_timeout, 1000_ms);
  };

  // 只保存配置引用，调用方需保证配置比连接池存活更久。
  ConnectionPool(const Config &config)
      // 后续获取连接时直接读取外部配置的当前值。
      : config_(config) {}

  // 按地址尝试取出一条空闲连接，未命中就建连，成功时把套接字所有权交给调用方。
  Result<std::unique_ptr<TcpSocket>> acquire(Address addr);

  // 接收原地址和已用完的连接，队列无空位时直接释放，调用方无需等待。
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
  // 地址表独占堆上的队列，表扩容时移动智能指针也不会改变队列地址。
  robin_hood::unordered_map<Address, std::unique_ptr<Connections>> map_;
  // 每个线程缓存本池的地址到队列指针映射，同一地址的空闲连接仍由各线程共享。
  folly::ThreadLocal<robin_hood::unordered_map<Address, Connections *>> tlsCache_;
};

}  // namespace hf3fs::net::sync
