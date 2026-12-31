#pragma once

#include <condition_variable>
#include <folly/Utility.h>
#include <optional>

#include "common/net/IOWorker.h"
#include "common/net/Listener.h"
#include "common/net/Processor.h"
#include "common/net/ThreadPoolGroup.h"
#include "common/serde/ClientContext.h"
#include "common/serde/Services.h"
#include "common/utils/Address.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Duration.h"
#include "common/utils/Result.h"

namespace hf3fs::net {

// 把同一组监听入口、连接管理和服务分发绑定到服务器选定的线程池组。
class ServiceGroup : public folly::MoveOnly {
 public:
  // 每组独立指定服务范围、网络类型和连接巡检策略。
  class Config : public ConfigBase<Config> {
    // 服务器按此集合匹配服务名，注册表还可包含未列名的默认服务。
    CONFIG_ITEM(services, std::set<std::string>{});
    // 为真时服务器把该组接到独立线程池组，默认使用主组。
    CONFIG_ITEM(use_independent_thread_pool, false);
    // 默认使用 RDMA，注册服务和选择冻结位时也参考此类型。
    CONFIG_ITEM(network_type, Address::RDMA);
    // 每轮巡检后重新读取休眠时长，默认间隔一分钟。
    CONFIG_HOT_UPDATED_ITEM(check_connections_interval, 60_s);
    // 默认在距上次使用满一天后摘除入站连接，零时长只关闭闲置淘汰，仍检查 RDMA 连接。
    CONFIG_HOT_UPDATED_ITEM(connection_expiration_time, 1_d);
    // 每个类型都触发一次全量入站巡检，配置多个类型会重复扫描，空列表才跳过扫描。
    CONFIG_HOT_UPDATED_ITEM(check_connections_types, std::vector<Address::Type>{Address::RDMA});
    // 控制连接和收发事件处理，内部 IB 套接字配置也供监听器使用。
    CONFIG_OBJ(io_worker, IOWorker::Config);
    // 决定组内的准入上限、解包调度和白名单策略。
    CONFIG_OBJ(processor, Processor::Config);
    // 指定筛选本地接口和建立监听套接字所需的参数。
    CONFIG_OBJ(listener, Listener::Config);
  };

  // 借用组配置和执行资源，将监听器、网络工作器与处理器串联起来。
  explicit ServiceGroup(const Config &config, ThreadPoolGroup &tpg);

  // 析构前取消并等待连接巡检，避免协程继续访问组成员。
  ~ServiceGroup();

  // add normal service.
  // 将服务所有权交给组内注册表，允许监听器单独指定握手服务的网络类型。
  template <class Service>
  Result<Void> addSerdeService(std::shared_ptr<Service> &&obj, std::optional<Address::Type> type = {}) {
    // 成功注册的服务都有 TCP 表项和 HTTP 路由，只有选定 RDMA 才额外写入 RDMA 表。
    return serdeServices_.addService(std::move(obj), type.value_or(config_.network_type()) == Address::RDMA);
  }

  // setup this group.
  // 准备本地地址和监听套接字，失败由服务器中止后续组的准备。
  Result<Void> setup();

  // start this group.
  // 启动处理器、事件循环和后台任务后才开始接收新连接。
  Result<Void> start();

  // stop and wait.
  // 停止后台任务和监听后等处理计数归零，再停网络工作器，此时未必已写完响应。
  void stopAndJoin();

  // set processor frozen.
  // RDMA 组只冻结 RDMA 请求，经 TCP 发来的 IBConnect 握手仍检查另一冻结位。
  void setFrozen(bool frozen = true) { processor_.setFrozen(frozen, config_.network_type() == Address::RDMA); }

  // get listening address list.
  // 借用监听器维护的实际地址列表，供服务器汇总对外入口。
  auto &addressList() const { return listener_.addressList(); }

  // get service name list.
  // 返回用于匹配的配置名集合，不枚举注册表中的隐式服务。
  auto &serviceNameList() const { return config_.services(); }

  // 暴露本组处理器实际使用的白名单，供调用方读取权限状态。
  const AccessControlList &accessControl() const { return processor_.accessControl(); }

  // get io worker.
  // 首组的网络工作器也供服务器创建出站客户端上下文。
  auto &ioWorker() { return ioWorker_; }

  // set coroutines pool getter for processor.
  // 启动前把业务层的选池函数转交给处理器，按请求包决定调度去向。
  void setCoroutinesPoolGetter(auto &&g) { processor_.setCoroutinesPoolGetter(std::forward<decltype(g)>(g)); }

 protected:
  // 周期性检查入站连接，在可取消的休眠点响应停机。
  CoTask<void> checkConnectionsRegularly();

 private:
  // 跟踪组对象的生存期，便于对应构造和析构记录。
  ConstructLog<"net::ServiceGroup"> constructLog_;
  // 借用配置以便后台任务每轮读取热更新项。
  const Config &config_;
  // 执行资源归服务器所有，多个组可以共用同一套线程池。
  ThreadPoolGroup &tpg_;
  // 持有服务实现及路由，声明在处理器之前以便更晚析构。
  serde::Services serdeServices_;
  // 从组内注册表取出方法并跟踪本组在途请求。
  Processor processor_;
  // 接收监听器交来的连接，并将完整消息转给处理器。
  IOWorker ioWorker_;
  // 拥有监听套接字，接收新连接时使用前面构造的网络工作器。
  Listener listener_;

  // 向连接巡检协程传递停止请求，白名单任务另有取消机制。
  CancellationSource cancel_;
  // 保存巡检任务的完成信号，使停机时可等待协程退出。
  folly::SemiFuture<Void> future_;
  // Periodic access-control whitelist reload and rule-count reporting. Always
  // started so a hot-updated enable=true takes effect
  // without a restart. Declared last so its destructor stops the task before other
  // members die.
  // 最后声明的后台执行器会先析构，确保白名单任务退出后再销毁处理器。
  std::unique_ptr<BackgroundRunner> aclReloadRunner_;
};

}  // namespace hf3fs::net
