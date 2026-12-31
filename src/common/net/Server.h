#pragma once

#include <algorithm>
#include <folly/Random.h>
#include <folly/experimental/coro/Invoke.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <vector>

#include "common/app/AppInfo.h"
#include "common/net/ServiceGroup.h"
#include "common/net/ThreadPoolGroup.h"
#include "common/serde/ClientContext.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Result.h"

namespace hf3fs::net {

// 统一管理服务组的监听、业务注册、线程池归属和停机顺序。
class Server {
 public:
  // 为服务器类型提供固定名称，区别于组内的 RPC 服务名。
  static constexpr auto kName = "Server";

  // 将两套执行资源的配置与各组的网络配置分开保存。
  struct Config : public ConfigBase<Config> {
    // 未要求独立资源的服务组共用主线程池组。
    CONFIG_OBJ(thread_pool, ThreadPoolGroup::Config);
    // 所有选择独立资源的服务组共享第二套线程池。
    CONFIG_OBJ(independent_thread_pool, ThreadPoolGroup::Config);
    // 组配置的顺序决定同名服务首次匹配的位置和默认组。
    CONFIG_OBJ_ARRAY(groups, ServiceGroup::Config, 4);
  };

  // 按配置创建服务组，调用者须让配置在服务器存活期间保持有效。
  Server(const Config &config);
  // 析构时兜底停机，派生类需要自己的停机钩子时应在派生对象仍有效时调用。
  virtual ~Server() { stopAndJoin(); }

  // get service groups.
  // 派生服务器通过组列表安装按服务或方法选池的回调。
  auto &groups() { return groups_; }
  // 只读访问组列表，保留构造时的配置顺序。
  auto &groups() const { return groups_; }

  // 管理服务用此工厂创建出站上下文，工厂和上下文都依赖服务器存活，且须有首组可用。
  auto serdeCtxCreator() {
    // 每次构造上下文时由调用方传入目标地址集合。
    return [this](AddressList addrs) {
      // 上下文借用首组工作器和选项槽，每次调用才从槽中复制默认选项。
      return serde::ClientContext(groups_.front()->ioWorker(), std::move(addrs), options_);
    };
  }

  // add service into group.
  // 接收独占所有权的服务实现，统一交给共享指针版本选择服务组。
  template <class Service>
  Result<Void> addSerdeService(std::unique_ptr<Service> obj, bool strict = false) {
    // 转为共享所有权，让注册表能在调用者退出后继续持有服务。
    return addSerdeService(std::shared_ptr<Service>(std::move(obj)), strict);
  }

  // 按协议声明的服务名选择首个匹配组，严格模式要求显式匹配。
  template <class Service>
  Result<Void> addSerdeService(std::shared_ptr<Service> obj, bool strict = false) {
    // 按配置顺序查找，名称即使出现在多组也只注册一次。
    for (auto &group : groups_) {
      // 用协议的静态服务名匹配组内配置的服务集合。
      if (group->serviceNameList().contains(std::string{Service::kServiceName})) {
        // 直接返回注册结果，重复服务编号等错误不会触发跨组重试。
        return group->addSerdeService(std::move(obj));
      }
    }
    // 严格注册时缺失服务名意味着本次启动配置不满足业务要求。
    if (strict) {
      // 将名称不匹配与组内注册失败区分开来。
      return makeError(RPCCode::kInvalidServiceName);
    }
    // 非严格注册依赖首组存在，未列名的服务也可以在该组提供。
    return groups_.front()->addSerdeService(std::move(obj));
  }

  // setup the server.
  // 为各组创建监听套接字并取得实际端口，接收循环随后由 start 启动。
  Result<Void> setup();

  // start the server.
  // 用调用方提供的应用信息和实际组地址执行启动钩子及分组启动。
  Result<Void> start(const flat::AppInfo &info = {});

  // stop the server.
  // 首次调用负责停止各组并等待线程池退出，重复调用直接返回。
  void stopAndJoin();

  // set processor frozen.
  // 逐组冻结或解冻配置类型对应的二进制请求，不影响 HTTP 请求和本地等待的应答。
  void setFrozen(bool frozen = true);

  // get the primary thread pool group.
  // 供派生类在启动或关闭业务组件时使用主线程池组。
  auto &tpg() { return tpg_; }

  // get the app info.
  // 启动钩子可从这里取得已填入服务组地址的应用信息。
  const auto &appInfo() const { return appInfo_; }

  // describe the server.
  // 将每组声明的服务与监听地址汇总为可读文本。
  std::string describe() const;

  // 按组生成服务名和地址的快照，供应用信息对外描述服务入口。
  std::vector<flat::ServiceGroupInfo> getServiceGroupInfos() const;

 protected:
  // call it before start.
  // 在任何组开始接收前注册业务服务，返回错误会中断启动。
  virtual Result<Void> beforeStart() { return Void{}; }

  // call it after start.
  // 所有组都启动后才执行，错误原样返回给启动方。
  virtual Result<Void> afterStart() { return Void{}; }

  // call it before stop.
  // 在停止监听前给业务组件关闭准入或通知下线的机会。
  virtual Result<Void> beforeStop() { return Void{}; }

  // call it after stop.
  // 在各组停止后清理仍需线程池支持的业务组件。
  virtual Result<Void> afterStop() { return Void{}; }

 private:
  // 记录服务器对象的构造与销毁，便于区分实例。
  ConstructLog<"net::Server"> constructLog_;
  // 借用外部配置，各服务组还会引用其中的子配置。
  const Config &config_;
  // 主线程池组由服务器持有，存活时间覆盖引用它的服务组。
  ThreadPoolGroup tpg_;
  // 单独持有另一套执行资源，避免独立组占用主组线程。
  ThreadPoolGroup independentTpg_;
  // 按配置顺序独占各组，首项还承担缺省服务注册和出站调用。
  std::vector<std::unique_ptr<ServiceGroup>> groups_;
  // 保存启动时复制的节点信息和本次实际监听入口。
  flat::AppInfo appInfo_;
  // 首次停机者置位，标志只表示已进入停机流程。
  std::atomic_flag stopped_;
  // 工厂创建的客户端上下文从这里加载共享的只读请求选项。
  folly::atomic_shared_ptr<const CoreRequestOptions> options_{std::make_shared<CoreRequestOptions>()};
};

}  // namespace hf3fs::net
