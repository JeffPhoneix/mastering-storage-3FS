#include "storage/service/StorageServer.h"

#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/WithCancellation.h>
#include <folly/logging/xlog.h>
#include <sys/prctl.h>

#include "client/mgmtd/IMgmtdClientForServer.h"
#include "common/kv/mem/MemKVEngine.h"
#include "common/utils/Result.h"
#include "core/service/CoreService.h"
#include "storage/service/ReliableForwarding.h"
#include "storage/service/StorageService.h"
#include "stubs/common/RealStubFactory.h"
#include "stubs/mgmtd/MgmtdServiceStub.h"

namespace hf3fs::storage {

// 从同一份服务配置分别装配网络基类和存储组件。
StorageServer::StorageServer(const Components::Config &config)
    // 基类只读取监听组及线程池等网络设置。
    : net::Server(config.base()),
      // 组件保留完整配置引用，供后续启动和热更新读取。
      components_(config) {}

// 析构时仍可调用派生类钩子，先停止网络服务再销毁组件。
StorageServer::~StorageServer() {
  // 基类只让首次调用者执行清理，重复调用会直接返回，不等待另一调用者完成。
  stopAndJoin();
  XLOGF(INFO, "Destructor StorageServer");
}

// 在监听组启动前接好请求分派和管理回调，任一步失败都中止本次启动。
Result<Void> StorageServer::beforeStart() {
  // 严格按服务名注册存储接口，找不到匹配组时返回错误，禁止回落到首组。
  RETURN_AND_LOG_ON_ERROR(addSerdeService(std::make_unique<StorageService>(components_.storageOperator), true));
  // 为两种核心服务提供相同的配置管理鉴权入口，回调借用当前服务。
  auto validate = [this](uint32_t peerIP, const flat::UserInfo &user, Duration budget) {
    // 每次验证时取得管理客户端，转交连接来源、用户信息和剩余预算。
    return core::validateConfigAdmin(components_.mgmtdClient.load(), peerIP, user, budget);
  };
  // 应用对象可用时由新版核心服务管理配置及状态。
  if (appInfo().app) {
    // 组件持有共享引用，后续管理端监听器可据此建立弱引用。
    components_.coreService = std::make_shared<core::NewCoreService>(appInfo().app, validate);
    // 首个匹配组与组件共享服务对象，未列出核心服务时回落到首组。
    RETURN_AND_LOG_ON_ERROR(addSerdeService(components_.coreService));
  } else {
    // 缺少应用对象时使用旧版核心服务，未指定核心服务组时允许注册到首组。
    RETURN_AND_LOG_ON_ERROR(addSerdeService(std::make_unique<core::CoreService>(validate)));
  }
  // 将协议服务名转成与监听组名称集合一致的键。
  const std::string serviceName{StorageService::kServiceName};
  // 按注册时的顺序寻找首个承载存储协议的组。
  for (const auto &group : groups()) {
    // 跳过未声明存储服务的组，避免改写其调度策略。
    if (!group->serviceNameList().contains(serviceName)) {
      continue;
    }
    // 用组在列表中的位置判断是否还需为首组单独安装选择器。
    const bool primary = group == groups().front();
    // 把首组判断按值保留给逐包调用的处理器，组件仍由服务持有。
    group->setCoroutinesPoolGetter([this, primary](const serde::MessagePacket<> &packet) {
      // 先核对服务号，避免其他协议的同号方法被当作存储操作。
      if (packet.serviceId == StorageSerde<>::kServiceID) {
        // 选中池后由池限制容量，拒收时处理器不会改投通用执行器。
        return &components_.getCoroutinesPool(packet.methodId);
      }
      // 首组的其他协议使用默认池，非首组返回空指针以沿用处理器自身调度。
      return primary ? &components_.defaultPool : nullptr;
    });
    // 存储组不在首位时，还要覆盖首组的通用请求调度。
    if (!primary) {
      // 首组此时无需按存储方法分流，所有请求共用默认池。
      groups().front()->setCoroutinesPoolGetter([this](const auto &) { return &components_.defaultPool; });
    }
    // 服务只注册到首个匹配组，其余同名组不再安装选择器。
    break;
  }

  // 使用基类补全的服务地址和线程池启动组件，失败时基类不会继续启动监听组。
  RETURN_AND_LOG_ON_ERROR(components_.start(appInfo(), tpg()));
  // 服务和组件均已就绪，允许基类逐组启动。
  return Void{};
}

// 监听组启动成功后设置便于按节点定位的线程名。
Result<Void> StorageServer::afterStart() {
  // NOTE: the process name (/proc/self/comm) is limited to 15 characters by the kernel,
  // so use a short prefix to leave room for the node id.
  // 使用节点号的底层数值拼出短名称。
  auto name = fmt::format("storage_{}", appInfo().nodeId.toUnderType());
  // 只修改调用线程的名称，此处未将系统调用失败转为启动失败。
  prctl(PR_SET_NAME, name.c_str());
  XLOGF(INFO, "Set process name to {}", name);
  // 命名结果不影响服务启动的返回状态。
  return Void{};
}

// 先撤回按用户排队的请求并通知重试路径退出，随后基类才逐组停机。
Result<Void> StorageServer::beforeStop() {
  // 启用 UID 调度时在锁内摘出等待项，解锁后回调拒绝，已获执行名额的请求自行收尾。
  components_.readPool.stopKeyedAdmission();
  // 客户端写入和副本更新共用同一处准入开关。
  components_.writePool.stopKeyedAdmission();
  // 阻止同步扫描等请求继续进入按键队列。
  components_.syncPool.stopKeyedAdmission();
  // 默认池也只关闭按 UID 排队的入口，普通队列和无键请求仍可入队。
  components_.defaultPool.stopKeyedAdmission();
  // 让远程读入口及其取消检查观察到停机标志。
  components_.remoteReader.beforeStop();
  // 让走去重路径的更新在查缓存前拒绝新请求，显式跳过去重的分支不经过该检查。
  components_.reliableUpdate.beforeStop();
  // 通知后继转发的重试及退避循环结束等待。
  components_.reliableForwarding.beforeStop();
  // 空路径表示因停机将所有本地目标置为离线，不将其标为磁盘故障。
  components_.targetMap.offlineTargets(Path{});
  // 启动可能在创建管理客户端前失败，只有取到共享引用才发送心跳。
  if (auto mgmtd = components_.mgmtdClient.load()) {
    // 等待心跳调用返回但忽略结果，组件收尾时还会强制构造离线载荷再报一次。
    folly::coro::blockingWait(mgmtd->heartbeat());
  }
  XLOGF(INFO, "offline all targets because of stop");
  // 离线上报结果不会阻止基类继续停止服务组。
  return Void{};
}

// 网络组退出后集中清理组件，此时基类还未关闭公共线程池。
Result<Void> StorageServer::afterStop() {
  // 将处理线程池传给缓冲池清理路径，并传回组件停机错误。
  RETURN_AND_LOG_ON_ERROR(components_.stopAndJoin(tpg().procThreadPool()));
  // 组件收尾后基类可继续关闭共享和独立线程池。
  return Void{};
}

// 需要复用外部客户端时才走此重载，常规两阶段启动直接调用基类的单参数入口。
hf3fs::Result<Void> StorageServer::start(const flat::AppInfo &info,
                                         std::unique_ptr<::hf3fs::net::Client> client,
                                         std::shared_ptr<::hf3fs::client::IMgmtdClientForServer> mgmtdClient) {
  // 转移网络客户端的唯一所有权，停机时由组件停止并释放。
  components_.netClient = std::move(client);
  // 管理客户端保留共享所有权，后续鉴权和路由回调可原子取用。
  components_.mgmtdClient = mgmtdClient;
  // 由基类填充服务组信息并依次调用启动钩子，直接返回其结果。
  return net::Server::start(info);
}

}  // namespace hf3fs::storage
