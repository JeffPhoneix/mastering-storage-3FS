#pragma once

#include <folly/Synchronized.h>

#include "common/net/PeerInfo.h"
#include "ec_worker/service/EcWorkerConfig.h"
#include "fbs/ec_worker/SerdeService.h"

namespace hf3fs::ec_worker::server {
// 服务端提供后台线程池、节点身份和已初始化的客户端。
class EcWorkerServer;
// 将扫描与恢复所需的具体状态留在实现对象中。
struct EcWorkerOperatorImpl;
// 由服务端持有，负责让后台纠删任务随服务启动和停止。
class EcWorkerOperator {
 public:
  // 借用服务端及其服务配置，构造实现时即注册各轮扫描。
  EcWorkerOperator(EcWorkerServer &server, const EcWorkerConfig &config);
  // 由服务端先等待 stop，再销毁持有的实现对象。
  ~EcWorkerOperator();

// 按协议声明接收请求和对端信息的协程接口，结果类型由协议指定。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(Service, method, Method, Id, Req, Rsp) \
  auto method(const Req &req, const net::PeerInfo &peer) -> CoTryTask<Rsp>;

// 当前协议只声明 echo，实际回显由 EcWorkerService 直接完成。
#include "ec_worker/protocol/EcWorkerServiceDef.h"

// 结束本次协议展开，避免影响后续包含的服务定义。
#undef DEFINE_SERDE_SERVICE_METHOD_FULL

  // 调用方等待后台任务退出后才能释放实现及其借用的客户端。
  CoTask<void> stop();

 private:
  // 独占同一服务实例的扫描进度、执行器和重同步协调器。
  std::unique_ptr<EcWorkerOperatorImpl> impl_;
};
}  // namespace hf3fs::ec_worker::server