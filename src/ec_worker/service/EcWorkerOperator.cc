#include "EcWorkerOperator.h"

#include "EcWorkerOperatorImpl.h"

namespace hf3fs::ec_worker::server {
// 服务端刷新初始路由并创建存储客户端后才构造操作对象。
EcWorkerOperator::EcWorkerOperator(EcWorkerServer &server, const EcWorkerConfig &config)
    // 将服务端与配置引用交给唯一的实现实例，后台扫描从这里开始注册。
    : impl_(std::make_unique<EcWorkerOperatorImpl>(server, config)) {}

// 服务端在 beforeStop 等待停机协程后释放实现，此处只执行成员析构。
EcWorkerOperator::~EcWorkerOperator() = default;

// 将实际停机等待传递给服务端，使其能在后台任务退出后再关闭客户端。
auto EcWorkerOperator::stop() -> CoTask<void> { co_await impl_->stop(); }

}  // namespace hf3fs::ec_worker::server
