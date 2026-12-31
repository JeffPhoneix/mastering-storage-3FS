#include "EcWorkerOperator.h"

#include "EcWorkerOperatorImpl.h"

namespace hf3fs::ec_worker::server {
// 服务端刷新初始路由并创建存储客户端后才构造操作对象。
EcWorkerOperator::EcWorkerOperator(EcWorkerServer &server, const EcWorkerConfig &config)
    // 实现构造时就调度扫描，此时服务端尚未注册回显服务或启动管理客户端的周期任务。
    : impl_(std::make_unique<EcWorkerOperatorImpl>(server, config)) {}

// 服务端在 beforeStop 等待停机协程后释放实现，此处只执行成员析构。
EcWorkerOperator::~EcWorkerOperator() = default;

// beforeStop 把此协程调度到处理线程池并同步等待，存储和管理客户端留到 afterStop 才关闭。
auto EcWorkerOperator::stop() -> CoTask<void> { co_await impl_->stop(); }

}  // namespace hf3fs::ec_worker::server
