#pragma once

#include <atomic>
#include <folly/IPAddressV4.h>
#include <map>

#include "common/net/ib/IBConnect.h"
#include "common/net/ib/IBDevice.h"
#include "common/net/ib/IBSocket.h"
#include "common/serde/CallContext.h"
#include "common/serde/Service.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/Semaphore.h"

namespace hf3fs::net {

// RDMA 监听器在所属服务组内按 TCP 类型注册编号 11 的握手服务。
SERDE_SERVICE(IBConnect, 11) {
  // Access control off (full bypass): query/connect run over the TCP control plane
  // where no GID IP is available yet, so they must succeed for ANY peer — otherwise a
  // GID-only whitelisted machine could never establish the RDMA connection. The RPCs
  // running over the established connection are still checked per request, with the
  // GID IP available for ip_mode matching.
  // 协商前还没有可供鉴权的对端 GID，业务请求另行检查访问权限。
  static constexpr bool kAccessControl = false;
  // 方法 1 返回活动端口快照，供客户端本地选路。
  SERDE_SERVICE_METHOD(query, 1, IBQueryReq, IBQueryRsp);
  // 方法 2 接收客户端 QP 参数并返回服务端接收路径信息。
  SERDE_SERVICE_METHOD(connect, 2, IBConnectReq, IBConnectRsp);
};

// 将握手协议的两个方法绑定到同一监听器的配置和接入额度。
class IBConnectService : public serde::ServiceWrapper<IBConnectService, IBConnect> {
 public:
  // 回调接管套接字，服务端无法从返回值判断监听器是否成功登记连接。
  using AcceptFn = std::function<void(std::unique_ptr<IBSocket>)>;

  // 监听器提供长期有效的配置引用、接管回调和动态超时读取函数。
  IBConnectService(const IBSocket::Config &config, AcceptFn accept, std::function<Duration()> acceptTimeout)
      // 引用原配置以便后续请求读取更新后的限制。
      : config_(config),
        // 保存监听器提供的所有权移交入口。
        accept_(std::move(accept)),
        // 保存读取函数，调用 IBSocket::accept 时才取本次等待首包的时长。
        acceptTimeout_(std::move(acceptTimeout)),
        // 计数从零开始，与接入的套接字共享到其析构。
        connectionCount_(std::make_shared<std::atomic<int64_t>>(0)),
        // 信号量容量上限为 4096，配置为零时请求直接绕过等待。
        acceptSem_(config_.max_concurrent_accepts() > 0 ? config_.max_concurrent_accepts() : 4096, 4096),
        // 注册配置变更回调，使在用服务也能调整握手并发数。
        configGuard_(config_.addCallbackGuard([this] {
          // 回调读取当前限制，已进入握手的请求按各自快照归还令牌。
          auto newMax = config_.max_concurrent_accepts();
          // 关闭限制时恢复内部容量，允许此前排队的请求继续。
          auto target = newMax > 0 ? newMax : 4096;
          // 比较的是配置容量，已被请求占用的令牌也计入其中。
          if (target != acceptSem_.getUsableTokens()) {
            // 缩容时先回收空闲令牌，差额由后续归还抵扣。
            acceptSem_.changeUsableTokens(target);
          }
        })) {}

  // 通过上下文校验 TCP 来源，空请求不限制查询范围。
  CoTryTask<IBQueryRsp> query(serde::CallContext &ctx, const IBQueryReq &req);
  // 成功表示已将接收就绪的套接字交给回调，服务端还需首次接收完成并转入 RTS 才能发布 READY。
  CoTryTask<IBConnectRsp> connect(serde::CallContext &ctx, const IBConnectReq &req);

  // 读取含预留名额的瞬时计数，不能用此读数代替原子预占。
  int64_t connectionCount() const { return connectionCount_->load(std::memory_order_relaxed); }

  // Test-only knobs for fault injection (no-op in NDEBUG builds, see IBConnect.cc).
  static std::atomic<uint64_t> &delayMs() {
    static std::atomic<uint64_t> delay{0};
    return delay;
  }

  static std::atomic<bool> &connectionLost() {
    static std::atomic<bool> val{false};
    return val;
  }

 private:
  // 允许套接字实现访问握手服务内部成员。
  friend class IBSocket;

  // 配置由外部持有，服务存续时需保持有效。
  const IBSocket::Config &config_;
  // 成功创建接收端后将唯一所有权交给监听器。
  AcceptFn accept_;
  // 提供每次接入等待客户端首包的超时长度。
  std::function<Duration()> acceptTimeout_;
  // 构造套接字前失败由服务回滚，移交后即使连接已失效也要等套接字析构才扣减。
  std::shared_ptr<std::atomic<int64_t>> connectionCount_;
  // 只限制同时执行的接入工作，令牌不随连接长期持有。
  Semaphore acceptSem_;
  // 最后声明使回调守卫先于信号量析构，撤销捕获本对象的回调。
  std::unique_ptr<ConfigCallbackGuard> configGuard_;
};

}  // namespace hf3fs::net