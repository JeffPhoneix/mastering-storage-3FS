#pragma once

#include <folly/logging/xlog.h>
#include <functional>
#include <memory>
#include <type_traits>
#include <variant>

#include "client/mgmtd/ICommonMgmtdClient.h"
#include "client/mgmtd/MgmtdClientForServer.h"
#include "common/app/NodeId.h"
#include "common/monitor/Recorder.h"
#include "common/net/Client.h"
#include "common/net/RequestOptions.h"
#include "common/serde/CallContext.h"
#include "common/serde/ClientContext.h"
#include "common/serde/ClientMockContext.h"
#include "common/serde/MessagePacket.h"
#include "common/utils/Address.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/SemaphoreGuard.h"
#include "common/utils/StatusCode.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Service.h"
#include "fbs/meta/Utils.h"
#include "fmt/core.h"
#include "meta/base/Concurrency.h"
#include "meta/store/Inode.h"

namespace hf3fs::meta::server {

// 将本机未负责的元数据请求转发一次，统一限制跨节点请求的并发量。
class Forward {
 public:
  // 把等待本地名额和远端调用的时间预算分开配置。
  struct Config : ConfigBase<Config> {
    // 决定转发详情是否以信息级别输出。
    CONFIG_HOT_UPDATED_ITEM(debug, true);
    // 只选目标节点为元数据服务发布的指定类型地址。
    CONFIG_HOT_UPDATED_ITEM(addr_type, net::Address::Type::RDMA);
    // 调用方未指定单次超时时采用此值。
    CONFIG_HOT_UPDATED_ITEM(timeout, 10_s);
    // Shared by all destinations and methods on this meta. Match the semaphore capacity.
    // 所有方法和目标共用本机上限，热更新时沿用同一个信号量。
    CONFIG_HOT_UPDATED_ITEM(max_concurrent_requests, 2048ul, [](size_t v) {
      // 拒绝零容量和超过信号量最大容量的配置。
      return v > 0 && v <= kMaxMetaConcurrency;
    });
    // 排队时间允许为零，仍可立即尝试领取空闲名额。
    CONFIG_HOT_UPDATED_ITEM(queue_timeout, 1_s, [](Duration v) { return v >= 0_s; });
  };

  // 借用服务持有的网络客户端，转发对象不负责关闭它。
  using NetClient = std::reference_wrapper<net::Client>;
  // 另一种上下文按目标编号查找，引用包装不延长映射的寿命。
  using MockClient = std::reference_wrapper<std::map<flat::NodeId, serde::ClientMockContext>>;

  // 绑定发起节点、调用通道和路由来源，同时订阅并发上限变化。
  Forward(const Config &config,
          flat::NodeId nodeId,
          std::variant<NetClient, MockClient> client,
          std::shared_ptr<::hf3fs::client::ICommonMgmtdClient> mgmtdClient)
      : config_(config),
        // 按当前配置开放名额，预留热更新可调到的最大容量。
        semaphore_(config.max_concurrent_requests(), kMaxMetaConcurrency),
        nodeId_(nodeId),
        client_(client),
        mgmtdClient_(mgmtdClient),
        // 回调捕获本对象，靠成员守卫在信号量销毁前解除注册。
        configGuard_(config_.addCallbackGuard([this] {
          // 每次配置通知重新读取转发总额度。
          auto target = config_.max_concurrent_requests();
          // 其他配置变化无需重新调整名额。
          if (target != semaphore_.getUsableTokens()) {
            // 缩容优先收回空闲名额，不足部分等在途请求归还。
            semaphore_.changeUsableTokens(target);
          }
        })) {
    // 零号无法作为有效的转发来源标记。
    XLOGF_IF(FATAL, !nodeId_, "invalide nodeId {}", nodeId_);
  }

  // 由元数据入口按请求和响应类型发起转发，返回最终业务结果。
  template <typename Req, typename Rsp>
  CoTryTask<Rsp> forward(flat::NodeId node, Req req, std::optional<Duration> timeout = std::nullopt) {
    // 移交请求前记录原用户，统计时间包含本地排队。
    OperationRecorder::Guard record(OperationRecorder::server(), "forward", req.user.uid);
    // 将请求所有权交给内部协程，转发标记只写入这份请求。
    auto result = co_await forwardImpl<Req, Rsp>(node, std::move(req), timeout);
    // 按转换后的最终状态结束统计，涵盖地址查询和排队失败。
    record.finish(result);
    // 交还入口决定直接应答还是像访问时间上报那样本地补做。
    co_return result;
  }

 private:
  friend class TestForwardConcurrency;

  // 只为显式支持的请求响应组合提供调用入口，主模板没有默认方法。
  template <typename Req, typename Rsp, typename Context>
  struct ForwardMethod {};

  // 同步请求按文件编号路由给负责长度批处理的节点。
  template <typename Context>
  struct ForwardMethod<SyncReq, SyncRsp, Context> {
    // 绑定所选上下文对应的同步调用。
    static constexpr auto rpcMethod = MetaSerde<>::sync<Context>;
  };

  // 关闭请求与同步请求按同一文件归属分发。
  template <typename Context>
  struct ForwardMethod<CloseReq, CloseRsp, Context> {
    // 使用关闭接口传递会话收尾信息。
    static constexpr auto rpcMethod = MetaSerde<>::close<Context>;
  };

  // 允许入口选中的属性修改请求转交对应节点。
  template <typename Context>
  struct ForwardMethod<SetAttrReq, SetAttrRsp, Context> {
    // 保持属性修改的请求和返回类型配对。
    static constexpr auto rpcMethod = MetaSerde<>::setAttr<Context>;
  };

  // 创建请求按入口选定的父节点归属转发。
  template <typename Context>
  struct ForwardMethod<CreateReq, CreateRsp, Context> {
    // 调用目标元数据服务的创建方法。
    static constexpr auto rpcMethod = MetaSerde<>::create<Context>;
  };

  // 访问时间上报已由入口按节点拆成子批次。
  template <typename Context>
  struct ForwardMethod<BatchUpdateAtimeReq, BatchUpdateAtimeRsp, Context> {
    // 对每个目标使用批量访问时间接口。
    static constexpr auto rpcMethod = MetaSerde<>::batchUpdateAtime<Context>;
  };

  // 在占用名额前校验目标和转发次数，并填入可信来源。
  template <typename Req>
  Result<Void> check(flat::NodeId node, Req &req) {
    // 空名单可能产生零号目标，此时没有可寻址的负责人。
    if (!node) {
      XLOGF(WARN, "request {}, unknown corresponding server, need retry", req);
      // 以转发失败交还调用方，不向无效节点发包。
      return makeError(MetaCode::kForwardFailed, "unknown corresponding server");
    }
    // 已带来源编号说明请求经过一次转发，继续转发可能形成环路。
    if (req.forward) {
      XLOGF_IF(INFO, config_.debug(), "request is forward from {}, can't forward again, req {}.", req.forward, req);
      // 拒绝第二跳，让上游重新选路或执行本地回退。
      return makeError(MetaCode::kForwardFailed, "double forward, retry");
    }
    // Carry the IP observed on this connection, not a client-supplied claim.
    // The receiver still logs its own socket peer independently.
    // 用本连接观察到的对端地址覆盖请求自报的客户端地址。
    req.clientIp = req.peerIp;
    // 写入发起转发的元数据节点，使接收方能识别已转发请求。
    req.forward = nodeId_;

    XLOGF_IF(INFO, config_.debug(), "forward req {} to {}", req, node);
    XLOGF_IF(DBG, !config_.debug(), "forward req {} to {}", req, node);
    // 本机负责的请求应直接入批，转给自身属于入口分流错误。
    XLOGF_IF(FATAL, nodeId_ == node, "forward to self, {} == {}", nodeId_, node);

    // 校验通过后才能进入全局转发队列。
    return Void{};
  }

  // 将分发器选出的节点编号解析为可供网络层切换的地址集合。
  CoTryTask<net::AddressList> getAddress(flat::NodeId node) {
    // 持有本轮管理路由快照，保证下方节点指针在提取地址期间有效。
    auto routing = mgmtdClient_->getRoutingInfo();
    // 路由尚未就绪时无法定位目标。
    if (!routing) {
      // 返回转发失败，交还上游决定后续动作。
      co_return makeError(MetaCode::kForwardFailed, "routing info not ready, need retry");
    }

    // 在当前快照中查找指定节点的服务信息。
    auto *nodeInfo = routing->raw()->getNode(node);
    // 分发名单中的节点可能尚未出现在本地管理路由中。
    if (!nodeInfo) {
      auto msg = fmt::format("req forward: routing info doesn't contains node {}", node);
      XLOG(WARN, msg);
      // 保留缺失节点编号，避免误发到其他负责人。
      co_return makeError(MetaCode::kForwardFailed, std::move(msg));
    }
    // 按服务名及传输类型过滤节点发布的地址。
    auto addrs = nodeInfo->extractAddresses("MetaSerde", config_.addr_type());
    // 节点存在也可能没有符合传输配置的服务端点。
    if (addrs.empty()) {
      auto msg =
          fmt::format("req forward: node {} doesn't have {} addr.", node, magic_enum::enum_name(config_.addr_type()));
      XLOG(WARN, msg);
      // 缺少匹配地址时停止转发，不自行切换传输类型。
      co_return makeError(MetaCode::kForwardFailed, std::move(msg));
    }
    // All addresses of the node; the net layer picks a healthy one and fails over.
    // 交给网络层在同一节点的多个地址之间选取和故障切换。
    co_return net::AddressList::from(addrs);
  }

  // 在一个名额的生命周期内完成寻址、调用和传输错误转换。
  template <typename Req, typename Rsp>
  CoTryTask<Rsp> forwardImpl(flat::NodeId node, Req req, std::optional<Duration> timeout = std::nullopt) {
    // 校验失败直接返回，不进入排队和发送阶段。
    CO_RETURN_ON_ERROR(check(node, req));

    // 守卫仅在成功获取名额后负责归还，后续早退同样释放。
    SemaphoreGuard permit(semaphore_);
    // 先立即尝试，名额耗尽时最多等待配置的排队时长。
    if (!co_await permit.coTryWaitFor(config_.queue_timeout())) {
      // 单独统计未发出请求就超时的次数。
      queueTimeouts_.addSample(1);
      // 此处超时只表示本地排队失败，目标尚未收到本次调用。
      co_return makeError(MetaCode::kForwardTimeout, "timed out waiting for meta forward concurrency permit");
    }

    // 每次转发独立构造网络请求选项。
    auto opts = net::UserRequestOptions();
    // 显式超时优先，访问时间子批次可使用自己的预算。
    opts.timeout = timeout.value_or(config_.timeout());
    // 将网络层发送重试参数设为三，不增加元数据转发跳数。
    opts.sendRetryTimes = 3;
    // 不覆盖网络客户端原有压缩设置。
    opts.compression = std::nullopt;

    // 先用内部错误占位，实际结果由所选调用通道写入。
    Result<Rsp> result = makeError(MetaCode::kFoundBug);
    // 网络通道需要先从管理路由解析服务地址。
    if (std::holds_alternative<NetClient>(client_)) {
      // 取得借用的客户端引用，多个请求复用同一客户端。
      auto &client = std::get<NetClient>(client_);
      // 寻址过程也占用本次转发名额。
      auto addr = co_await getAddress(node);
      // 路由失败原样返回，由守卫归还名额。
      CO_RETURN_ON_ERROR(addr);
      // 为本次目标地址集合构造序列化调用上下文。
      auto ctx = client.get().serdeCtx(*addr);
      // 等待类型匹配的远端调用结束，期间请求和选项均留在协程内。
      result = co_await ForwardMethod<Req, Rsp, serde::ClientContext>::rpcMethod(ctx, req, &opts, nullptr);
    } else {
      // 注入的上下文映射可直接按节点寻址。
      auto &client = std::get<MockClient>(client_);
      // 先检查目标是否存在，避免下标访问隐式创建上下文。
      if (!client.get().contains(node)) {
        // 找不到目标时与网络寻址失败使用相同错误类别。
        co_return makeError(MetaCode::kForwardFailed, fmt::format("{} not found", node));
      }
      // 借用已存在的目标上下文完成本次调用。
      auto &ctx = client.get()[node];
      // 沿用相同的方法映射和选项，结果进入统一错误处理。
      result = co_await ForwardMethod<Req, Rsp, serde::ClientMockContext>::rpcMethod(ctx, req, &opts, nullptr);
    }

    // 仅把属于远程调用类别的错误映射为转发超时。
    if (result.hasError() && StatusCode::typeOf(result.error().code()) == StatusCodeType::RPC) {
      XLOGF(ERR, "failed to forward req to {}, error {}", node, result.error());
      // 保留原始错误详情，该状态不能证明远端未执行请求。
      co_return makeError(MetaCode::kForwardTimeout,
                          fmt::format("failed to forward req to {}, error {}", node, result.error()));
    }

    // 业务错误只按调试开关记录，不改写其状态码。
    if (result.hasError()) {
      XLOGF_IF(INFO, config_.debug(), "forward req {} to {}, rsp {}", req, node, result.error());
    } else {
      // 成功时按调试开关记录具体响应。
      XLOGF_IF(INFO, config_.debug(), "forward req {} to {}, rsp {}", req, node, result.value());
    }

    // 原样返回业务结果，协程离开作用域后释放已取得的名额。
    co_return result;
  }

  // 统计所有转发实例在本地等待许可超时的次数。
  inline static monitor::CountRecorder queueTimeouts_{"meta_server.forward_queue_timeout"};

  // 借用外部配置，生命周期需覆盖热更新回调。
  const Config &config_;
  // 每个转发器用一组名额约束所有目标的在途调用。
  Semaphore semaphore_;
  // 保存本机编号，写入来源并检查是否错误地转给自身。
  flat::NodeId nodeId_;
  // 保存调用通道的引用包装，外部负责维持被引用对象存活。
  std::variant<NetClient, MockClient> client_;
  // 共享管理客户端以读取最新可用的节点路由。
  std::shared_ptr<::hf3fs::client::ICommonMgmtdClient> mgmtdClient_;
  // Unregister the callback before destroying the semaphore.
  // 最后声明以便最先析构，避免回调访问已销毁的信号量。
  std::unique_ptr<ConfigCallbackGuard> configGuard_;
};

}  // namespace hf3fs::meta::server
