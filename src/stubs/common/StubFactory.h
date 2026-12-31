#pragma once

#include <functional>

#include "common/serde/ClientContext.h"
#include "common/utils/RobinHood.h"
#include "stubs/common/Stub.h"

namespace hf3fs::stubs {

// MetaClientImpl 在选点后按值取得桩，retryImpl 保留当前 ServerNode 时会复用其中的桩。
template <template <typename Ctx> typename StubImpl, bool SupportsStubStub = false>
class SerdeStubFactory {
 public:
  // 工厂和返回的包装对象共用同一开关，确保工厂选出的实现能放进桩的变体。
  using Stub = stubs::SerdeStub<StubImpl, SupportsStubStub>;
  // 使用内置客户端和服务端完成模拟 RPC 的具体桩类型。
  using MockStub = typename Stub::MockStub;
  // 调用方通过这个共同接口指定要执行的方法，无需判断工厂当前保存哪种上下文。
  using IStub = typename Stub::IStub;
  // 直接转发所需的上下文由服务接口特化提供，关闭转发时仅保留占位类型。
  using MockContext = typename Stub::MockContext;
  // 暴露直接调用模拟对象的实现类型，未启用时该别名为 void。
  using StubStub = typename Stub::StubStub;

  // The creator receives all equivalent addresses of the target server; the net
  // layer picks a healthy one and fails over between them (see net::AddressList).
  // 同一节点的多个地址交给 IOWorker 选连接，跨节点重选由 MetaClientImpl::retryImpl 决定。
  using SerdeContextCreator = std::function<serde::ClientContext(net::AddressList)>;
  // 真实元数据客户端注入调用 net::Client::serdeCtx 的回调。
  explicit SerdeStubFactory(SerdeContextCreator creator)
      // 前台选点和后台探测可并发调用创建器，回调借用的网络客户端由 MetaClientImpl::netClient_ 持有。
      : ctx_(std::move(creator)) {}
  // 单个模拟上下文让所有请求都访问同一套内置服务。
  explicit SerdeStubFactory(serde::ClientMockContext context)
      // 工厂保留上下文，之后复制给桩时共享内部 ServerPack。
      : ctx_(std::move(context)) {}
  // 需要按目标区分模拟服务时，以单个网络地址作为上下文表的键。
  explicit SerdeStubFactory(robin_hood::unordered_map<net::Address, serde::ClientMockContext> contextMap)
      // 接管整张表，后续创建桩只复制选中的上下文。
      : ctx_(std::move(contextMap)) {}
  // 只有启用直接转发时，变体才可接收服务专用的模拟上下文。
  explicit SerdeStubFactory(MockContext ctx)
      // 元数据特化把共享持有者随上下文移入工厂，供后续桩共享。
      : ctx_(std::move(ctx)) {}

  // getServerNode 选点失败会在建桩前返回，checkServers 则直接为故障节点建桩以绕过选点时的避让。
  Stub create(net::AddressList addrs, NodeId node = NodeId(0), std::string_view host = "mock") {
    // 访问器按上下文来源决定使用哪些目标参数。
    struct MakeStub {
      // 每次 create 独立保存目标参数，前台请求和后台探测各用自己的访问器。
      MakeStub(net::AddressList addrs, NodeId node, std::string_view host)
          // 真实路径使用全集，模拟表路径只取首项。
          : addrs_(std::move(addrs)),
            // 节点编号与地址分开传递，同一节点可以对应多个网卡地址。
            node_(node),
            // 接收主机名的桩会在构造时复制字符串。
            host_(host) {}
      // 创建器调用 net::Client::serdeCtx 时按 force_use_tcp 配置转换地址，实际取连接留到发起 RPC 时。
      Stub operator()(SerdeContextCreator &creator) { return Stub(creator(addrs_), node_, host_); }
      // 固定模拟服务忽略选点参数，桩使用默认编号零和主机名 mock。
      Stub operator()(serde::ClientMockContext &ctx) { return Stub(ctx); }
      // 调用方应预置首地址对应的模拟服务，并避免与改表操作并发访问。
      Stub operator()(robin_hood::unordered_map<net::Address, serde::ClientMockContext> &map) {
        // Mock contexts are keyed by a single address: use the preferred one.
        // 空列表以无效地址查表，缺键时下标操作会插入未绑定服务的默认上下文，后续调用无法取得客户端。
        return Stub(map[addrs_.front()], node_, host_);
      }
      // 该重载只在工厂变体包含服务专用上下文时才会被访问。
      Stub operator()(MockContext &ctx) {
        // 编译期判断避免把关闭功能时的占位类型当作真实上下文。
        if constexpr (SupportsStubStub) {
          // 复制转发上下文并使用默认节点信息，实际调用目标由共享持有者提供。
          return Stub(ctx);
        } else {
          // 关闭时变体没有这一候选项，正常分派不会调用此重载来创建空桩。
          return Stub{};
        }
      }

     private:
      // AddressList 已过滤无效地址并排序去重，首项未必是调用方最先提供的地址。
      net::AddressList addrs_;
      // 真实路径和按地址查表的路径都会把该编号写入返回的桩。
      NodeId node_;
      // 主机名只需借用到本次同步分派结束。
      std::string_view host_;
    };

    // 同步执行当前来源对应的一个重载，保留工厂中的上下文来源供下次创建使用。
    return std::visit(MakeStub(std::move(addrs), node, host), ctx_);
  }

 private:
  // 两种配置都支持真实创建器、固定模拟服务和地址表，开启转发才额外存放专用上下文。
  std::conditional_t<SupportsStubStub,
                     std::variant<SerdeContextCreator,
                                  serde::ClientMockContext,
                                  robin_hood::unordered_map<net::Address, serde::ClientMockContext>,
                                  MockContext>,
                     std::variant<SerdeContextCreator,
                                  serde::ClientMockContext,
                                  robin_hood::unordered_map<net::Address, serde::ClientMockContext>>>
      // 构造时选定一个来源，创建桩时按引用访问，地址表缺键时的插入会保留在工厂内。
      ctx_;
};

}  // namespace hf3fs::stubs
