#pragma once

#include <string>
#include <variant>

#include "common/serde/ClientContext.h"
#include "common/serde/ClientMockContext.h"
#include "fbs/mgmtd/MgmtdTypes.h"

namespace hf3fs::stubs {
// 沿用管理服务路由表中的节点标识，便于把选中的节点信息随桩传递。
using flat::NodeId;

// 按服务接口提供特化入口，元数据特化在这里保存可替换模拟桩的共享持有者。
template <typename IStub>
struct StubMockContext {};

// 同一服务模板按上下文生成不同实现，只有显式开启第三种实现时才支持直接转发给模拟桩。
template <template <typename Ctx> typename StubImpl, bool SupportsStubStub = false>
class SerdeStub {
 public:
  // 元数据桩把每次调用的选项交给 MetaSerde，后者通过 ClientContext 向目标节点发包。
  using RealStub = StubImpl<serde::ClientContext>;
  // 这条模拟路径仍走序列化调用，目标是 ClientMockContext 自带的服务端。
  using MockStub = StubImpl<serde::ClientMockContext>;
  // 所有候选实现都要能通过真实桩公开的接口调用，元数据重试逻辑据此传递成员函数指针。
  using IStub = typename RealStub::InterfaceType;
  // 开启直接转发时按接口选择特化上下文，关闭时的 int 仅占位，不进入候选集合。
  using MockContext = std::conditional_t<SupportsStubStub, stubs::StubMockContext<IStub>, int>;
  // 元数据的转发实现每次调用都加载当前模拟桩，关闭时用 void 表示没有该实现。
  using StubStub = std::conditional_t<SupportsStubStub, StubImpl<MockContext>, void>;

  // 由上下文类型选定实现，节点编号和主机名只记录选点信息，不参与网络寻址。
  template <typename Ctx>
  SerdeStub(Ctx ctx, NodeId node = NodeId(0), std::string_view host = "mock")
      // 省略节点信息时沿用 getServerNode 无管理客户端分支的占位编号。
      : nodeId(node),
        // 复制主机名内容，使返回的桩不再依赖调用方字符串视图的寿命。
        hostname(host),
        // 在变体内直接构造与上下文匹配的桩，接管按值传入的上下文。
        stub_{std::in_place_type<StubImpl<Ctx>>, std::move(ctx)} {}

  // checkServers 通过此入口调用 testRpc，探测成功后从故障集合移除该节点。
  IStub *operator->() { return get(); }

  // retryImpl 每轮通过借用指针调用指定的成员函数，等待结果期间由 ServerNode 持有桩。
  IStub *get() {
    // 取变体内实际对象的接口地址，重选节点销毁旧 ServerNode 后该指针即失效。
    return std::visit([](auto &v) -> IStub * { return &v; }, stub_);
  }

 public:
  // 保存建桩时的节点编号，retryImpl 登记故障时另从 server->node.nodeId 取值。
  NodeId nodeId{0};
  // 未提供主机名时记录默认值 mock。
  std::string hostname;

 private:
  // 关闭直接转发时从候选类型中排除 StubStub，此时它是不能存入变体的 void。
  std::conditional_t<SupportsStubStub, std::variant<RealStub, MockStub, StubStub>, std::variant<RealStub, MockStub>>
      // 实现对象随包装对象一起存放，移动包装对象后应从新对象重新取得接口指针。
      stub_;
};

}  // namespace hf3fs::stubs
