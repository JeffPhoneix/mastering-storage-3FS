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
  // 真实请求经该实现交给绑定目标地址的 ClientContext。
  using RealStub = StubImpl<serde::ClientContext>;
  // 这条模拟路径仍走序列化调用，目标是 ClientMockContext 自带的服务端。
  using MockStub = StubImpl<serde::ClientMockContext>;
  // 所有候选实现都要能通过真实桩公开的接口调用，元数据重试逻辑据此传递成员函数指针。
  using IStub = typename RealStub::InterfaceType;
  // 开启直接转发时按接口选择特化上下文，关闭时的 int 仅占位，不进入候选集合。
  using MockContext = std::conditional_t<SupportsStubStub, stubs::StubMockContext<IStub>, int>;
  // 元数据的转发实现每次调用都加载当前模拟桩，关闭时用 void 表示没有该实现。
  using StubStub = std::conditional_t<SupportsStubStub, StubImpl<MockContext>, void>;

  // 上下文类型决定实际调用路径，省略节点信息时沿用无管理服务的模拟节点标记。
  template <typename Ctx>
  SerdeStub(Ctx ctx, NodeId node = NodeId(0), std::string_view host = "mock")
      // 记录传入的节点编号，网络寻址仍使用上下文中的地址。
      : nodeId(node),
        // 复制主机名内容，使返回的桩不再依赖调用方字符串视图的寿命。
        hostname(host),
        // 在变体内直接构造与上下文匹配的桩，接管按值传入的上下文。
        stub_{std::in_place_type<StubImpl<Ctx>>, std::move(ctx)} {}

  // 让健康检查等调用可直接写成 stub->testRpc，沿用 get 返回的借用指针。
  IStub *operator->() { return get(); }

  // 元数据重试协程用该指针调用选定的接口方法，等待期间由 ServerNode 持有桩。
  IStub *get() {
    // 按引用访问当前实现并向上转换，调用方不能释放该指针或在包装对象销毁后继续使用。
    return std::visit([](auto &v) -> IStub * { return &v; }, stub_);
  }

 public:
  // 保存创建时的节点编号，未指定时为零，重试换节点由客户端另行决策。
  NodeId nodeId{0};
  // 自有字符串记录创建时的主机名，未传入时构造函数写入 mock。
  std::string hostname;

 private:
  // 编译期开关决定可存放的实现集合，运行时只持有构造时选中的一个桩。
  std::conditional_t<SupportsStubStub, std::variant<RealStub, MockStub, StubStub>, std::variant<RealStub, MockStub>>
      // 实现对象随包装对象一起存放，移动包装对象后应从新对象重新取得接口指针。
      stub_;
};

}  // namespace hf3fs::stubs
