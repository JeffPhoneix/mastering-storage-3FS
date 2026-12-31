#pragma once

#include <algorithm>
#include <concepts>
#include <functional>
#include <string>
#include <unordered_map>

#include "common/serde/CallContext.h"
#include "common/serde/Echo.h"
#include "common/serde/Service.h"
#include "common/utils/ConstructLog.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"

namespace hf3fs::serde {

// 集中保存二进制分发表和 HTTP 路由，两种入口复用同一批服务对象。
class Services {
 public:
  // Result of a type-erased HTTP handler: the serialized Result<RspType> JSON, plus a
  // flag marking a dynamic-method access-control denial. The static Read/Write/Admin
  // denials are rejected with HTTP 403 in Processor::processHttpRequest before the
  // handler runs, but a Dynamic denial can only be decided inside the handler (it
  // needs the deserialized request) — the flag lets Processor send it as 403 too,
  // instead of a 200 that status-code-based automation would read as success.
  // 将 HTTP 响应内容与需要改变状态码的动态拒绝信号一起返回。
  struct HttpResult {
    // 正常结果和业务错误都编码为完整的 RPC JSON 对象。
    std::string body;
    // 默认沿普通响应路径发送，动态鉴权拒绝才显式置位。
    bool accessDenied = false;
  };

  // Type-erased HTTP handler: (serviceObj, CallContext&, jsonBody) -> HttpResult.
  // 用统一函数指针接收实现地址、请求上下文和借用的正文，具体类型由方法模板恢复。
  using HttpHandler = CoTryTask<HttpResult> (*)(void *obj, CallContext &ctx, std::string_view jsonBody);

  // 一条路径同时记录调用入口、实例寿命和鉴权所需的数字编号。
  struct HttpRoute {
    // 指向按方法实例化的 JSON 适配协程。
    HttpHandler handler = nullptr;
    // 调用时还原为对应实现类型，指针本身不管理对象。
    void *serviceObj = nullptr;
    // 别名共享指针持有控制块，即使其存储地址为空也维持实例寿命。
    std::shared_ptr<void *> alive;
    // Processor 用服务号从 TCP 表取得相同的权限规则。
    uint16_t serviceId = 0;
    // 由路径还原方法号，供静态和动态检查共同使用。
    uint16_t methodId = 0;
  };

  // 默认注册连接探测用的回显服务，使两种传输都能响应。
  Services() { addService(std::make_shared<echo::ServiceImpl>(), true); }

  // 接管实现实例，始终登记 TCP，isRDMA 为真时额外登记 RDMA。
  template <class Service>
  Result<Void> addService(std::shared_ptr<Service> &&obj, bool isRDMA) {
    // 用同一强引用为传输表和 HTTP 路由建立共享所有权。
    std::shared_ptr<Service> shared = std::move(obj);
    // 从槽零开始，布尔上界决定是否还要写槽一。
    for (auto i = 0u; i <= uint32_t(isRDMA); ++i) {
      // 按协议服务号选中当前传输表中的固定位置。
      auto &service = services_[i][Service::kServiceID];
      // 已登记的实例不能被后来的同号服务覆盖。
      if (UNLIKELY(service.object != nullptr)) {
        // 当场报告重复编号，此前循环写入的槽位不会在这里回滚。
        return makeError(StatusCode::kInvalidArg, fmt::format("redundant service id: {}", Service::kServiceID));
      }
      // 绑定按方法号查表的入口，编号空洞和越界都转入 invalidId。
      service.getter = &MethodExtractor<Service, CallContext, &CallContext::invalidId>::get;
      // 调用入口借此定位实际业务对象。
      service.object = shared.get();
      // 这里只共享所有权，别名指针存储空地址，调用时另取上面的 object。
      service.alive = std::shared_ptr<void *>(shared, nullptr);
      // 编译期检查该表达式能否默认构造服务并调用错误钩子。
      if constexpr (requires { Service{}.onError(Status::OK); }) {
        // 满足条件时让框架错误在回包前经过服务自定义转换。
        service.onError = &CallContext::customOnError<Service, &Service::onError>;
      }
      // Services with `kAccessControl = false` bypass the peer-IP whitelist entirely
      // (see CallContext::ServiceWrapper::accessControl).
      // 退出对端白名单只跳过 IP 检查，HTTP 入口仍按权限上限检查未分类服务。
      service.accessControl = !Service::kAccessControlDisabled;
      // Mount the method access table (admin / readonly / dynamic method id sets). A
      // declared-but-empty table still mounts the checker, so every method of such a
      // service defaults to Write.
      // 显式声明空表也安装分类器，使未列出的方法按写操作检查。
      if constexpr (Service::kAccessTablesDeclared) {
        // 每次按方法号查询协议中的三组静态编号。
        service.access = [](uint16_t id) -> MethodAccess {
          // 先匹配仅管理员可用的编号。
          if (std::find(Service::kAdminMethodIds.begin(), Service::kAdminMethodIds.end(), id) !=
              Service::kAdminMethodIds.end()) {
            // 让入口在解码前拦截权限不足的管理调用。
            return MethodAccess::Admin;
          }
          // 查找允许只读连接直接调用的方法。
          if (std::find(Service::kReadonlyMethodIds.begin(), Service::kReadonlyMethodIds.end(), id) !=
              Service::kReadonlyMethodIds.end()) {
            // 只读命中后无需再按请求内容分类。
            return MethodAccess::Read;
          }
          // 识别依赖参数才能确定读写或管理权限的方法。
          if (std::find(Service::kDynamicMethodIds.begin(), Service::kDynamicMethodIds.end(), id) !=
              Service::kDynamicMethodIds.end()) {
            // 将最终判定留给请求解码后的 checkDynamicRequest。
            return MethodAccess::Dynamic;
          }
          // 三表均未命中时按写处理，避免只读对端调用未分类操作。
          return MethodAccess::Write;  // default to write: rejected under read-only whitelist
        };
      }
      // Prefer the implementation checker so it can consult live service configuration.
      // Services without an override keep the protocol's static checker.
      // 优先探测实现成员，使检查器可以读取正在生效的服务配置。
      if constexpr (requires(Service &impl, uint16_t id, const void *req) { impl.dynamicAccess(id, req); }) {
        // 限定返回类型，避免把其他状态值当作权限类别。
        static_assert(
            requires(Service &impl, uint16_t id, const void *req) {
              { impl.dynamicAccess(id, req) } -> std::same_as<MethodAccess>;
            },
            "dynamicAccess must return MethodAccess");
        // 将具体实现方法适配成运行时表中统一的函数签名。
        service.dynamicAccess = [](void *obj, uint16_t id, const void *req) {
          // 从注册时保存的地址恢复实例并传入方法号和已解码请求。
          return static_cast<Service *>(obj)->dynamicAccess(id, req);
        };
      // 实现未覆盖时才尝试协议层的静态检查器。
      } else if constexpr (Service::kDynamicAccess != nullptr) {
        // 静态版本只需编号和参数，无需访问服务实例。
        service.dynamicAccess = [](void *, uint16_t id, const void *req) { return Service::kDynamicAccess(id, req); };
      }
    }

    // Register HTTP routes for this service.
    // 无论登记了几种传输都只生成一组路径，并为路由保留实例所有权。
    registerHttpRoutes<Service>(shared.get(), std::shared_ptr<void *>(shared, nullptr));

    // 登记完成后即可通过编号或路径查找服务。
    return Void{};
  }

  // 按连接类型选择整张表，未注册编号仍会得到默认拒绝方法的包装器。
  CallContext::ServiceWrapper &getServiceById(uint16_t idx, bool isRDMA) { return services_[isRDMA].at(idx); }

  // Look up an HTTP route by path (e.g. "/Echo/echo").
  // 按完整路径精确匹配，返回值借用注册表中的路由。
  const HttpRoute *findHttpRoute(std::string_view path) const {
    // 将请求路径视图转换为表的字符串键。
    auto it = httpRoutes_.find(std::string(path));
    // 未命中返回空指针，由 HTTP 入口负责回复未找到。
    return it != httpRoutes_.end() ? &it->second : nullptr;
  }

 private:
  // Instantiated per-method: type-erased HTTP handler that does JSON <-> struct conversion.
  // Returns the entire Result<RspType> serialized as JSON: {"value":{...}} or {"error":{...}}.
  // 在一个协程内完成特定方法的 JSON 解码、鉴权、业务调用和结果编码。
  template <class F>
  static CoTryTask<HttpResult> httpHandlerImpl(void *obj, CallContext &ctx, std::string_view jsonBody) {
    // 1. Deserialize JSON -> ReqType.
    // 请求对象保存在协程中，业务方法挂起时仍可借用。
    typename F::ReqType req;
    // 使用 RPC 的 JSON 规则解析正文，与后续响应编码模式一致。
    auto r = serde::fromJsonString(req, jsonBody, JsonMode::Rpc);
    // 解析失败走参数错误路径，既不鉴权请求内容也不执行业务。
    if (!r) {
      // Parser diagnostics can contain request data. Log the error type and size,
      // without the body or diagnostic message; rate limiting is per method.
      XLOGF_EVERY_MS(WARN,
                     1000,
                     "HTTP JSON deserialization failed: peer {}, path /{}/{}, body_size {}, error {}({})",
                     ctx.transport() ? ctx.transport()->describe() : ctx.peer(),
                     F::Object::kServiceName,
                     F::name,
                     jsonBody.size(),
                     StatusCode::toString(r.error().code()),
                     r.error().code());
      // 按目标方法的结果类型封装诊断，保留客户端预期的错误结构。
      Result<typename F::RspType> errResult =
          makeError(StatusCode::kInvalidArg, fmt::format("JSON deserialization failed: {}", r.error().describe()));
      // Processor 对解析错误也返回 HTTP 200，调用方须从 JSON 的 error 分支读取 kInvalidArg。
      co_return HttpResult{serde::toJsonString(errResult, JsonMode::Rpc)};
    }

    // 2. Request-level access control: same as the serde path, for Dynamic methods
    // called by non-admin peers (the HTTP path bypasses CallContext::call). The
    // denial is flagged so Processor sends it as HTTP 403 like the static checks.
    // HTTP 直接调用实现，必须在这里补上二进制分发模板中的动态权限检查。
    if (auto res = ctx.checkDynamicRequest(F::id, &req); !res) {
      // 保留只读限制和管理权限不足各自的错误码。
      Result<typename F::RspType> errResult = makeError(std::move(res.error()));
      // 同时通知外层使用 HTTP 403，避免调用者只看状态码而误判。
      co_return HttpResult{serde::toJsonString(errResult, JsonMode::Rpc), /*accessDenied=*/true};
    }

    // 3. Call the service method.
    // 用注册时绑定的方法描述恢复正确的服务类型。
    auto *svc = reinterpret_cast<typename F::Object *>(obj);
    // HTTP 直接等待成员协程，异常由 Processor 转成 500，正常返回的错误值仍交给下方编码。
    Result<typename F::RspType> result = co_await (svc->*F::method)(ctx, req);

    // 4. Serialize the entire Result<RspType> -> JSON.
    // 返回完整结果供 Processor 写 HTTP 响应，业务错误仍在 JSON 内。
    co_return HttpResult{serde::toJsonString(result, JsonMode::Rpc)};
  }

  // Register HTTP routes for all methods of a Service via compile-time reflection.
  // 按反射元组位置递归登记，每一步只构造一个方法的路由。
  template <class Service, size_t I = 0>
  void registerHttpRoutes(void *obj, std::shared_ptr<void *> alive) {
    // 读取已绑定实现成员的协议描述列表。
    using FieldInfoList = refl::Helper::FieldInfoList<Service>;
    // 到达元组末尾时停止实例化，避免越界取类型。
    if constexpr (I < std::tuple_size_v<FieldInfoList>) {
      // 当前条目决定请求类型、返回类型和目标成员。
      using F = std::tuple_element_t<I, FieldInfoList>;

      // 以协议名和方法名生成区分大小写的完整路径。
      std::string path = fmt::format("/{}/{}", Service::kServiceName, F::name);

      // 为当前方法组装可由统一 HTTP 入口调用的记录。
      HttpRoute route;
      // 固化方法类型，查找路径后无需再按方法号选择 JSON 解码器。
      route.handler = &httpHandlerImpl<F>;
      // 保存与该方法所属类型匹配的实例地址。
      route.serviceObj = obj;
      // 每个路由都共享服务控制块，递归时仍可继续分发引用。
      route.alive = alive;
      // 保留数字服务号以便 HTTP 侧构造调用上下文。
      route.serviceId = Service::kServiceID;
      // 记录协议编号，不能用元组位置替代稀疏的方法号。
      route.methodId = F::id;

      // 按路径插入，若同名路径已存在则保留先登记的条目。
      httpRoutes_.emplace(std::move(path), std::move(route));

      // 继续处理下一项，所有方法都绑定同一服务对象。
      registerHttpRoutes<Service, I + 1>(obj, alive);
    }
  }

  // 随注册表构造和销毁记录对象生命周期。
  ConstructLog<"serde::Services"> constructLog_;
  // 两张表覆盖全部十六位服务号，注册和请求查询在这里没有内部锁。
  std::vector<CallContext::ServiceWrapper> services_[2] = {
      // 下标零用于 TCP，HTTP 权限查询也复用这一张表。
      std::vector<CallContext::ServiceWrapper>{65536},
      // 下标一只登记允许经 RDMA 调用的服务。
      std::vector<CallContext::ServiceWrapper>{65536},
  };  // 0 for TCP, 1 for RDMA.

  // HTTP route table: "/ServiceName/MethodName" -> HttpRoute.
  // 路径表独立于传输编号表，查找方借用其中的处理器及实例。
  std::unordered_map<std::string, HttpRoute> httpRoutes_;
};

}  // namespace hf3fs::serde
