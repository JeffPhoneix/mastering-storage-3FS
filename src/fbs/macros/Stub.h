// 覆写方法沿用接口的协程任务及其结果类型。
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"

// 展开具体桩前须已有对应的接口定义，重定义宏只影响随后展开的服务条目。
#ifdef DEFINE_FBS_SERVICE
#undef DEFINE_FBS_SERVICE
#endif

// 用 name 配对服务桩和基类，ContextType 对外暴露本次实例化的 Ctx。
// 从全局限定的 fbsns 选择同名 Client<Ctx>，构造时将按值接收的 ctx 移交给 client_。
#define DEFINE_FBS_SERVICE(name, fbsns)                   \
  template <typename Ctx>                                 \
  class name##ServiceStub : public I##name##ServiceStub { \
   public:                                                \
    using ContextType = Ctx;                              \
    using name##Client = ::fbsns::name##Client<Ctx>;      \
                                                          \
    explicit name##ServiceStub(Ctx ctx)                   \
        : client_(std::move(ctx)) {}

#ifdef FINISH_FBS_SERVICE
#undef FINISH_FBS_SERVICE
#endif

// 在方法之后按 name 选取类头定义的客户端别名，私有成员 client_ 随桩一起销毁。
#define FINISH_FBS_SERVICE(name, fbsns) \
 private:                               \
  name##Client client_;                 \
  }

#ifdef DEFINE_FBS_SERVICE_METHOD
#undef DEFINE_FBS_SERVICE_METHOD
#endif

// 在当前桩内用 override 核对 name、只读请求引用和响应任务是否与接口匹配。
// 宏只生成签名，若协程恢复后还要通过 this 访问 client_，桩本身必须保持存活。
#define DEFINE_FBS_SERVICE_METHOD(svc, name, reqtype, rsptype, flatns) \
  CoTryTask<flatns::rsptype> name(const flatns::reqtype &req) override

#ifdef DEFINE_FBS_SERVICE_METHOD_VOID
#undef DEFINE_FBS_SERVICE_METHOD_VOID
#endif

// 与 IStub 的 VOID 声明一致，任务仍携带 flatns 限定的 rsptype。
#define DEFINE_FBS_SERVICE_METHOD_VOID(svc, name, reqtype, rsptype, flatns) \
  DEFINE_FBS_SERVICE_METHOD(svc, name, reqtype, rsptype, flatns)

#ifdef DEFINE_FBS_SERVICE_METHOD_RETURNS
#undef DEFINE_FBS_SERVICE_METHOD_RETURNS
#endif

// 转发时省去 returns 和 rtype，保证覆写方法与基类都以完整响应作为任务结果。
#define DEFINE_FBS_SERVICE_METHOD_RETURNS(svc, name, reqtype, rsptype, flatns, returns, rtype) \
  DEFINE_FBS_SERVICE_METHOD(svc, name, reqtype, rsptype, flatns)
