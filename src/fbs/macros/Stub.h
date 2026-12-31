// 覆写方法沿用接口的协程任务及其结果类型。
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"

// 接口与实现共用服务清单时，类头宏可能还在生成抽象接口。
#ifdef DEFINE_FBS_SERVICE
// 撤销旧类头，接下来按上下文类型生成派生桩。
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

// 接口的结束宏只闭合类，具体桩还需要保存构造时初始化的客户端。
#ifdef FINISH_FBS_SERVICE
#undef FINISH_FBS_SERVICE
#endif

// 在方法之后按 name 选取类头定义的客户端别名，私有成员 client_ 随桩一起销毁。
#define FINISH_FBS_SERVICE(name, fbsns) \
 private:                               \
  name##Client client_;                 \
  }

// 切换到实现声明前检查同名宏是否仍在生成纯虚方法。
#ifdef DEFINE_FBS_SERVICE_METHOD
#undef DEFINE_FBS_SERVICE_METHOD
#endif

// 在当前桩内用 override 核对 name、只读请求引用和响应任务是否与接口匹配。
// 此处只给出签名，任务何时访问 req、何时返回响应或错误取决于方法体。
#define DEFINE_FBS_SERVICE_METHOD(svc, name, reqtype, rsptype, flatns) \
  CoTryTask<flatns::rsptype> name(const flatns::reqtype &req) override

// 同步桩的 VOID 规则会改变返回类型，不能直接用于协程覆写。
#ifdef DEFINE_FBS_SERVICE_METHOD_VOID
#undef DEFINE_FBS_SERVICE_METHOD_VOID
#endif

// 与 IStub 的 VOID 声明一致，任务仍携带 flatns 限定的 rsptype。
#define DEFINE_FBS_SERVICE_METHOD_VOID(svc, name, reqtype, rsptype, flatns) \
  DEFINE_FBS_SERVICE_METHOD(svc, name, reqtype, rsptype, flatns)

// 清除可能按 rtype 返回同步结果的旧规则。
#ifdef DEFINE_FBS_SERVICE_METHOD_RETURNS
#undef DEFINE_FBS_SERVICE_METHOD_RETURNS
#endif

// 转发时省去 returns 和 rtype，保证覆写方法与基类都以完整响应作为任务结果。
#define DEFINE_FBS_SERVICE_METHOD_RETURNS(svc, name, reqtype, rsptype, flatns, returns, rtype) \
  DEFINE_FBS_SERVICE_METHOD(svc, name, reqtype, rsptype, flatns)
