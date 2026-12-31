// 三类同步覆写都通过 Result 保留失败状态，成功值类型由各自的声明决定。
#include "common/utils/Result.h"

// 重新展开服务清单时，类头可能仍指向接口定义。
#ifdef DEFINE_FBS_SERVICE
// 清除旧定义，避免重复声明同名接口。
#undef DEFINE_FBS_SERVICE
#endif

// 以 Ctx 参数化具体桩并公开 ContextType，按 name 继承对应的同步接口。
// 客户端别名指向全局 fbsns 下的同名 Client<Ctx>，显式构造函数把 ctx 移入客户端构造过程。
#define DEFINE_FBS_SERVICE(name, fbsns)                   \
  template <typename Ctx>                                 \
  class name##ServiceStub : public I##name##ServiceStub { \
   public:                                                \
    using ContextType = Ctx;                              \
    using name##Client = ::fbsns::name##Client<Ctx>;      \
                                                          \
    explicit name##ServiceStub(Ctx ctx)                   \
        : client_(std::move(ctx)) {}

// 生成具体类时需要替换接口使用的空类尾。
#ifdef FINISH_FBS_SERVICE
#undef FINISH_FBS_SERVICE
#endif

// 用类头的 name 对应的客户端类型声明私有值成员，构造后由该桩持有 client_。
#define FINISH_FBS_SERVICE(name, fbsns) \
 private:                               \
  name##Client client_;                 \
  }

// 上轮方法宏若仍产生纯虚声明，本轮就无法声明对应的具体覆写。
#ifdef DEFINE_FBS_SERVICE_METHOD
#undef DEFINE_FBS_SERVICE_METHOD
#endif

// name 在当前服务类内覆写同名方法，借用 flatns 下的请求并同步返回完整响应或错误。
#define DEFINE_FBS_SERVICE_METHOD(svc, name, reqtype, rsptype, flatns) \
  hf3fs::Result<flatns::rsptype> name(const flatns::reqtype &req) override

// 无业务返回值的同步方法需要与 ISyncStub 的 Void 签名保持一致。
#ifdef DEFINE_FBS_SERVICE_METHOD_VOID
#undef DEFINE_FBS_SERVICE_METHOD_VOID
#endif

// 即使清单带有 rsptype，调用方也只能从 Result<Void> 判断成败并读取错误。
#define DEFINE_FBS_SERVICE_METHOD_VOID(svc, name, reqtype, rsptype, flatns) \
  hf3fs::Result<Void> name(const flatns::reqtype &req) override

// 指定成功值类型的方法不能复用协程桩保留完整响应的规则。
#ifdef DEFINE_FBS_SERVICE_METHOD_RETURNS
#undef DEFINE_FBS_SERVICE_METHOD_RETURNS
#endif

// 用 rtype 匹配接口的成功值类型，如何从响应取得该值留给方法体，签名不展开 returns。
#define DEFINE_FBS_SERVICE_METHOD_RETURNS(svc, name, reqtype, rsptype, flatns, returns, rtype) \
  hf3fs::Result<rtype> name(const flatns::reqtype &req) override
