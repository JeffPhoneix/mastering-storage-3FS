// 三类同步覆写都通过 Result 保留失败状态，成功值类型由各自的声明决定。
#include "common/utils/Result.h"

// 生成具体桩前须先展开对应的同步接口，后续三种 override 签名都要与它匹配。
#ifdef DEFINE_FBS_SERVICE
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

#ifdef FINISH_FBS_SERVICE
#undef FINISH_FBS_SERVICE
#endif

// 类尾沿用类头的服务名选取客户端别名，client_ 随桩一起销毁。
#define FINISH_FBS_SERVICE(name, fbsns) \
 private:                               \
  name##Client client_;                 \
  }

#ifdef DEFINE_FBS_SERVICE_METHOD
#undef DEFINE_FBS_SERVICE_METHOD
#endif

// name 在当前服务类内覆写同名方法，借用 flatns 下的请求并同步返回完整响应或错误。
#define DEFINE_FBS_SERVICE_METHOD(svc, name, reqtype, rsptype, flatns) \
  hf3fs::Result<flatns::rsptype> name(const flatns::reqtype &req) override

#ifdef DEFINE_FBS_SERVICE_METHOD_VOID
#undef DEFINE_FBS_SERVICE_METHOD_VOID
#endif

// VOID 忽略清单中的 rsptype，成功时只返回 Void 占位值，失败时保留 Status。
#define DEFINE_FBS_SERVICE_METHOD_VOID(svc, name, reqtype, rsptype, flatns) \
  hf3fs::Result<Void> name(const flatns::reqtype &req) override

#ifdef DEFINE_FBS_SERVICE_METHOD_RETURNS
#undef DEFINE_FBS_SERVICE_METHOD_RETURNS
#endif

// 用 rtype 匹配接口的成功值类型，如何从响应取得该值留给方法体，签名不展开 returns。
#define DEFINE_FBS_SERVICE_METHOD_RETURNS(svc, name, reqtype, rsptype, flatns, returns, rtype) \
  hf3fs::Result<rtype> name(const flatns::reqtype &req) override
