// 等待 CoTryTask 得到 Result，成功值由响应类型决定，业务错误由 Status 携带。
#include "common/utils/Coroutine.h"

// 四套桩宏共用同一组名称，每次包含都要重定义类头、类尾和三种方法签名。
#ifdef DEFINE_FBS_SERVICE
#undef DEFINE_FBS_SERVICE
#endif

// 用 name 拼出抽象桩类名，接口无需引用 fbsns 中的具体客户端。
// InterfaceType 让派生桩沿用接口类型，虚析构允许通过接口指针销毁派生对象。
#define DEFINE_FBS_SERVICE(name, fbsns)         \
  class I##name##ServiceStub {                  \
   public:                                      \
    using InterfaceType = I##name##ServiceStub; \
                                                \
    virtual ~I##name##ServiceStub() = default;

#ifdef FINISH_FBS_SERVICE
#undef FINISH_FBS_SERVICE
#endif

// 接口类到此结束，持有客户端的成员由具体桩声明。
#define FINISH_FBS_SERVICE(name, fbsns) }

#ifdef DEFINE_FBS_SERVICE_METHOD
#undef DEFINE_FBS_SERVICE_METHOD
#endif

// 在当前服务类中声明名为 name 的纯虚方法，flatns 同时限定请求和响应类型。
// req 只按常量引用传入，若实现挂起后仍读取它，调用方须让请求活到读取结束。
#define DEFINE_FBS_SERVICE_METHOD(svc, name, reqtype, rsptype, flatns) \
  virtual CoTryTask<flatns::rsptype> name(const flatns::reqtype &req) = 0

#ifdef DEFINE_FBS_SERVICE_METHOD_VOID
#undef DEFINE_FBS_SERVICE_METHOD_VOID
#endif

// VOID 仍沿用普通方法的 rsptype，CoTryTask 根据类型是否满足 is_void_v 决定是否改用 Void 占位。
#define DEFINE_FBS_SERVICE_METHOD_VOID(svc, name, reqtype, rsptype, flatns) \
  DEFINE_FBS_SERVICE_METHOD(svc, name, reqtype, rsptype, flatns)

#ifdef DEFINE_FBS_SERVICE_METHOD_RETURNS
#undef DEFINE_FBS_SERVICE_METHOD_RETURNS
#endif

// 保留清单参数 returns 和 rtype 的位置，等待方仍按原响应类型接收结果。
#define DEFINE_FBS_SERVICE_METHOD_RETURNS(svc, name, reqtype, rsptype, flatns, returns, rtype) \
  DEFINE_FBS_SERVICE_METHOD(svc, name, reqtype, rsptype, flatns)
