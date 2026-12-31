// 协程接口用 CoTryTask 把响应或错误交给等待任务的调用方。
#include "common/utils/Coroutine.h"

// 同一翻译单元可以切换展开方式，先检查前一轮是否定义了服务开头。
#ifdef DEFINE_FBS_SERVICE
// 移除旧类头，避免把具体桩的模板参数和客户端成员带入接口。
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

// 服务结尾必须与本轮的接口类头配套。
#ifdef FINISH_FBS_SERVICE
// 清除可能在类尾声明 client_ 的具体桩展开规则。
#undef FINISH_FBS_SERVICE
#endif

// 方法声明结束后只闭合接口类，类名已由开头确定。
#define FINISH_FBS_SERVICE(name, fbsns) }

// 同步接口和协程接口共用方法宏名，返回类型却不同。
#ifdef DEFINE_FBS_SERVICE_METHOD
// 撤销旧签名，使下方两种简写也采用协程契约。
#undef DEFINE_FBS_SERVICE_METHOD
#endif

// 在当前服务类中声明名为 name 的纯虚方法，flatns 同时限定请求和响应类型。
// req 只按常量引用传入，若实现挂起后仍读取它，调用方须让请求活到读取结束。
#define DEFINE_FBS_SERVICE_METHOD(svc, name, reqtype, rsptype, flatns) \
  virtual CoTryTask<flatns::rsptype> name(const flatns::reqtype &req) = 0

// 检查是否还留有同步桩直接返回 Result<Void> 的规则。
#ifdef DEFINE_FBS_SERVICE_METHOD_VOID
#undef DEFINE_FBS_SERVICE_METHOD_VOID
#endif

// 即使方法标为 VOID，协程签名仍以清单中的 rsptype 实例化 CoTryTask。
#define DEFINE_FBS_SERVICE_METHOD_VOID(svc, name, reqtype, rsptype, flatns) \
  DEFINE_FBS_SERVICE_METHOD(svc, name, reqtype, rsptype, flatns)

// 切换到协程接口时也要替换指定返回类型的变体。
#ifdef DEFINE_FBS_SERVICE_METHOD_RETURNS
#undef DEFINE_FBS_SERVICE_METHOD_RETURNS
#endif

// 保留清单参数 returns 和 rtype 的位置，等待方仍按原响应类型接收结果。
#define DEFINE_FBS_SERVICE_METHOD_RETURNS(svc, name, reqtype, rsptype, flatns, returns, rtype) \
  DEFINE_FBS_SERVICE_METHOD(svc, name, reqtype, rsptype, flatns)
