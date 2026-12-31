// 同步调用返回 Result，失败时由调用方读取其中的 Status。
#include "common/utils/Result.h"

// 同步与协程接口拼出的类名相同，在同一命名空间展开两者时须使用不同的服务名。
#ifdef DEFINE_FBS_SERVICE
#undef DEFINE_FBS_SERVICE
#endif

// name 决定接口类名，fbsns 留给具体桩定位客户端，接口本身不依赖上下文模板。
// 派生类继承 InterfaceType 别名，按该接口持有对象时可经虚析构释放具体桩。
#define DEFINE_FBS_SERVICE(name, fbsns)         \
  class I##name##ServiceStub {                  \
   public:                                      \
    using InterfaceType = I##name##ServiceStub; \
                                                \
    virtual ~I##name##ServiceStub() = default;

#ifdef FINISH_FBS_SERVICE
#undef FINISH_FBS_SERVICE
#endif

// 接口只收束纯虚方法声明，不为各个实现规定成员布局。
#define FINISH_FBS_SERVICE(name, fbsns) }

#ifdef DEFINE_FBS_SERVICE_METHOD
#undef DEFINE_FBS_SERVICE_METHOD
#endif

// 方法归属由外层类决定，签名只用 flatns 限定请求和响应类型，普通调用成功时返回完整响应。
#define DEFINE_FBS_SERVICE_METHOD(svc, name, reqtype, rsptype, flatns) \
  virtual hf3fs::Result<flatns::rsptype> name(const flatns::reqtype &req) = 0

#ifdef DEFINE_FBS_SERVICE_METHOD_VOID
#undef DEFINE_FBS_SERVICE_METHOD_VOID
#endif

// 调用方传入只读请求，成功只得到 Void 占位值，失败仍可取出错误状态。
#define DEFINE_FBS_SERVICE_METHOD_VOID(svc, name, reqtype, rsptype, flatns) \
  virtual hf3fs::Result<Void> name(const flatns::reqtype &req) = 0

#ifdef DEFINE_FBS_SERVICE_METHOD_RETURNS
#undef DEFINE_FBS_SERVICE_METHOD_RETURNS
#endif

// 成功值直接采用 rtype，flatns 只限定请求类型，声明处不求值 returns 或提取响应字段。
#define DEFINE_FBS_SERVICE_METHOD_RETURNS(svc, name, reqtype, rsptype, flatns, returns, rtype) \
  virtual hf3fs::Result<rtype> name(const flatns::reqtype &req) = 0
