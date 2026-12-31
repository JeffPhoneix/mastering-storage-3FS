// 同步调用返回 Result，失败时由调用方读取其中的 Status。
#include "common/utils/Result.h"

// 生成同步接口前检查是否已有同名的服务类头宏。
#ifdef DEFINE_FBS_SERVICE
// 去掉上一轮的类头定义，以便重新选择接口展开方式。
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

// 前一轮若生成具体桩，类尾还会附带私有客户端。
#ifdef FINISH_FBS_SERVICE
#undef FINISH_FBS_SERVICE
#endif

// 接口只收束纯虚方法声明，不为各个实现规定成员布局。
#define FINISH_FBS_SERVICE(name, fbsns) }

// 方法宏可能仍声明返回任务的协程接口。
#ifdef DEFINE_FBS_SERVICE_METHOD
#undef DEFINE_FBS_SERVICE_METHOD
#endif

// svc 已由外层类确定，name 指定纯虚方法，flatns 限定借入的请求和成功时返回的完整响应。
#define DEFINE_FBS_SERVICE_METHOD(svc, name, reqtype, rsptype, flatns) \
  virtual hf3fs::Result<flatns::rsptype> name(const flatns::reqtype &req) = 0

// 同步接口需要单独定义无返回数据的方法，不能沿用普通响应签名。
#ifdef DEFINE_FBS_SERVICE_METHOD_VOID
#undef DEFINE_FBS_SERVICE_METHOD_VOID
#endif

// 调用方传入只读请求，成功只得到 Void 占位值，失败仍可取出错误状态。
#define DEFINE_FBS_SERVICE_METHOD_VOID(svc, name, reqtype, rsptype, flatns) \
  virtual hf3fs::Result<Void> name(const flatns::reqtype &req) = 0

// 若上轮把 RETURNS 转给普通方法，先撤销该转发。
#ifdef DEFINE_FBS_SERVICE_METHOD_RETURNS
#undef DEFINE_FBS_SERVICE_METHOD_RETURNS
#endif

// 成功值直接采用 rtype，flatns 只限定请求类型，声明处不求值 returns 或提取响应字段。
#define DEFINE_FBS_SERVICE_METHOD_RETURNS(svc, name, reqtype, rsptype, flatns, returns, rtype) \
  virtual hf3fs::Result<rtype> name(const flatns::reqtype &req) = 0
