#pragma once

#include <folly/io/async/Request.h>
namespace hf3fs {

// 将请求来源和取消判定随 Folly 请求上下文传到下层，存储客户端可在发送前查询。
class RequestInfo : public folly::RequestData {
 public:
  // 各来源共用同一键名，使 FUSE 请求和后台任务都能被通用客户端识别。
  static constexpr const char *kTokenName = "hf3fs::RequestInfo";
  // 安装上下文守卫和查询请求信息时使用同一个令牌。
  static folly::RequestToken const &token() {
    // 首次访问时根据约定名称构造令牌，后续查询直接复用。
    static folly::RequestToken const token(kTokenName);
    // 返回静态对象的引用，调用方无需管理令牌寿命。
    return token;
  }

  // 返回借用指针，除上下文外还须保证实现引用的对象存活，例如 FUSE 请求回复后就不能再查询它。
  static inline RequestInfo *get() {
    // 按令牌找到数据后校验动态类型，未安装或类型不匹配时返回空指针。
    return dynamic_cast<RequestInfo *>(folly::RequestContext::get()->getContextData(token()));
  }

  // 上下文切换时无需执行进入或退出回调，取消状态由消费者主动查询。
  bool hasCallback() override { return false; }

  // 提供取消日志中的来源标识，例如 FUSE 实现会给出发起进程号。
  virtual std::string describe() const = 0;
  // 存储客户端发包前、元数据客户端截断文件的每轮删除前都会检查，取消不会回滚已完成的删除。
  // FUSE 仅在启用中断时检查内核请求，FileHelper 还可叠加本地截止时间和父请求的取消状态。
  virtual bool canceled() const = 0;
};

}  // namespace hf3fs