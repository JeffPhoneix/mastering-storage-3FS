#pragma once

#include <exception>
#include <unistd.h>
#include <utility>

#include "common/utils/Coroutine.h"

namespace hf3fs {

// 独占一个描述符的关闭责任，事件循环分别用它托管 epoll 和唤醒用的 eventfd。
class FdWrapper {
 public:
  // 以系统调用失败常用的负一表示空槽，描述符零仍可用。
  static constexpr int kInvalidFd = -1;

  // 直接接管传入的编号，不调用 dup，默认构造时无须清理。
  explicit FdWrapper(int fd = kInvalidFd)
      : fd_(fd) {}
  // 禁止复制构造，避免两个析构函数关闭同一编号。
  FdWrapper(const FdWrapper &) = delete;
  // 移动构造同时清空来源，来源退出作用域时不会再关闭该描述符。
  FdWrapper(FdWrapper &&o)
      : fd_(o.release()) {}
  // EventLoop 启动失败返回时成员仍持有已打开的描述符，直到重新赋值、显式关闭或析构。
  ~FdWrapper() { close(); }

  // convert to fd implicit.
  // 向 epoll_ctl 等系统调用借出整数编号，关闭责任仍留在包装对象中。
  operator int() const { return fd_; }
  // 只检查本地哨兵值，无法发现外部代码已关闭该编号。
  bool valid() const { return fd_ != kInvalidFd; }

  // get the ownership of other fd.
  // 禁止通过赋值复制关闭责任。
  FdWrapper &operator=(const FdWrapper &) = delete;
  // 先关闭再接管，若对自身做移动赋值，原描述符会被关闭且对象变空。
  FdWrapper &operator=(FdWrapper &&o) {
    // 覆盖成员前先关闭原编号，以免丢失清理入口。
    close();
    // 从来源取走编号，来源为空时目标也变为空。
    fd_ = o.release();
    return *this;
  }
  // 接管新打开的描述符，传入负一也会清理旧资源。
  FdWrapper &operator=(int fd) {
    // 先关闭旧值，因此传入的编号不能仍由当前对象持有。
    close();
    // 记录系统调用的返回值，调用方随后可用 valid 判断是否打开成功。
    fd_ = fd;
    return *this;
  }

  // 显式关闭后允许析构再次进入，接口不向调用方报告关闭错误。
  void close() {
    // 跳过默认构造、已关闭或已转移所有权的空槽。
    if (valid()) {
      // 只尝试一次系统关闭，不检查返回码。
      ::close(fd_);
      // 清空编号，避免析构时误关后来复用该编号的资源。
      fd_ = kInvalidFd;
    }
  }

  // release the ownership of current fd.
  // 交还原编号并置空成员，接收方负责后续关闭。
  int release() { return std::exchange(fd_, kInvalidFd); }

 private:
  // 保存当前拥有的编号，借用期间调用方需协调关闭与移动。
  int fd_ = kInvalidFd;
};

}  // namespace hf3fs

FMT_BEGIN_NAMESPACE

// 允许错误日志沿用整数格式打印描述符。
template <>
struct formatter<hf3fs::FdWrapper> : formatter<int> {
  // 格式化只读取编号，不改变资源归属。
  template <typename FormatContext>
  auto format(const hf3fs::FdWrapper &val, FormatContext &ctx) const {
    // 使用借出的整数值，空槽在日志中显示为负一。
    return formatter<int>::format(static_cast<int>(val), ctx);
  }
};

FMT_END_NAMESPACE
