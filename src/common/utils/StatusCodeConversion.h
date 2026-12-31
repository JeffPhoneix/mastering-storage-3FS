#pragma once

#include "common/utils/Result.h"
#include "common/utils/Status.h"
#include "common/utils/StatusCodeDetails.h"

namespace hf3fs {

// 存储操作写回结果时在这里统一错误域，供后续重试、选路和调用方检查。
class StatusCodeConversion {
 public:
  // 裸状态入口只接收失败状态，未单列且不属于存储客户端的编号会被归为服务端错误。
  static Status convertToStorageClientCode(Status status);

  // 保留调用方持有的结果，成功值须能复制到返回对象。
  template <typename T>
  static Result<T> convertToStorageClientCode(const Result<T> &result) {
    // 先判断分支，防止把成功误送到只处理错误的状态重载。
    if (UNLIKELY(result.hasError())) {
      // 按值复制错误并换码，再以失败分支返回，成功值类型保持不变。
      return makeError(convertToStorageClientCode(result.error()));
    }

    // 原结果为只读引用，成功时复制整个结果。
    return result;
  }

  // 接收操作记录交出的结果，成功时可把值移动到返回对象。
  template <typename T>
  static Result<T> convertToStorageClientCode(Result<T> &&result) {
    // 即使参数是右值引用，具名变量上的 error 仍按左值取出。
    if (UNLIKELY(result.hasError())) {
      // 状态重载按值接收此错误，转换不会直接移走输入的载荷。
      return makeError(convertToStorageClientCode(result.error()));
    }

    // 成功路径显式移动结果，避免复制读写操作返回的数据。
    return std::move(result);
  }
};

}  // namespace hf3fs
