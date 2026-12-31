#pragma once

#include "common/utils/Result.h"
#include "common/utils/Status.h"
#include "common/utils/StatusCodeDetails.h"

namespace hf3fs {

// OpBase::setResult 按响应类型转换 statusCode、lengthInfo 或整个 Result，保留已处理块数等其他字段。
class StatusCodeConversion {
 public:
  // 调用方须先确认失败，直接传 Status::OK 会得到 kServerError，成功值应走 Result 重载。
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
    // 先区分有效分支，只有成功路径会移动整个结果。
    if (UNLIKELY(result.hasError())) {
      // 具名的 result 是左值，按值传给状态重载时仍复制错误记录及其中的载荷。
      return makeError(convertToStorageClientCode(result.error()));
    }

    // 成功路径显式移动结果，避免复制读写操作返回的数据。
    return std::move(result);
  }
};

}  // namespace hf3fs
