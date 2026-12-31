#pragma once

#include <algorithm>
#include <boost/core/ignore_unused.hpp>
#include <cstdint>
#include <fmt/core.h>
#include <fmt/format.h>
#include <folly/Demangle.h>
#include <folly/Overload.h>
#include <folly/container/Enumerate.h>
#include <folly/container/F14Map.h>
#include <folly/logging/LogLevel.h>
#include <folly/logging/xlog.h>
#include <iterator>
#include <optional>
#include <string>
#include <type_traits>
#include <variant>
#include <vector>

#include "client/storage/ClientRequestContext.h"
#include "client/storage/OperationResultStats.h"
#include "client/storage/StorageMessenger.h"
#include "client/storage/blob/Blob.h"
#include "common/logging/LogHelper.h"
#include "common/utils/ExponentialBackoffRetry.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/RequestInfo.h"
#include "common/utils/Result.h"
#include "common/utils/Status.h"
#include "common/utils/StatusCode.h"
#include "common/utils/StatusCodeConversion.h"
#include "common/utils/StringUtils.h"
#include "common/utils/TypeTraits.h"
#include "fbs/mgmtd/NodeInfo.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client::blob {

namespace internal {
// 从具体操作取回最终状态，使结果宏能统一检查不同操作类型。
Status getStatusImpl(const auto *op) { return op->status(); }

// 按操作支持的结果接口写入失败，避免把成功状态作为错误保存。
void setErrorCodeImpl(auto *op, auto errorCode) {
  // 数字状态码与完整状态对象采用不同的成功判定。
  if constexpr (std::is_same_v<decltype(errorCode), status_code_t>) {
    // 数字码为成功时触发内部检查，防止误构造失败结果。
    XLOGF_IF(FATAL, errorCode == StatusCode::kOK, "errorCode is OK");
  // 完整状态还能携带调用方提供的错误详情。
  } else if constexpr (std::is_same_v<decltype(errorCode), Status>) {
    // 状态转换为真表示成功，与此处写入失败的前提冲突。
    XLOGF_IF(FATAL, errorCode, "errorCode is OK");
  } else {
    // 拒绝两种约定以外的错误参数类型。
    unexpected_type(errorCode);
  }

  // 优先使用操作自己的错误设置接口，保留其附带的状态更新。
  if constexpr (requires { op->setErrorCode(errorCode); }) {
    op->setErrorCode(errorCode);
  // 没有专用接口时直接构造操作声明的结果类型。
  } else if constexpr (requires { op->result; }) {
    // 期望值容器需要显式写入错误分支。
    if constexpr (is_specialization_of_v<decltype(op->result), folly::Expected>) {
      // 包装为失败值，避免错误码被当成正常返回值。
      op->result = makeError(errorCode);
    } else {
      // 其他结果结构按自身的错误构造函数记录状态。
      op->result = decltype(op->result)(errorCode);
    }
  } else {
    // 无法回写失败的操作类型不满足批处理约定。
    unexpected_type(op);
  }
}

// 将本次事务尝试的结果移入原操作，重试会覆盖上次结果。
void setResultImpl(auto *op, auto result) { op->result = decltype(op->result){std::move(result)}; }

// 按操作暴露的字段拼出定位批处理失败所需的上下文。
std::string getOpDesc(auto *op) {
  fmt::memory_buffer buf;
  fmt::format_to(std::back_inserter(buf), "{} operation {}", folly::demangle(typeid(*op)), fmt::ptr(op));
  // 有请求号时可跨尝试关联同一操作。
  if constexpr (requires { op->requestId; }) {
    fmt::format_to(std::back_inserter(buf), " with id {}", op->requestId);
  }
  // 带路由目标的操作补充实际选中的目标信息。
  if constexpr (requires { op->routingTarget; }) {
    fmt::format_to(std::back_inserter(buf), ", routing target: {}", op->routingTarget);
  }
  // 仅在链号是可访问字段时直接读取它。
  if constexpr (requires { op->chainId; }) {
    fmt::format_to(std::back_inserter(buf), ", chain: {}", op->chainId);
  }
  // 范围操作补充本次请求的扫描边界。
  if constexpr (requires { op->chunkRange(); }) {
    fmt::format_to(std::back_inserter(buf), ", chunk range: {}", op->chunkRange());
  }
  // 批量载荷需要展开各块，才能定位同一操作中的具体目标。
  if constexpr (requires { op->payloads; }) {
    std::string_view prefix;
    fmt::format_to(std::back_inserter(buf), ", chunks [");
    // 按提交顺序列出各载荷的块号。
    for (auto payload : op->payloads) {
      buf.append(prefix);
      // 更新载荷额外标明操作种类，区分对同一块的不同修改。
      if constexpr (requires { payload.updateType; }) {
        fmt::format_to(std::back_inserter(buf),
                       "{} {}",
                       magic_enum::enum_name(payload.updateType),
                       payload.key.chunkId);
      } else {
        fmt::format_to(std::back_inserter(buf), "{}", payload.key.chunkId);
      }
      prefix = ", ";
    }
    fmt::format_to(std::back_inserter(buf), "]");
  }
  return fmt::to_string(buf);
}

// 估算操作要分配的通道数，范围操作使用请求上限。
size_t numChannelsToAllocate(auto *op) {
  // 提供块区间的操作可能一次涉及多个键。
  if constexpr (requires { op->chunkRange(); }) {
    // 按本次处理上限预留，而非等到响应后统计实际条数。
    return op->chunkRange().maxNumChunkIdsToProcess;
  }
  // 无范围接口的操作按一个通道计算。
  return 1;
}

}  // namespace internal

// 在调用者已确认可选值存在的路径上转移其中的对象。
template <typename V>
inline V unwrap(std::optional<V> v) {
  // 空值表示内部前提被破坏，此处没有默认替代值。
  XLOGF_IF(FATAL, !v, "expected value, get std::nullopt");
  // 移出按值传入的局部包装，避免返回悬空引用。
  return std::move(*v);
}

// 提取已确认成功的结果，正常业务错误应在调用前分流。
template <typename V>
inline V unwrap(Result<V> v) {
  // 错误分支触发致命检查并带出原始状态。
  XLOGF_IF(FATAL, !v, "expected value, get error {}", v.error());
  // 将成功值移交给调用者，允许内部对象仅支持移动。
  return std::move(*v);
}

// 先回写结果再读操作状态，块不存在仍保留失败值但略去本处错误日志。
#define setResultOfOp(op, res)                                              \
  do {                                                                      \
    internal::setResultImpl(op, res);                                       \
    auto status = internal::getStatusImpl(op);                              \
    XLOGF_IF(ERR,                                                           \
             !status && status.code() != StorageClientCode::kChunkNotFound, \
             "{}, status: {}",                                              \
             internal::getOpDesc(op),                                       \
             status);                                                       \
  } while (0)

// 强制将单项置为失败并记录回写后的状态。
#define setErrorCodeOfOp(op, error)                                \
  do {                                                             \
    internal::setErrorCodeImpl(op, error);                         \
    auto status = internal::getStatusImpl(op);                     \
    XLOGF(ERR, "{}, status: {}", internal::getOpDesc(op), status); \
  } while (0)

// 对集合中的每个原操作写入相同错误，供整批参数无效时使用。
#define setErrorCodeOfOps(ops, error) \
  do {                                \
    for (auto op : ops) {             \
      setErrorCodeOfOp(op, (error));  \
    }                                 \
  } while (false)

// Summarize the highest selected detail level, except expected misses are INFO
// in aggregate. An all-OK batch has no summary.
// 按输入顺序向已有列表追加失败操作的地址，块不存在也会入列，使用这些指针期间原操作须保持有效。
#define collectFailedOps(ops, failedOps, methodType, userInfo)                                               \
  do {                                                                                                       \
    using LogLevel = ::hf3fs::storage::client::OperationLogLevel;                                            \
    auto maxLogLevel = LogLevel::kDebug5;                                                                    \
    folly::F14FastMap<LogLevel, std::string> detailLogs;                                                     \
    ::hf3fs::storage::client::OperationResultStats resultStats(                                              \
        ::hf3fs::storage::client::OperationResultStats::Collector::kBlob);                                   \
    for (auto [idx, op] : folly::enumerate(ops)) {                                                           \
      const auto code = op->statusCode();                                                                    \
      const auto resultKind = resultStats.classifyAndRecord(code);                                           \
      const auto logLevel = ::hf3fs::storage::client::selectDetailLogLevel(resultKind, resultStats);         \
      if (STORAGE_DETAIL_LOG_ENABLED(logLevel)) {                                                            \
        auto &details = detailLogs[logLevel];                                                                \
        if (!details.empty()) {                                                                              \
          details.push_back('\n');                                                                           \
        }                                                                                                    \
        fmt::format_to(std::back_inserter(details),                                                          \
                       "#{}/{} {} {} status: {}",                                                            \
                       idx + 1,                                                                              \
                       ops.size(),                                                                           \
                       code == StatusCode::kOK ? "Done" : "Failed",                                          \
                       internal::getOpDesc(op),                                                              \
                       op->status());                                                                        \
      }                                                                                                      \
      if (logLevel > maxLogLevel) {                                                                          \
        maxLogLevel = logLevel;                                                                              \
      }                                                                                                      \
      if (code != StatusCode::kOK) {                                                                         \
        (failedOps).push_back(op);                                                                           \
      }                                                                                                      \
    }                                                                                                        \
    for (const auto &[level, details] : detailLogs) {                                                        \
      STORAGE_LOG(level, details);                                                                           \
    }                                                                                                        \
    if (resultStats.numNonOkResults() != 0) {                                                                \
      const auto summaryLevel =                                                                              \
          resultStats.numNonOkResults() == resultStats.numNotFoundResults() ? LogLevel::kInfo : maxLogLevel; \
      STORAGE_LOGF(summaryLevel,                                                                             \
                   "Finally collected {}/{} failed {} operations {} issued by user {}/{}, not found: {}",    \
                   resultStats.numNonOkResults(),                                                            \
                   ops.size(),                                                                               \
                   magic_enum::enum_name(methodType),                                                        \
                   fmt::ptr(&ops),                                                                           \
                   userInfo.uid,                                                                             \
                   userInfo.gid,                                                                             \
                   resultStats.numNotFoundResults());                                                        \
    }                                                                                                        \
  } while (false)

// 检查失败项是否仍占有非零通道，此处只检查而不负责释放。
#define reportNumFailedOps(failedOps, methodType, requestCtx)                           \
  do {                                                                                  \
    for (auto op : (failedOps)) {                                                       \
      XLOGF_IF(DFATAL,                                                                  \
               op->routingTarget.channel.id != ChannelId{0},                            \
               "Found {} assigned to failed {} operation {} not released, user: {}/{}", \
               op->routingTarget.channel,                                               \
               magic_enum::enum_name(methodType),                                       \
               fmt::ptr(op),                                                            \
               userInfo.uid,                                                            \
               userInfo.gid);                                                           \
    }                                                                                   \
  } while (false)

// 取出原操作地址供事务回写，包装为空或构造失败时返回空指针。
template <typename Op, typename T>
inline Op *getPtrOfOp(T &op) {
  // 可选项未构造时没有可提交的操作。
  if constexpr (std::is_same_v<T, std::optional<Op>>) {
    // 有值才递归取内部对象的地址。
    return op ? getPtrOfOp<Op>(op.value()) : nullptr;
  // 构造操作本身也可能失败，失败结果没有可执行对象。
  } else if constexpr (std::is_same_v<T, Result<Op>>) {
    // 跳过错误分支，保留原容器里的失败信息。
    return op ? getPtrOfOp<Op>(op.value()) : nullptr;
  // 元素已是目标操作类型时无需解包。
  } else if constexpr (std::is_same_v<T, Op>) {
    // 直接返回原地址，使状态写回调用方持有的对象。
    return &op;
  // 允许能显式转换为目标操作指针的元素类型。
  } else if constexpr (requires { static_cast<Op *>(&op); }) {
    // 通过指针转换访问原对象，避免按值转换造成切片。
    return static_cast<Op *>(&op);
  } else {
    // 不接受既不能解包也不能转换的元素。
    unexpected_type(op);
  }
}

// 从连续操作区间构造非持有指针列表，调用方保持底层地址稳定。
template <typename Op>
inline std::vector<Op *> createVectorOfPtrsFromOps(std::span<Op> &ops) {
  std::vector<Op *> ptrs;
  // 每个区间元素都会对应一个指针。
  ptrs.reserve(ops.size());
  // 保持输入顺序，便于完成后按原操作收集失败项。
  for (auto &op : ops) ptrs.push_back(&op);
  return ptrs;
}

// 将可能包裹在可选值或结果中的操作筛成可执行列表。
template <typename Op, typename T>
inline std::vector<Op *> createVectorOfPtrsFromOps(std::vector<T> &ops) {
  std::vector<Op *> ptrs;
  // 以输入项数作为解包成功数量的上界。
  ptrs.reserve(ops.size());
  // 逐个借用原向量元素，遍历期间不能移动底层存储。
  for (auto &op : ops) {
    // 从当前元素尝试取得目标操作地址。
    auto ptr = getPtrOfOp<Op>(op);
    // 只加入实际存在的操作，输出下标可能与输入不同。
    if (ptr) ptrs.push_back(ptr);
  }
  return ptrs;
}

// 已有指针数组时直接返回原容器引用，不额外复制或取得所有权。
template <typename Op>
inline std::vector<Op *> &createVectorOfPtrsFromOps(std::vector<Op *> &ops) {
  return ops;
}

// 从有序映射的值中提取操作，键仍由原映射维护。
template <typename Op, typename K>
inline std::vector<Op *> createVectorOfPtrsFromOps(std::map<K, Op> &ops) {
  std::vector<Op *> ptrs;
  ptrs.reserve(ops.size());
  // 按映射键序访问操作值，批处理无需携带索引键。
  for (auto &[_, v] : ops) {
    auto ptr = getPtrOfOp<Op>(v);
    // 仅将可用地址加入提交数组。
    if (ptr) ptrs.push_back(ptr);
  }
  return ptrs;
}

// 从成对保存的上下文和操作中提取第二项。
template <typename Op, typename T1, typename T2>
inline std::vector<Op *> createVectorOfPtrsFromOps(std::vector<std::pair<T1, T2>> &ops) {
  std::vector<Op *> ptrs;
  ptrs.reserve(ops.size());
  // 沿原向量顺序遍历，第一项留给持有者关联结果。
  for (auto &[_, v] : ops) {
    // 第二项允许包装操作，因此沿用统一解包规则。
    auto ptr = getPtrOfOp<Op>(v);
    // 缺少可执行操作的配对不会占用批次位置。
    if (ptr) ptrs.push_back(ptr);
  }
  return ptrs;
}

// 将单个操作适配为单元素列表，此重载不会过滤空指针。
template <typename Op, typename T>
inline std::vector<Op *> createVectorOfPtrsFromOps(T &op) {
  return {getPtrOfOp<Op>(op)};
}

// 无需通用预检时原样传递指针序列，具体操作仍可自行校验。
template <typename IO>
inline std::vector<IO *> noop(const std::vector<IO *> &ios) {
  return ios;
}

// 批量检查用户内存区间，任一非法项都会使整批停止提交。
template <typename IO>
inline std::vector<IO *> validateDataRange(const std::vector<IO *> &ios) {
  // 复制指针供排序，保留调用者原有的操作顺序。
  std::vector<IO *> sortedIOs(begin(ios), end(ios));

  // 按用户数据起点排序，后续只需比较相邻有效区间。
  std::sort(begin(sortedIOs), end(sortedIOs), [](const IO *a, const IO *b) { return a->data < b->data; });

  // 通过校验的操作沿地址顺序进入事务层。
  std::vector<IO *> validIOs;
  validIOs.reserve(ios.size());

  // 只跟踪上一个参与区间比较的操作，跳过纯元数据读。
  IO *lastIO = nullptr;

  // 依次验证地址、缓冲区覆盖范围以及与前一区间的关系。
  for (size_t ioIndex = 0; ioIndex < sortedIOs.size(); ioIndex++) {
    auto io = sortedIOs[ioIndex];

    // A metadata-only read has no data interval. It neither needs a destination
    // nor participates in overlap checks, including when mixed with payload reads.
    // 只有普通读支持不提供注册缓冲区的内联路径。
    constexpr bool kAllowInline = std::is_same_v<IO, ReadIO>;
    // 编译期隔离普通读特例，其他操作仍走完整地址检查。
    if constexpr (kAllowInline) {
      // 零长度读只查询块信息，不会向用户内存写入字节。
      if (io->length == 0) {
        // 保留该读请求，但不让它取代上一个有数据区间的操作。
        validIOs.push_back(io);
        continue;
      }
    }
    // Nonempty reads may omit the IOBuffer (inline read copies into `data`);
    // every other op type still requires both buffer and destination.
    // 有载荷就需要数据指针，普通读以外的操作还必须提供缓冲区。
    if (io->data == nullptr || (io->buffer == nullptr && !kAllowInline)) {
      XLOGF(ERR,
            "#{}/{} IO buffer {} or user data {} is null",
            ioIndex + 1,
            ios.size(),
            fmt::ptr(io->buffer),
            fmt::ptr(io->data));
      // 统一标记所有原操作，包括此前已通过局部检查的项。
      setErrorCodeOfOps(sortedIOs, StorageClientCode::kInvalidArg);
      // 返回空列表，调用者没有可继续执行的子集。
      return {};
    }

    // 显式提供缓冲区时，起点和整个字节范围都必须落在其中。
    if (io->buffer != nullptr && !io->buffer->contains(io->data, io->length)) {
      XLOGF(ERR,
            "#{}/{} User data does not fall in the range of IO buffer {} (address {}, size {}): data address {}, "
            "length {}",
            ioIndex + 1,
            ios.size(),
            fmt::ptr(io->buffer),
            fmt::ptr(io->buffer->data()),
            io->buffer->size(),
            fmt::ptr(io->data),
            io->length);
      // 一项越界就拒绝整批，避免部分请求已经开始访问内存。
      setErrorCodeOfOps(sortedIOs, StorageClientCode::kInvalidArg);
      return {};
    }

    // 当前起点小于前一段末端才算重叠，首尾相接允许通过。
    if (lastIO != nullptr && io->data < lastIO->dataEnd()) {
      XLOGF(ERR,
            "#{}/{} User data overlaps: current data starts at {}, length {}; "
            "last data starts at {}, ends at {}, length {}",
            ioIndex + 1,
            ios.size(),
            fmt::ptr(io->data),
            io->length,
            fmt::ptr(lastIO->data),
            fmt::ptr(lastIO->dataEnd()),
            lastIO->length);
      // 重叠时整批置为参数错误，不能只排除后出现的操作。
      setErrorCodeOfOps(sortedIOs, StorageClientCode::kInvalidArg);
      return {};
    }

    // 当前区间通过全部检查后才加入可执行序列。
    validIOs.push_back(io);
    // 下次以这段的排他末端判断重叠。
    lastIO = io;
  }

  // 全部通过才返回按地址排列的操作指针。
  return validIOs;
}

// 对象范围按项筛选，单个非法范围不影响同批其他事务。
template <typename Op>
std::vector<Op *> validateChunkIdRange(const std::vector<Op *> &ops) {
  // 只将通过预检的原操作指针交给事务执行器。
  std::vector<Op *> validOps;
  validOps.reserve(ops.size());

  // 逐项检查，失败状态留在原操作中供批末汇总。
  for (size_t opIndex = 0; opIndex < ops.size(); opIndex++) {
    auto op = ops[opIndex];
    // 仅带时间范围字段的操作支持另一种扫描入口。
    if constexpr (requires { op->timestampRange; }) {
      // 已指定时间范围时不按对象编号和页大小过滤。
      if (op->timestampRange) {
        // 直接保留时间查询并跳过后续键范围判断。
        validOps.push_back(op);
        continue;
      }
    }
    // 这里放行两端相等的范围，checkBlobsImpl 会再以 kInvalidArg 拒绝空区间。
    if (op->range.begin > op->range.end || op->range.maxNumChunkIdsToProcess == 0) {
      XLOGF(ERR,
            "#{}/{} Invalid chunk id range: begin {} > end {} or maxNumChunkIdsToProcess == 0",
            opIndex + 1,
            ops.size(),
            op->range.begin,
            op->range.end,
            op->range.maxNumChunkIdsToProcess);
      // 倒置区间或零处理上限仅使当前操作失败。
      setErrorCodeOfOp(op, StorageClientCode::kInvalidArg);
      continue;
    }
    // 还需确保边界属于对象空间，不能直接传入回收或分片区间。
    if (!inBlobIdRange(op->range)) {
      XLOGF(ERR,
            "#{}/{} Invalid chunk id range: begin {} end {} not in blob id range",
            opIndex + 1,
            ops.size(),
            op->range.begin,
            op->range.end);
      // 越界项不进入事务，其他范围继续检查。
      setErrorCodeOfOp(op, StorageClientCode::kInvalidArg);
      continue;
    }
    // 保持通过预检的请求之间的输入顺序。
    validOps.push_back(op);
  }
  // 返回有效子集，批末仍从完整输入收集失败项。
  return validOps;
}

}  // namespace hf3fs::storage::client::blob