#pragma once

#include <cassert>
#include <folly/Expected.h>
#include <folly/logging/xlog.h>

#include "common/utils/Status.h"

// 调用方须已确认失败，移出原状态后可返回给成功值类型不同的上层函数。
#define RETURN_ERROR(result) return hf3fs::makeError(std::move(result.error()))

// 先用可变参数生成消息，再把指定错误码和消息封装为失败结果。
#define MAKE_ERROR_F(code, ...) hf3fs::makeError((code), fmt::format(__VA_ARGS__))

// 协程失败时改用指定错误码，原名称、编号和消息只保留在文本中，载荷不随之转移。
#define CO_RETURN_ON_ERROR_WRAP(originResult, code, fmt_str, ...)                                                 \
  do {                                                                                                            \
    auto &&_sub_result = (originResult);                                                                          \
    if (UNLIKELY(_sub_result.hasError())) {                                                                       \
      co_return MAKE_ERROR_F(code, fmt_str ". origin error: {}" __VA_OPT__(, ) __VA_ARGS__, _sub_result.error()); \
    }                                                                                                             \
  } while (false)

// 协程保留原码供上层判断重试，只拼接原消息，重建状态时不会带上原载荷。
#define CO_RETURN_ON_ERROR_MSG_WRAP(originResult, fmt_str, ...)                                     \
  do {                                                                                              \
    auto &&_sub_result = (originResult);                                                            \
    if (UNLIKELY(_sub_result.hasError())) {                                                         \
      auto _code = _sub_result.error().code();                                                      \
      auto _msg = _sub_result.error().message();                                                    \
      co_return MAKE_ERROR_F(_code, fmt_str ". origin error: {}" __VA_OPT__(, ) __VA_ARGS__, _msg); \
    }                                                                                               \
  } while (false)

// 同步调用失败才格式化原错误，调用方按新码分支，原码仅供查阅，载荷不保留。
#define RETURN_ON_ERROR_WRAP(originResult, code, fmt_str, ...)                                                 \
  do {                                                                                                         \
    auto &&_sub_result = (originResult);                                                                       \
    if (UNLIKELY(_sub_result.hasError())) {                                                                    \
      return MAKE_ERROR_F(code, fmt_str ". origin error: {}" __VA_OPT__(, ) __VA_ARGS__, _sub_result.error()); \
    }                                                                                                          \
  } while (false)

// 同步返回时保留底层错误码，用补充说明和原消息重建状态，丢弃原载荷。
#define RETURN_ON_ERROR_MSG_WRAP(originResult, fmt_str, ...)                                     \
  do {                                                                                           \
    auto &&_sub_result = (originResult);                                                         \
    if (UNLIKELY(_sub_result.hasError())) {                                                      \
      auto _code = _sub_result.error().code();                                                   \
      auto _msg = _sub_result.error().message();                                                 \
      return MAKE_ERROR_F(_code, fmt_str ". origin error: {}" __VA_OPT__(, ) __VA_ARGS__, _msg); \
    }                                                                                            \
  } while (false)

// 仅适合失败即违反运行前提的调用，错误会触发致命日志，调用方没有恢复机会。
#define RUNTIME_ASSERT_RESULT(result, fmt_str, ...)                                                         \
  do {                                                                                                      \
    auto &&_result = (result);                                                                              \
    XLOGF_IF(FATAL, _result.hasError(), fmt_str ". error: {}" __VA_OPT__(, ) __VA_ARGS__, _result.error()); \
  } while (false)

// 暂存表达式的结果，失败就移交状态并退出当前函数，成功才继续执行后续步骤。
#define RETURN_ON_ERROR(result)         \
  do {                                  \
    auto &&_result = (result);          \
    if (UNLIKELY(_result.hasError())) { \
      RETURN_ERROR(_result);            \
    }                                   \
  } while (0)

// Deliberately discard a Result (or any [[nodiscard]] value). Use ONLY for best-effort calls whose
// failure is acceptable and handled elsewhere (e.g. background GC retries). Greppable, so ignored
// Results stay auditable — unlike a bare (void)x.
// 表达式仍执行一次，调用处明确放弃检查结果，宏本身不安排补偿或重试。
#define IGNORE_RESULT(expr)  \
  do {                       \
    auto &&_result = (expr); \
    (void)_result;           \
  } while (0)

// 日志只记名称、编号和消息，随后返回的状态仍携带本地载荷。
#define RETURN_AND_LOG_ON_ERROR(result)         \
  do {                                          \
    auto &&_result = (result);                  \
    if (UNLIKELY(_result.hasError())) {         \
      XLOGF(ERR, "error: {}", _result.error()); \
      RETURN_ERROR(_result);                    \
    }                                           \
  } while (0)

// 成功时把局部结果中的值借给同一作用域的后续语句，引用不能比承载它的结果活得更久。
#define CHECK_RESULT(name, expr)           \
  auto &&name##Result = (expr);            \
  if (UNLIKELY(name##Result.hasError())) { \
    RETURN_ERROR(name##Result);            \
  }                                        \
  auto &name = *name##Result

// 宏会多次读取同一失败结果，须传入稳定变量；有消息时移交整个状态，空消息时按原码和调用位置重建，丢弃载荷。
#define CO_RETURN_ERROR(result)                                                                      \
  do {                                                                                               \
    assert(result.hasError());                                                                       \
    if (result.error().message().empty())                                                            \
      co_return hf3fs::makeError(result.error().code(),                                              \
                                 fmt::format("{}:{}, '{}' has error", __FILE__, __LINE__, #result)); \
    else                                                                                             \
      co_return hf3fs::makeError(std::move(result.error()));                                         \
  } while (0)

// 表达式只求值一次，空消息错误补入的位置指向本次宏调用，文本中的变量名为 _result。
#define CO_RETURN_ON_ERROR(result)      \
  do {                                  \
    auto &&_result = (result);          \
    if (UNLIKELY(_result.hasError())) { \
      CO_RETURN_ERROR(_result);         \
    }                                   \
  } while (0)

// 已知失败时记录错误并返回整个结果，要求当前协程能接收该结果类型。
#define CO_RETURN_AND_LOG_ERROR(result)      \
  do {                                       \
    XLOGF(ERR, "error: {}", result.error()); \
    co_return result;                        \
  } while (0)

// 先记录底层错误，再走可能补充调用位置的协程返回路径。
#define CO_RETURN_AND_LOG_ON_ERROR(result)      \
  do {                                          \
    auto &&_result = (result);                  \
    if (UNLIKELY(_result.hasError())) {         \
      XLOGF(ERR, "error: {}", _result.error()); \
      CO_RETURN_ERROR(_result);                 \
    }                                           \
  } while (0)

// 立即执行引用捕获的局部函数，让块内的早退只结束该块并按指定类型返回。
#define INLINE_TYPED_RUN(TYPE, code_block) [&]() -> TYPE code_block()
// 调用协程闭包得到任务，等待方须保证闭包和引用捕获的对象在使用期间存活。
#define CO_INLINE_TYPED_RUN(TYPE, code_block) [&]() -> CoTask<TYPE> code_block()
// 需要由块内返回语句推导类型时，用立即调用把局部早退限制在闭包内。
#define INLINE_RUN(code_block) [&] code_block()

namespace hf3fs {
// 分支由 Expected 区分，例如 Result<Status> 成功解码出的值本身仍可表示业务失败。
template <typename T>
using Result = folly::Expected<T, Status>;

// 默认把普通类型排除在结果包装之外。
template <typename T>
struct IsResult : std::false_type {};

// 仅匹配以 Status 为错误类型的这层包装，引用或外层限定符需由使用方处理。
template <typename T>
struct IsResult<Result<T>> : std::true_type {};

// 无业务返回值的成功路径也要构造一个值，以便与失败状态区分。
using Void = folly::Unit;

// 让不同成功类型的函数共用同一个失败出口，调用处无需指定成功值类型。
template <typename... Args>
[[nodiscard]] inline folly::Unexpected<Status> makeError(Args &&...args) {
  // 转发已有状态或其构造参数，由 Unexpected 选中结果的错误分支。
  return folly::makeUnexpected(Status(std::forward<Args>(args)...));
}

// 只提取外层结果的编号，成功值即使是 Status 也不会再检查其内部编号。
template <typename T>
[[nodiscard]] inline status_code_t getStatusCode(const Result<T> &result) {
  // 成功分支没有可读取的错误对象，直接提供统一的零码。
  return result.hasError() ? result.error().code() : StatusCode::kOK;
}

// 未包装的类型直接透传，方便模板同时接受普通值和结果。
template <typename T>
struct RemoveResult {
  // 保留输入类型的限定信息。
  using type = T;
};

// 对结果只拆掉最外层包装，嵌套结果仍保留内层语义。
template <typename T>
struct RemoveResult<Result<T>> {
  // 提取成功分支的类型，错误类型固定为 Status。
  using type = T;
};

// 让泛型调用方直接引用拆包后的类型，无需构造结果对象。
template <typename T>
using RemoveResultT = typename RemoveResult<T>::type;
}  // namespace hf3fs

FMT_BEGIN_NAMESPACE

// 为无返回数据的成功值提供可辨认的日志表示。
template <>
struct formatter<folly::Unit> : formatter<std::string_view> {
  // 空值没有业务字段，向当前格式化上下文写入固定标记。
  template <typename FormatContext>
  auto format(const folly::Unit &, FormatContext &ctx) const {
    return fmt::format_to(ctx.out(), "Void{{}}");
  }
};

// 结果沿用成功值的格式规则，错误则使用独立的状态格式。
template <typename T>
struct formatter<hf3fs::Result<T>> : formatter<T> {
  // 只访问当前有效的分支，避免打印错误时再去取成功值。
  template <typename FormatContext>
  auto format(const hf3fs::Result<T> &result, FormatContext &ctx) const {
    // 失败直接写出状态，跳过成功值的格式化器。
    if (result.hasError()) return fmt::format_to(ctx.out(), "{}", result.error());
    // 成功时复用已解析的值格式和调用方的输出位置。
    return formatter<T>::format(result.value(), ctx);
  }
};

// 错误还未转换为具体结果类型时，也允许直接输出其中的状态。
template <>
struct formatter<folly::Unexpected<hf3fs::Status>> : formatter<hf3fs::Status> {
  // 取出包装内的错误并交给同一个状态格式化器。
  template <typename FormatContext>
  auto format(const folly::Unexpected<hf3fs::Status> &status, FormatContext &ctx) const {
    // 沿用当前输出上下文，使直接打印和经结果打印的错误一致。
    return formatter<hf3fs::Status>::format(status.error(), ctx);
  }
};

FMT_END_NAMESPACE
