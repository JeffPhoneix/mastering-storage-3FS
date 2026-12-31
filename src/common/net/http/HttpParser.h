#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <unordered_map>

#include "common/serde/Serde.h"

namespace hf3fs::net::http {

// JSON envelope for framework-level error responses (401, 404, 405, 500, 503).
// Business-level errors are returned as part of the Result<T> JSON envelope.
// Serialized via serde::toJsonString() so all strings are properly escaped.
// Processor 用此结构返回框架错误和静态权限拒绝的 403，动态权限拒绝的 403 则保留 RPC 的 Result 正文。
struct HttpErrorBody {
  // 将原因作为 error 字符串交给 serde 转义，避免把路径等输入直接拼进 JSON。
  SERDE_STRUCT_FIELD(error, std::string{});
};

// A parsed HTTP request.
// Transport 在重置解析器前复制整份请求，Processor 接纳后才将副本移入处理协程。
struct HttpRequest {
  // 保留方法名的原始大小写，Processor 在鉴权后只接受大写 POST。
  std::string method;
  // Services 用完整请求目标查表，给已注册路径附加查询串也会导致匹配失败。
  std::string path;  // e.g. "/ServiceName/MethodName"
  // 正文长度按字节计算，缺少 Content-Length 时按零字节划定请求边界。
  size_t contentLength = 0;
  // 收齐后独立保存正文，路由命中并通过静态权限检查后才按 RPC 类型反序列化。
  std::string body;           // JSON body
  // 默认允许复用，Processor 仅在返回 HTTP 200 时沿用请求的选择。
  bool keepAlive = true;      // HTTP/1.1 defaults to keep-alive
  // 保存最后一个 Authorization 值，配置令牌非空时 Processor 才精确比对 Bearer 前缀和令牌。
  std::string authorization;  // Value of the Authorization header (e.g. "Bearer <token>")
};

// Parse result from HttpParser::feed().
// 读任务根据解析结果决定继续接收、暂停并派发，还是清理连接。
enum class ParseResult {
  // 解析器已留存本次输入，下次只需传入新收到的字节。
  kNeedMore,  // Incomplete, need more data.
  // 只交付一条请求，调用方须先 reset 再调用 feed，否则仍会读到同一条请求。
  kComplete,  // A full request has been parsed.
  // 读任务记录失败原因并使连接失效，不再向 Processor 派发。
  kError,     // Parse error (malformed request).
};

// A minimal HTTP/1.1 request parser.
// Supports Content-Length framing; Transfer-Encoding is rejected. The processor
// checks authentication before rejecting methods other than POST.
// Usage:
//   HttpParser parser;
//   while (has_data) {
//     auto result = parser.feed(data, len);
//     if (result == ParseResult::kComplete) {
//       handle(parser.request());
//       parser.reset();
//     }
//   }
// Transport 在首字节小于 0x80 时为该连接创建解析器，后续由同一连接的读任务串行使用。
class HttpParser {
 public:
  // Includes the request line and the terminating empty header line.
  // 请求行、所有字段和末尾空行合计最多占 64 KiB，正文另受整包上限约束。
  static constexpr size_t kMaxHeaderSize = 64 * 1024;

  // Append only newly received bytes and attempt to parse. A zero-length feed
  // attempts to parse any buffered bytes without appending data.
  // Transport 恢复读取时先调用 feed，即使 len 为零也能交付上次已缓存的下一条完整请求。
  ParseResult feed(const uint8_t *data, size_t len);

  // The parsed request (valid only after kComplete).
  // 仅在 kComplete 后借用当前请求，跨 reset 或异步派发前需复制内容。
  const HttpRequest &request() const { return request_; }

  // Number of bytes consumed by the last completed parse.
  // 返回当前完整请求从首字节到正文末尾的字节数，重置时据此裁掉已交付的前缀。
  size_t consumed() const { return consumed_; }

  // Static description of the parse failure, without request data.
  // 失败时供 Transport 记录固定诊断文本，避免将凭据或正文带入日志。
  std::string_view errorReason() const { return errorReason_; }

  // Reset for the next request, preserving bytes after the completed request.
  // After a parse error, discard all buffered input instead.
  // 取走完整请求后调用以保留后续输入，错误状态下调用则从空缓冲重新开始。
  void reset();

 private:
  // kBody 既可表示等待正文，也可表示请求已收齐，调用方以 feed 的返回值区分。
  enum class State { kRequestLine, kHeaders, kBody, kError };
  // 跨多次接收保留当前阶段，正文分片到达时无需重新解析头部。
  State state_ = State::kRequestLine;
  // 持有已解析的字段，凭据和正文尚待上层校验，fail 和 reset 都会清空它们。
  HttpRequest request_;
  // 持有从当前请求起点开始的字节，可能同时包含后续请求的前缀。
  std::string buffer_;       // Accumulated unparsed data.
  // 完成前保持零，收齐后记录下一条请求在缓冲区中的起始偏移。
  size_t consumed_ = 0;      // Total bytes consumed for the current request.
  // 从缓冲区起点算到头部终止空行之后的字节偏移，也是正文起点。
  size_t headerEndPos_ = 0;  // Position where headers end in buffer_.
  // 借用 fail 调用点的字符串常量，释放输入缓冲区后仍可读取。
  std::string_view errorReason_;

  // 请求行合法时转入头部阶段，返回假时由状态区分缺数据和格式错误。
  bool parseRequestLine();
  // 找到完整头部并校验分帧字段后才进入正文阶段，缺少终止空行时受头部上限约束。
  bool parseHeaders();
  // 记录具有静态生命周期的失败原因并丢弃输入，返回假供两个解析步骤直接退出。
  bool fail(std::string_view reason);
};

// Utility to build an HTTP/1.1 response.
// 将框架错误或已序列化的 RPC 结果封装成可直接排队发送的 HTTP 响应。
struct HttpResponse {
  // 用状态码和短语组成状态行，按 body 字节数声明长度，并用 keepAlive 指示连接去留。
  static std::string make(int statusCode, std::string_view statusText, std::string_view body, bool keepAlive = true);
};

}  // namespace hf3fs::net::http
