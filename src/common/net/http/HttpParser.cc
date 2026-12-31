#include "common/net/http/HttpParser.h"

#include <algorithm>
#include <cctype>
#include <charconv>
#include <cstring>
#include <fmt/format.h>

#include "common/net/MessageHeader.h"

namespace hf3fs::net::http {
namespace {

// 请求方法和头字段名共用同一套 HTTP 标记字符规则。
bool isToken(std::string_view value) {
  // 空串直接判为非法，非空时遇到第一个不允许的字节便停止检查。
  return !value.empty() && std::all_of(value.begin(), value.end(), [](unsigned char c) {
    // 除 ASCII 字母和数字外，只放行下列标点，空格和冒号不能混入名称。
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
           std::string_view("!#$%&'*+-.^_`|~").find(c) != std::string_view::npos;
  });
}

// 按完整字段名或连接选项匹配，忽略大小写且不改动输入缓冲区。
bool equalsIgnoreCase(std::string_view value, std::string_view expected) {
  // 先确认长度相同，避免把较长字段的前缀当成目标名称。
  return value.size() == expected.size() &&
         // 逐字节比较到首个差异，按无符号字节传参以满足 tolower 的输入范围。
         std::equal(value.begin(), value.end(), expected.begin(), [](unsigned char a, unsigned char b) {
           return std::tolower(a) == std::tolower(b);
         });
}

}  // namespace

// 从保留的输入和本次新增字节中最多解析一条请求，后续请求仍由本连接持有。
ParseResult HttpParser::feed(const uint8_t *data, size_t len) {
  // 上次失败后无法确定下一条请求的起点，重置前拒绝接收更多字节。
  if (state_ == State::kError) {
    // 沿用首次失败的诊断信息，让读任务按解析错误清理连接。
    return ParseResult::kError;
  }
  // 每轮先检查已有字节，头部仍不完整时再从本次输入补入一段。
  while (state_ != State::kBody) {
    // 新连接或刚重置的连接需要先确定请求行边界。
    if (state_ == State::kRequestLine) {
      // 用状态变化区分请求行已通过、尚未收齐和解析失败。
      parseRequestLine();
    }
    // 请求行可能在本轮刚通过，独立判断可直接处理同批到达的头字段。
    if (state_ == State::kHeaders) {
      // 在接收更多正文前确定正文起点和允许的长度。
      parseHeaders();
    }
    // 任一解析步骤都可能已清空输入并记录错误，此时不能再追加数据。
    if (state_ == State::kError) {
      // Transport 收到错误后直接清理连接，不生成 HTTP 业务响应。
      return ParseResult::kError;
    }
    // 已确定分帧方式时，即使没有新字节也要检查正文是否已经齐全。
    if (state_ == State::kBody) {
      // 转到正文计数，避免把后续输入继续按头部限额切分。
      break;
    }
    // 现有输入不足且本次字节已用尽，只有后续接收才能推进解析。
    if (len == 0) {
      // 保留当前阶段和半条请求，读任务可清空自己的接收缓冲区。
      return ParseResult::kNeedMore;
    }

    // Validate the headers before buffering a potentially large body. The
    // parsers reject an unterminated header at the limit before this subtraction.
    // 本轮最多补到头部上限，暂留其余输入等长度校验通过后再处理。
    size_t appendSize = std::min(len, kMaxHeaderSize - buffer_.size());
    // 按字节数复制到连接私有缓冲区，不依赖接收数据以零结尾。
    buffer_.append(reinterpret_cast<const char *>(data), appendSize);
    // 将输入指针移到尚未复制的首字节，防止下一阶段重复读取。
    data += appendSize;
    // 剩余长度只计本次调用中还未并入缓冲区的字节。
    len -= appendSize;
  }

  // 头部终止符之后可能已有部分正文，甚至还有下一条请求。
  size_t availableBody = buffer_.size() - headerEndPos_;
  // 已有字节达到声明长度时缺口为零，避免多收的字节令无符号减法下溢。
  size_t bodyBytesNeeded = request_.contentLength > availableBody ? request_.contentLength - availableBody : 0;
  // 只从本次输入取足当前正文，剩余部分单独留给后续请求。
  size_t appendSize = std::min(len, bodyBytesNeeded);
  // 正文为空或已经收齐时无需访问传入的数据指针。
  if (appendSize > 0) {
    // 把正文分片接到此前保存的字节之后，以便收齐后连续截取。
    buffer_.append(reinterpret_cast<const char *>(data), appendSize);
    // 越过已归入本条正文的字节，余下输入从下一条请求开始。
    data += appendSize;
    // 扣除本次补入量，保留尚需缓存的后续字节数。
    len -= appendSize;
  }
  // 本次输入用尽仍未补齐声明长度时，不能把局部正文交给 JSON 解析器。
  if (appendSize < bodyBytesNeeded) {
    // 停留在正文阶段，下次按缓冲区的实际长度重新计算缺口。
    return ParseResult::kNeedMore;
  }

  // 以声明长度确定本条请求的结束偏移，供 reset 精确移除前缀。
  consumed_ = headerEndPos_ + request_.contentLength;
  // 只复制本条正文到请求对象，避免后续追加或重置使正文失效。
  request_.body = buffer_.substr(headerEndPos_, request_.contentLength);
  // Preserve pipelined bytes from the same receive. They belong to subsequent
  // requests, so their size must not count against this request's limits.
  // 本次输入还有未复制的尾部时，读任务清空接收区前必须代为保存。
  if (len > 0) {
    // 将尾部接在已缓冲的请求之后，恢复读取时无需对端再次发送。
    buffer_.append(reinterpret_cast<const char *>(data), len);
  }
  // 通知读任务复制请求并重置解析器，此时尚未鉴权或执行 RPC。
  return ParseResult::kComplete;
}

// 在请求行完整且语法合法后保存方法和请求目标，方法是否受支持由 Processor 判定。
bool HttpParser::parseRequestLine() {
  // 第一个回车换行界定请求行，后面的字段不参与方法和版本拆分。
  auto pos = buffer_.find("\r\n");
  // 未见行尾时先区分分片未到齐和已无剩余头部空间。
  if (pos == std::string::npos) {
    // 请求行也占用头部限额，达到上限还缺行尾就无法合法结束。
    if (buffer_.size() >= kMaxHeaderSize) {
      // 丢弃超长输入，避免等待永远无法容纳的行尾。
      return fail("HTTP headers too large");
    }
    // 保留未结束的请求行，允许回车与换行分两次到达。
    return false;
  }
  // 即使缓冲区已包含后续请求，本行连同两个结束字节也必须落在限额内。
  if (pos > kMaxHeaderSize - 2) {
    // 已找到行尾但超过边界时同样按头部超限退出。
    return fail("HTTP headers too large");
  }

  // 仅在本次解析中借用行内容，排除末尾的回车换行。
  std::string_view line(buffer_.data(), pos);

  // Expect: "METHOD /path HTTP/x.x". Unsupported methods still reach the
  // processor, which returns HTTP 405 after checking authentication.
  // 以首个空格定位方法末尾，保留后续请求目标和版本供独立校验。
  auto methodEnd = line.find(' ');
  // 没有分隔符或以空格开头时无法提取非空方法。
  if (methodEnd == std::string_view::npos || methodEnd == 0) {
    // 请求行结构错误直接终止解析，不进入方法权限判断。
    return fail("malformed request line");
  }
  // 从方法分隔符之后查找目标与协议版本之间的空格。
  auto pathEnd = line.find(' ', methodEnd + 1);
  // 缺少第二个空格或两个空格相邻都无法得到完整的请求目标和版本。
  if (pathEnd == std::string_view::npos || pathEnd == methodEnd + 1) {
    // 拒绝缺段的请求行，避免把版本串当作路由键。
    return fail("malformed request line");
  }
  // 第二个空格之后的全部字节都归入版本检查，尾随空白也会参与。
  auto version = line.substr(pathEnd + 1);
  // 只校验 HTTP/数字.数字 的八字节格式，不限定为 1.1，也不据此改变复用默认值。
  if (version.size() != 8 || version.substr(0, 5) != "HTTP/" || version[5] < '0' || version[5] > '9' ||
      version[6] != '.' || version[7] < '0' || version[7] > '9') {
    // 版本缺位、含非数字或多出字符时不再处理头字段。
    return fail("malformed request line");
  }
  // 截出方法原文，保留大小写供后续与 POST 精确比较。
  auto method = line.substr(0, methodEnd);
  // 用标记字符规则区分非法方法名和语法合法但服务不支持的方法。
  if (!isToken(method)) {
    // 非法字符触发解析失败，只有语法合法的方法才可能得到 405。
    return fail("malformed request line");
  }
  // 仅去掉两侧分隔符，不解码路径也不剥离查询参数。
  auto path = line.substr(methodEnd + 1, pathEnd - methodEnd - 1);
  // 逐字节查找空格、控制字符或 DEL，发现任一项就拒绝该目标。
  if (std::any_of(path.begin(), path.end(), [](unsigned char c) { return c <= ' ' || c == 0x7f; })) {
    // 阻止包含非法字节的目标进入路由查找。
    return fail("malformed request line");
  }
  // 在后续追加可能使行视图失效前，把方法复制到请求对象。
  request_.method = std::string(method);
  // 单独保存完整目标，供 Services 按注册路径精确查找。
  request_.path = std::string(path);
  // 请求行已通过，后续分片只需继续寻找头部结束位置。
  state_ = State::kHeaders;
  // 标记本阶段成功，完整请求仍需校验头部和正文长度。
  return true;
}

// 收齐整个头部后一次解析所有字段，避免分片重入时重复计算已见的长度字段。
bool HttpParser::parseHeaders() {
  // Look for the end of headers: "\r\n\r\n"
  // 从请求行起查找首个双回车换行，兼容请求行后直接跟空行的情况。
  auto pos = buffer_.find("\r\n\r\n");
  // 终止空行尚未收齐时不提前解释任何字段。
  if (pos == std::string::npos) {
    // 头部空间已耗尽且终止符仍不完整，继续接收必然超限。
    if (buffer_.size() >= kMaxHeaderSize) {
      // 在 feed 再次计算可追加空间前结束本条请求。
      return fail("HTTP headers too large");
    }
    // 维持头部阶段，下一轮连同新字节重新查找完整终止符。
    return false;
  }
  // 以终止符末尾判断是否超限，避免把同批到达的正文或后续请求计入头部。
  if (pos > kMaxHeaderSize - 4) {
    // 四个结束字节中只要有一个越界就拒绝整条请求。
    return fail("HTTP headers too large");
  }
  // 记录正文首字节的偏移，后面用它计算整包限额和正文缺口。
  headerEndPos_ = pos + 4;  // Points to start of body.

  // Parse headers between end of request line and the empty line.
  // 重新定位请求行末尾以跳过方法、目标和版本。
  auto firstLineEnd = buffer_.find("\r\n");
  // 正常无字段时首行结束位置与双回车换行起点重合，找不到首行末尾也走此分支。
  if (firstLineEnd == std::string::npos || firstLineEnd >= pos) {
    // 沿用新请求的零正文长度和默认复用设置。
    state_ = State::kBody;
    // 无需遍历字段，交回 feed 按零长度完成分帧。
    return true;
  }

  // 跳过首行的两个结束字节，使偏移指向第一个字段名。
  size_t offset = firstLineEnd + 2;
  // 未声明长度时不消费任何正文字节。
  request_.contentLength = 0;
  // 只有识别到完整的 close 值才会撤销默认复用。
  request_.keepAlive = true;  // HTTP/1.1 default.
  // 单独记录长度字段是否出现，显式声明零也不能再次声明。
  bool hasContentLength = false;

  // 从首个字段逐行前进，到达末尾空行前的分隔符时结束。
  while (offset < pos) {
    // 从当前字段起点定位行尾，最后一行的结束位置应等于 pos。
    auto lineEnd = buffer_.find("\r\n", offset);
    // 若找不到界内行尾则停止扫描，避免将正文当作头字段。
    if (lineEnd == std::string::npos || lineEnd > pos) {
      // 此处只退出循环，已读取的字段仍用于后续正文分帧。
      break;
    }

    // 借用当前行内容，排除行尾以免把回车换行误判为非法字段值。
    std::string_view headerLine(buffer_.data() + offset, lineEnd - offset);
    // 只用第一个冒号分隔名称和值，值中的其他冒号原样保留。
    auto colonPos = headerLine.find(':');
    // 所有字段都必须有冒号和非空合法名称，名称与冒号间的空白也会被拒绝。
    if (colonPos == std::string_view::npos || !isToken(headerLine.substr(0, colonPos))) {
      // 即使是未识别的字段，名称不合法也使整条请求失败。
      return fail("malformed HTTP header");
    }
    // 保留字段名视图，分派时再忽略大小写进行匹配。
    auto name = headerLine.substr(0, colonPos);
    // 先取冒号后的完整值，检查控制字符后再裁剪空白。
    auto value = headerLine.substr(colonPos + 1);
    // 逐字节检查值，允许水平制表符，拒绝其余低位控制字符及 DEL。
    if (std::any_of(value.begin(), value.end(), [](unsigned char c) { return (c < ' ' && c != '\t') || c == 0x7f; })) {
      // 发现非法值即清空本次请求，已解析的其他字段也不再使用。
      return fail("malformed HTTP header");
    }
    // HTTP field values permit optional spaces and tabs around the value.
    // 从左侧跳过任意数量的空格和制表符，空值不再取首字节。
    while (!value.empty() && (value.front() == ' ' || value.front() == '\t')) {
      // 只收缩视图起点，保持正文偏移和原始缓冲区不变。
      value.remove_prefix(1);
    }
    // 再从右侧裁掉空白，保留凭据等字段值内部的分隔字符。
    while (!value.empty() && (value.back() == ' ' || value.back() == '\t')) {
      // 逐字节缩短视图，使长度转换和整值比较都不含尾部空白。
      value.remove_suffix(1);
    }

    // 大小写不同的长度字段共用同一份出现记录和正文边界。
    if (equalsIgnoreCase(name, "content-length")) {
      // 只要已有长度声明就拒绝第二个，即使两次的数值相同。
      if (hasContentLength) {
        // 终止分帧，避免从多个声明中选取一个正文长度。
        return fail("duplicate Content-Length");
      }
      // 将首次声明与默认零长度区分开，供后续字段查重。
      hasContentLength = true;
      // 直接将裁剪后的十进制文本转换为无符号字节数，并保留转换终点。
      auto result = std::from_chars(value.data(), value.data() + value.size(), request_.contentLength);
      // 转换必须成功且耗尽整个值，空串、溢出和数字后夹杂字符都不接受。
      if (result.ec != std::errc{} || result.ptr != value.data() + value.size()) {
        // 无可靠长度时立即退出，不能按默认零长度继续拆包。
        return fail("invalid Content-Length");
      }
      // Match the binary protocol's request bound without overflowing addition.
      // 从整包上限先扣除头部，头部加正文恰好达到上限也要拒绝。
      if (request_.contentLength >= kMessageMaxSize - headerEndPos_) {
        // 在继续缓存大正文之前丢弃超限请求。
        return fail("HTTP request too large");
      }
    // 任意 Transfer-Encoding 都不受支持，与是否已有长度声明无关。
    } else if (equalsIgnoreCase(name, "transfer-encoding")) {
      // 拒绝采用其他分帧方式的输入，避免把分块数据误当作后续请求。
      return fail("unsupported Transfer-Encoding");
    // 按字段名识别连接选项，未匹配的其他字段不会改变复用策略。
    } else if (equalsIgnoreCase(name, "connection")) {
      // 仅整个值等于 close 时关闭复用，不拆分逗号分隔的选项列表。
      if (equalsIgnoreCase(value, "close")) {
        // 后面的其他连接选项不会重新启用复用，响应写完后由 Transport 关闭连接。
        request_.keepAlive = false;
      }
    // 只识别凭据字段名，令牌是否有效由 Processor 在方法检查前判定。
    } else if (equalsIgnoreCase(name, "authorization")) {
      // 复制裁剪后的完整值，重复出现时后一个凭据覆盖前一个。
      request_.authorization = std::string(value);
    }

    // 跳过本行结束符继续扫描，未使用的合法字段也按同样方式前进。
    offset = lineEnd + 2;
  }

  // 后续接收只需补足正文，不再扫描已经处理过的字段。
  state_ = State::kBody;
  // 头部解析已完成，由 feed 决定能否立即交付请求。
  return true;
}

// 将格式或大小错误固定为失败状态，并释放本次输入和部分请求。
bool HttpParser::fail(std::string_view reason) {
  // 阻止后续 feed 把错误位置之后的字节当作新请求。
  state_ = State::kError;
  // 保留调用点传入的固定文本，读任务无需访问原始输入即可记录原因。
  errorReason_ = reason;
  // 与空串交换以释放缓冲区容量，同时放弃无法可靠分隔的后续字节。
  std::string{}.swap(buffer_);
  // 移除已经复制的方法、路径和凭据，恢复请求字段默认值。
  request_ = HttpRequest{};
  // 向当前解析步骤返回假，feed 通过 kError 将失败与等待分片区分开。
  return false;
}

// 结束当前请求的解析周期，成功时把已收到的下一条请求移到缓冲区开头。
void HttpParser::reset() {
  // Keep any data beyond what was consumed.
  // 默认准备空缓冲区，错误或没有余留字节时直接用它替换旧输入。
  std::string remaining;
  // 仅在未失败且已消费前缀之后还有字节时保留尾部。
  if (state_ != State::kError && consumed_ < buffer_.size()) {
    // 从本条请求结束处复制所有余留字节，下一条请求可以尚未收齐。
    remaining = buffer_.substr(consumed_);
  }
  // Release large request buffers even when no pipelined bytes remain.
  // 交换后旧缓冲区由局部变量持有，函数返回时释放其容量。
  buffer_.swap(remaining);
  // 恢复从首行解析，读任务重启时可先处理余留字节再接收新数据。
  state_ = State::kRequestLine;
  // 清除上一条请求的凭据和正文，避免复用连接时继承鉴权信息。
  request_ = HttpRequest{};
  // 新缓冲区以未消费的首字节开头，不能再沿用上条请求的长度。
  consumed_ = 0;
  // 下条请求须重新定位终止空行才能计算正文范围。
  headerEndPos_ = 0;
  // 取消上次失败的诊断，后续错误由新的失败点提供原因。
  errorReason_ = {};
}

// 将状态行、JSON 头部和正文拼成独立字符串，交由 Transport 排队发送。
std::string HttpResponse::make(int statusCode, std::string_view statusText, std::string_view body, bool keepAlive) {
  // 一次格式化复制传入的文本视图，调用方的临时 JSON 字符串无需存活到写完成。
  return fmt::format(
      "HTTP/1.1 {} {}\r\n"
      "Content-Type: application/json\r\n"
      "Content-Length: {}\r\n"
      "Connection: {}\r\n"
      "\r\n"
      "{}",
      // 状态码由 Processor 选择，业务 Result 即使携带错误也可能对应 200。
      statusCode,
      // 状态短语与数字码一起写入首行，正文中的错误描述另行传递。
      statusText,
      // 按实际发送的 JSON 字节数声明长度，不计响应头和分隔空行。
      body.size(),
      // 调用方将同一复用标志传给写队列，使响应声明与写完后的连接动作一致。
      keepAlive ? "keep-alive" : "close",
      // 正文已由 serde 序列化，直接写在空行之后，不再添加引号或换行。
      body);
}

}  // namespace hf3fs::net::http
