#include "JsonOperations.h"

#include <array>
#include <fcntl.h>
#include <folly/json.h>
#include <limits>
#include <string_view>
#include <vector>

#include "meta/service/MetaOperator.h"

namespace hf3fs::meta::server {
namespace {
// 注册项沿用 RPC 的访问级别，供连接权限检查和只读限制共同使用。
using Access = serde::MethodAccess;
// 处理函数先交付结构化结果，外层统一编码并检查调用方的缓冲区上限。
struct OperationResult {
  // 正文由结果对象持有，直到外层完成 JSON 序列化。
  folly::dynamic body;
  // 单独携带受影响的 inode，FUSE 无需解析正文即可失效属性缓存。
  std::vector<InodeId> invalidatedInodes;
};
// 处理协程借用分派器、原请求和参数，执行入口等待它结束后才释放解析结果。
using Handler = CoTryTask<OperationResult> (*)(MetaOperator &, const JsonReq &, const folly::dynamic &);
// 每个操作版本把准入权限和执行函数绑定在一起。
struct Operation {
  // 名称引用注册表中的字符串字面量，与报文的 op 精确匹配。
  std::string_view name;
  // 版本参与匹配，未注册的版本不能套用其他版本的参数语义。
  int64_t version;
  // 访问级别取自服务端注册项，调用方不能通过参数降低权限要求。
  Access access;
  // 匹配成功后通过该函数指针调用对应版本的实现。
  Handler handler;
};
CoTryTask<OperationResult> capabilities(MetaOperator &, const JsonReq &, const folly::dynamic &);
// 修改属主时复用现有的属性更新流程。
CoTryTask<OperationResult> chown(MetaOperator &, const JsonReq &, const folly::dynamic &);
// 表中只读查询和写入共用一个 RPC，新增版本也要单独登记权限。
const std::array operations{Operation{"capabilities", 1, Access::Read, capabilities},
                            Operation{"chown", 1, Access::Write, chown}};

// 解析结果将稳定的表项地址与本次请求独有的参数分开保存。
struct Parsed {
  // 借用静态数组中的元素，局部 JSON 文档销毁后仍可调用。
  const Operation *operation;
  // 持有参数对象，允许处理协程挂起后继续读取字段。
  folly::dynamic args;
};
// 准入与执行分别调用同一解析器，确保两次按相同规则选择操作。
Result<Parsed> parse(const JsonReq &req) {
  // 先限制请求和响应容量并排除虚拟 inode，再解析不透明正文。
  RETURN_ON_ERROR(req.valid());
  try {
    // 将正文解析为动态对象，语法错误在本函数内转换为参数错误。
    auto doc = folly::parseJson(req.payload);
    // 按短路顺序确认顶层对象、字段存在且为字符串，避免在错误类型上取值。
    if (!doc.isObject() || !doc.count("op") || !doc["op"].isString()) {
      // 缺少可匹配的操作名属于报文格式错误。
      return makeError(StatusCode::kInvalidArg, "JSON request requires a string op");
    }
    // 省略版本时固定使用第一版，不随注册表增加新版本而变化。
    auto version = doc.getDefault("version", 1);
    // 无参数调用也给处理函数传入对象，方便统一按字段名查找。
    auto args = doc.getDefault("args", folly::dynamic::object);
    // 显式传入的版本和参数必须分别是整数和对象，空值也不例外。
    if (!version.isInt() || !args.isObject()) {
      // 格式不符时停止分派，不尝试隐式转换。
      return makeError(StatusCode::kInvalidArg, "version must be an integer and args an object");
    }
    // 逐项查找受支持的名称与版本组合，任一匹配即可结束扫描。
    for (const auto &operation : operations) {
      // 两个字段必须同时命中，防止同名不同版本误用处理函数。
      if (doc["op"].asString() == operation.name && version.asInt() == operation.version) {
        // 将参数移出局部变量，表项本身仍由静态数组持有。
        return Parsed{&operation, std::move(args)};
      }
    }
    // 格式正确但找不到对应版本时返回不支持，区别于参数错误。
    return makeError(StatusCode::kNotSupported, "unsupported JSON operation or version");
  // 在 Folly 解析和取值边界截获标准异常。
  } catch (const std::exception &) {
    // 向 RPC 调用方统一报告无效报文。
    return makeError(StatusCode::kInvalidArg, "invalid JSON request");
  }
}

CoTryTask<OperationResult> capabilities(MetaOperator &, const JsonReq &req, const folly::dynamic &) {
  folly::dynamic supported = folly::dynamic::array;
  for (const auto &op : operations) {
    supported.push_back(folly::dynamic::object("op", std::string(op.name))("version", op.version)(
        "access",
        op.access == Access::Read    ? "read"
        : op.access == Access::Write ? "write"
                                     : "admin"));
  }
  folly::dynamic result = folly::dynamic::object("version", 1)("max_request_bytes", uint64_t(JsonReq::kMaxRequestSize))(
      "max_response_bytes",
      uint64_t(JsonReq::kMaxResponseSize))("operations", std::move(supported));
  // Diagnostic: prove that the transport supplied the binding, independently of any
  // similarly named JSON fields. chown takes its target from req.inode.
  if (req.inode) result["bound_inode"] = req.inode->toHexString();
  co_return OperationResult{std::move(result), {}};
}

// An optional uid/gid argument: absent, or an integer in the uint32 range.
// 用可选值区分未指定身份和显式指定数值零。
template <typename Id>
Result<std::optional<Id>> idArg(const folly::dynamic &args, const char *name) {
  // 按调用处传入的字段名读取 uid 或 gid，不向参数对象补默认值。
  const auto *value = args.get_ptr(name);
  // 缺失表示保留这一项，交给属性更新逻辑处理另一项。
  if (!value) return std::optional<Id>();
  // 先验证整数类型和无符号范围，避免窄化时负数回绕或高位丢失。
  if (!value->isInt() || value->asInt() < 0 || value->asInt() > std::numeric_limits<uint32_t>::max()) {
    // 错误中指出具体身份字段，整次修改在进入事务前终止。
    return makeError(StatusCode::kInvalidArg, fmt::format("{} must be an integer in [0, 2^32)", name));
  }
  // 范围检查通过后才构造对应的强类型用户号或组号。
  return std::optional<Id>(Id(uint32_t(value->asInt())));
}

// An optional direct child entry name under the bound directory fd (fchownat with AT_SYMLINK_NOFOLLOW).
// Must be a single path component without '/' or NUL, and not "." or "..".
// 将可选名称限制为绑定目录下的直接子项。
Result<std::optional<std::string>> nameArg(const folly::dynamic &args) {
  // 只读取参数对象里的名称，目录起点由请求的绑定字段提供。
  const auto *value = args.get_ptr("name");
  // 省略名称表示直接修改绑定的 inode。
  if (!value) return std::optional<std::string>();
  // 显式空值或非字符串不能被当作省略名称。
  if (!value->isString()) return makeError(StatusCode::kInvalidArg, "name must be a string");
  // 复制出独立字符串，后续可将其移入路径对象。
  auto name = value->asString();
  // 拒绝空名、特殊目录、跨层路径和内嵌空字节，避免改变解析范围。
  if (name.empty() || name == "." || name == ".." || name.find('/') != std::string::npos ||
      name.find('\0') != std::string::npos) {
    // 非法名称直接报错，不能回退成修改绑定目录本身。
    return makeError(StatusCode::kInvalidArg, "name must be a single child entry name");
  }
  // 返回已校验的单个文件名，保留与缺省情况的区别。
  return std::optional<std::string>(std::move(name));
}

// chown(2) on an inode, with the setAttr permission rules: besides root, a user with the chown-transfer capability may
// transfer an inode it owns to another user, which FUSE can't express as the kernel requires CAP_CHOWN
// (SetAttr::chownTransfer).
// 把绑定描述符上的属主变更翻译为普通 setAttr 请求。
CoTryTask<OperationResult> chown(MetaOperator &meta, const JsonReq &req, const folly::dynamic &args) {
  // 没有绑定目标时拒绝修改，命令文件通道无法仅凭正文指定目标。
  if (!req.inode) co_return makeError(StatusCode::kInvalidArg, "chown requires a bound fd");
  // 即使参数中的 inode 值为空，也拒绝第二种目标来源。
  if (args.get_ptr("inode")) {
    // 明确要求使用描述符绑定，避免调用方误以为正文指定的目标生效。
    co_return makeError(StatusCode::kInvalidArg, "chown does not accept an inode argument; use a bound fd");
  }
  // 先确定是直接修改还是查找绑定目录下的子项。
  auto name = nameArg(args);
  // 名称校验失败时尚未发起元数据操作。
  CO_RETURN_ON_ERROR(name);
  // 将属主参数转换成可选的用户号。
  auto uid = idArg<Uid>(args, "uid");
  // 非法用户号不能降级为只修改组。
  CO_RETURN_ON_ERROR(uid);
  // 独立解析组号，允许仅指定属主。
  auto gid = idArg<Gid>(args, "gid");
  // 即使用户号有效，非法组号也会阻止整次更新。
  CO_RETURN_ON_ERROR(gid);
  // 两项均缺失才拒绝，显式传入零仍是一次有效指定。
  if (!*uid && !*gid) co_return makeError(StatusCode::kInvalidArg, "chown requires uid or gid");

  // 有名称时以绑定 inode 为父目录，无名称时直接用它定位目标。
  PathAt path = *name ? PathAt(*req.inode, Path(std::move(**name))) : PathAt(*req.inode);
  // 移走字符串后可选值仍有值，子项为符号链接时只修改链接自身。
  AtFlags flags = *name ? AtFlags(AT_SYMLINK_NOFOLLOW) : AtFlags();
  // 仅请求变更属主和组，未显式设置权限位，具体权限变化由 SetAttr 决定。
  auto setAttr = SetAttrReq::setPermission(req.user, std::move(path), flags, *uid, *gid, std::nullopt);
  // Keep the caller's identity, request id, addresses and features for auditing and capability checks.
  // 覆盖新请求的公共头，沿用外层请求标识、身份、地址和客户端特性。
  static_cast<ReqBase &>(setAttr) = static_cast<const ReqBase &>(req);
  // 等待普通属性入口重新核实权限，并按路径或 inode 选择执行方式。
  auto rsp = co_await meta.setAttr(std::move(setAttr));
  // 权限、转发或事务失败时不构造成功正文和失效列表。
  CO_RETURN_ON_ERROR(rsp);
  // 从返回的 inode 快照读取实际生效的权限，避免回显未生效的输入。
  const auto &acl = rsp->stat.acl;
  // 响应使用解析后的真实目标编号及最终属主、组和权限位。
  folly::dynamic result = folly::dynamic::object("inode", rsp->stat.id.toHexString())("uid", acl.uid.toUnderType())(
      "gid",
      acl.gid.toUnderType())("perm", acl.perm.toUnderType());
  // 仅在快照保留原属主时输出该字段。
  if (rsp->stat.originalOwner) result["original_owner"] = rsp->stat.originalOwner->toUnderType();
  // 将真正改动的 inode 交给 FUSE 失效，子项操作不能只失效父目录。
  co_return OperationResult{std::move(result), {rsp->stat.id}};
}
}  // namespace

// 在 RPC 准入阶段根据报文内容确定所需的连接访问级别。
serde::MethodAccess JsonOperations::access(const JsonReq &req) {
  // 此处只解析注册项，不调用处理函数。
  auto parsed = parse(req);
  // Invalid/unknown requests are rejected without execution, even for read peers.
  // 解析失败按读级别进入报错路径，执行阶段会再次解析并拒绝。
  return parsed ? parsed->operation->access : Access::Read;
}

// 在已通过入口检查的请求上分派操作，并将结果封装成协议响应。
CoTryTask<JsonRsp> JsonOperations::execute(MetaOperator &meta, const JsonReq &req) {
  // 重建本次执行持有的参数对象，不依赖准入阶段的临时变量。
  auto parsed = parse(req);
  // 无效报文或未知版本在调用函数指针前返回具体错误。
  CO_RETURN_ON_ERROR(parsed);
  // 非读操作同时受请求、用户令牌和服务端三处只读限制。
  if (parsed->operation->access != Access::Read && (req.readonly || req.user.readonly || meta.config().readonly())) {
    // 任一限制生效都在产生写入前返回只读错误。
    co_return makeError(StatusCode::kReadOnlyMode);
  }
  // 等待注册函数完成，期间原请求和解析后的参数都保持有效。
  auto result = co_await parsed->operation->handler(meta, req, parsed->args);
  // 业务错误直接沿 RPC 返回，无需再序列化正文。
  CO_RETURN_ON_ERROR(result);
  // 用编码后的字符串长度衡量实际响应字节数。
  std::string payload;
  try {
    // 处理函数可能已完成元数据写入，此处才开始构造传输正文。
    payload = folly::toJson(result->body);
  // 将编码库抛出的异常限制在响应转换边界。
  } catch (const std::exception &) {
    // 序列化失败返回 I/O 错误，不能据此推断此前的变更已回滚。
    co_return makeError(StatusCode::kIOError, "cannot serialize JSON response");
  }
  // 正文恰好填满调用方声明的可用容量时仍可返回。
  if (payload.size() > req.maxResponseSize) {
    // 超限时不截断 JSON，也不会撤销已完成的操作。
    co_return makeError(MetaCode::kFileTooLarge, "JSON response exceeds caller limit");
  }
  // 正文与缓存失效列表分别移交给响应，后者不占正文容量。
  co_return JsonRsp(std::move(payload), std::move(result->invalidatedInodes));
}
}  // namespace hf3fs::meta::server
