#pragma once

#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <optional>
#include <string_view>
#include <utility>

#include "common/utils/Result.h"
#define FUSE_USE_VERSION 312
#include "fuse_lowlevel.h"

namespace hf3fs::fuse {
// 保存挂载初始化时读取的身份映射，供请求归属和权限判断共用。
class RootUserMapping {
 public:
  // 通过可替换的环境读取函数加载成对的用户和组编号。
  template <typename GetEnv = decltype(&std::getenv)>
  Result<Void> init(GetEnv getEnv = &std::getenv) {
    // 先撤销旧配置，重新初始化失败时不会沿用上次身份。
    target_.reset();
    // 用户编号变量决定是否启用整组映射。
    const auto *uidEnv = getEnv("HF3FS_MAP_TO_UID");
    // 未设置用户编号时，即使单独设置组编号也不启用映射。
    if (!uidEnv) {
      // 未启用属于正常配置，允许客户端继续初始化。
      return Void{};
    }

    // 先校验用户编号，空字符串与变量未设置的含义不同。
    auto uid = parseId("HF3FS_MAP_TO_UID", uidEnv);
    // 用户编号不合法时直接向挂载初始化方传播错误。
    RETURN_ON_ERROR(uid);
    // 启用映射后必须显式给出组编号，不继承原请求的根组。
    auto gid = parseId("HF3FS_MAP_TO_GID", getEnv("HF3FS_MAP_TO_GID"));
    // 组编号缺失或非法时不发布半套映射。
    RETURN_ON_ERROR(gid);
    // 两项都通过后才保存目标身份，顺序为用户、主组。
    target_.emplace(*uid, *gid);
    // 后续请求可按同一对编号进行转换。
    return Void{};
  }

  // 按值转换请求上下文，保留 libfuse 持有的原始凭据。
  fuse_ctx map(fuse_ctx ctx) const {
    // 仅在映射已配置且用户和主组均为零时替换身份。
    if (target_ && ctx.uid == 0 && ctx.gid == 0) {
      // 用户编号取配置对的第一项，供请求计时和用户配置选择使用。
      ctx.uid = target_->first;
      // 主组一并替换，避免保留原根组参与权限判断。
      ctx.gid = target_->second;
    }
    // 返回副本，进程号和权限掩码等其他字段保持原值。
    return ctx;
  }

  // 供 Blob 权限检查识别目标身份，该判断不区分原生身份与映射来源。
  bool isMappedIdentity(uid_t uid, gid_t gid) const {
    // 两项完全匹配时即便内核已检查原凭据，守护进程仍需核对目标身份的权限。
    return target_ && target_->first == uid && target_->second == gid;
  }

 private:
  // 按无符号十进制解析单项配置，限制到可用的 32 位编号范围。
  static Result<uint32_t> parseId(const char *name, const char *value) {
    // 区分变量不存在和存在但内容非法，便于定位缺失的配对配置。
    if (!value) {
      // 把缺失变量名带回初始化错误。
      return makeError(StatusCode::kInvalidArg, fmt::format("{} is required when HF3FS_MAP_TO_UID is set", name));
    }
    // 用完整字符串界定解析范围，以便检查尾部是否还有多余字符。
    std::string_view text(value);
    // 用 32 位无符号目标接收数值，使越界可由解析结果报告。
    uint32_t id = 0;
    // 同时保留解析状态和停止位置，不能只接受合法的数字前缀。
    auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), id);
    // 拒绝空串、溢出、未消费的后缀以及全一的保留值。
    if (error != std::errc{} || end != text.data() + text.size() || id == std::numeric_limits<uint32_t>::max()) {
      // 以参数错误报告具体变量和允许的闭区间。
      return makeError(StatusCode::kInvalidArg, fmt::format("{} must be a decimal ID in [0, 4294967294]", name));
    }
    // 只有完整通过校验的编号才能进入目标身份对。
    return id;
  }

  // 空值表示透传，请求路径只读初始化阶段保存的用户和组编号。
  std::optional<std::pair<uid_t, gid_t>> target_;
};

// 取得已应用挂载映射的上下文副本，须在请求回复前读取。
fuse_ctx getRequestContext(fuse_req_t req);
}  // namespace hf3fs::fuse
