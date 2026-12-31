#include "BoostFileSystemWrappers.h"

namespace hf3fs {
namespace {
// 从接收错误码引用的回调推导返回类型，统一封装有值操作和无值操作。
template <typename Func, typename R = std::invoke_result_t<Func, boost::system::error_code &>>
Result<std::conditional_t<std::is_void_v<R>, Void, R>> callBoostFsFunc(Func &&func, std::string_view desc) {
  // 每次同步调用使用独立的错误码，供 Boost 填写失败原因。
  boost::system::error_code ec;
  // 编译期区分无返回值的改名、建链接等操作。
  if constexpr (std::is_void_v<R>) {
    // 让回调通过引用带回系统错误，执行结束后再判断成功与否。
    func(ec);
    // 无返回值时只能依据错误码决定是否返回失败。
    if (ec.failed()) {
      // 改名和建链接失败都返回 kIOError，消息中保留操作路径和系统原因。
      return makeError(StatusCode::kIOError, fmt::format("{}: {}", desc, ec.message()));
    }
    // 用项目的空成功值表示操作已返回且没有报告错误。
    return Void{};
  } else {
    // 暂存查询结果或删除计数，错误码检查通过后才能交给调用方。
    auto res = func(ec);
    // 即使回调返回了布尔值，也要先排除查询本身失败的情况。
    if (ec.failed()) {
      // 不单独返回系统错误号，exists 和 remove 的缺失判断依赖消息末尾的原文。
      return makeError(StatusCode::kIOError, fmt::format("{}: {}", desc, ec.message()));
    }
    // 保留正常的假值或零计数，让调用方据此选择后续分支。
    return res;
  }
}

}  // namespace

// 正式配置已存在时，允许复用的 createTarget 转去加载，直接调用 StorageTarget::create 则拒绝覆盖。
Result<bool> boostFilesystemExists(const Path &path) {
  // TODO: how to handle not exists?
  // 用带错误码的 exists 查询目标，路径也写入失败描述。
  auto res = callBoostFsFunc([&](auto &ec) { return boost::filesystem::exists(path, ec); },
                             fmt::format("check {} exists", path));
  // 仅按英文消息后缀识别缺失，其他语言或不同措辞不会命中。
  if (res.hasError() && res.error().message().ends_with("No such file or directory")) {
    // 将匹配到的缺失错误折算为路径不存在，允许继续新建。
    return false;
  }
  // 其余查询结果和错误原样交还，避免将权限错误当作缺失。
  return res;
}

// 判断目录类型时不套用存在性查询的消息匹配规则。
Result<bool> boostFilesystemIsDir(const Path &path) {
  // 将路径交给 Boost 查询，区分非目录与查询失败。
  return callBoostFsFunc([&](auto &ec) { return boost::filesystem::is_directory(path, ec); },
                         fmt::format("check {} is directory", path));
}

// 只在构造阶段把打开目录的错误转换成项目状态。
Result<boost::filesystem::directory_iterator> boostFilesystemDirIter(const Path &path) {
  // 成功后交给调用方持有迭代器，此处不预读整棵目录树。
  return callBoostFsFunc([&](auto &ec) { return boost::filesystem::directory_iterator(path, ec); },
                         fmt::format("construct dir iterator of {}", path));
}

// 按 recursive 选择创建范围，RDMA 控制初始化会要求补全共享目录。
Result<bool> boostFilesystemCreateDir(const Path &path, bool recursive) {
  // RDMA 控制只检查错误，目录已存在时即使返回 false 也会继续打开节点共享计数器。
  return callBoostFsFunc(
      [&](auto &ec) {
        // 允许递归时，缺失的父级也在本次操作范围内。
        if (recursive) {
          // 逐级建立到目标路径所需的目录，失败时先前建好的层级仍可能保留。
          return boost::filesystem::create_directories(path, ec);
        } else {
          // 仅尝试建立末级，父目录缺失时让 Boost 报错。
          return boost::filesystem::create_directory(path, ec);
        }
      },
      fmt::format("create dir {}", path));
}

// 删除单个条目，单独兼容路径已消失时返回错误码的情况。
Result<bool> boostFilesystemRemove(const Path &path) {
  // 保留 remove 的原始布尔结果，以便区分正常返回与错误转换。
  auto res =
      callBoostFsFunc([&](auto &ec) { return boost::filesystem::remove(path, ec); }, fmt::format("remove {}", path));
  // 只在错误描述以指定的文件缺失消息结尾时改写结果。
  if (res.hasError() && res.error().message().ends_with("No such file or directory")) {
    // 目标已不存在也视作满足删除要求，此分支返回真。
    return true;
  }
  // Boost 未报错而直接返回假时仍保留假值。
  return res;
}

// 递归删除不使用单项删除的缺失消息转换。
Result<boost::uintmax_t> boostFilesystemRemoveAll(const Path &path) {
  // 成功时传回删除数量，报错时包装层不会撤销已删除的条目。
  return callBoostFsFunc([&](auto &ec) { return boost::filesystem::remove_all(path, ec); },
                         fmt::format("remove all of {}", path));
}

// 将链接内容与新目录项的位置分别传给 Boost。
Result<Void> boostFilesystemCreateSymlink(const Path &src, const Path &dst) {
  // 把 src 写作链接目标，dst 是要创建的链接路径。
  return callBoostFsFunc([&](auto &ec) { boost::filesystem::create_symlink(src, dst, ec); },
                         fmt::format("create symlink from {} to {}", src, dst));
}

// 为现有文件增加名称，两个路径的顺序决定新目录项的位置。
Result<Void> boostFilesystemCreateHardLink(const Path &src, const Path &dst) {
  // 以 src 为已有文件创建 dst，跨文件系统等错误由公共入口转换。
  return callBoostFsFunc([&](auto &ec) { boost::filesystem::create_hard_link(src, dst, ec); },
                         fmt::format("create hard link from {} to {}", src, dst));
}

// 直接请求文件系统改名，没有跨设备复制的后备路径。
Result<Void> boostFilesystemRename(const Path &oldPath, const Path &newPath) {
  // 将源路径和目标路径一起写入操作描述，便于定位失败的改名。
  return callBoostFsFunc([&](auto &ec) { return boost::filesystem::rename(oldPath, newPath, ec); },
                         fmt::format("rename {} to {}", oldPath, newPath));
}
}  // namespace hf3fs
