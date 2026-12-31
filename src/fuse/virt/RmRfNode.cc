#include "fuse/virt/RmRfNode.h"

#include <algorithm>
#include <folly/String.h>
#include <folly/logging/xlog.h>
#include <fstream>
#include <set>
#include <sstream>

#include "common/utils/OptionalUtils.h"
#include "common/utils/Path.h"
#include "common/utils/StatusCode.h"
#include "fmt/format.h"
#include "fuse/AsyncFuse.h"
#include "fuse/FuseNotify.h"
#include "fuse/ProcInfo.h"
#include "fuse/RemovalMetrics.h"

namespace hf3fs::fuse {
namespace {
// 共享挂载路径、用户配置和元数据客户端，两个删除入口使用同一实例。
FuseClients &d = AsyncFuse::getFuseClientsInstance();

#ifndef FUSE_READ_ONLY
// 对识别出的 ln 命令做额外参数检查，降低路径被空格拆成多个操作数的风险。
bool check_rmrf(pid_t pid) {
  // if user is trying to recursive remove with ln -s,
  // ensure that there are no extra spaces in the path entered by the user.
  // 按请求进程读取命令行，这一步只用于辅助判断，实际目标还会单独解析。
  std::ifstream f("/proc/" + std::to_string(pid) + "/cmdline");
  // 整段读取以保留参数间的零字节，读不到命令行时无法命中下方的 ln 名单。
  std::stringstream buffer;
  buffer << f.rdbuf();
  auto cmdline = buffer.str();
  auto args = std::vector<std::string>();
  // 按 proc 中的零字节分隔符恢复参数列表。
  folly::split('\0', cmdline, args);
  // 用首个参数识别命令，未核对实际可执行文件。
  auto bin = args[0];
  // 仅对列出的三种 ln 调用名称启用附加检查。
  auto ln = std::set<std::string>{"ln", "/usr/bin/ln", "/bin/ln"};

  // 其他程序跳过命令行推断，仍须通过后面的链接目标校验。
  if (ln.contains(bin)) {
    // 遇到双横线后，后续以横线开头的参数也作为路径处理。
    bool doubleDash = false;
    // 记录下一个非空普通参数是否按选项参数跳过。
    bool skip = false;
    // 从程序名之后开始逐项扫描，任一受检路径不合规即拒绝。
    for (size_t pos = 1; pos < args.size(); pos++) {
      // 取当前参数副本，分类后决定是否进入路径判断。
      auto arg = args[pos];
      // 空参数和全为空格的参数不参与路径检查，也不消耗跳过标记。
      if (arg.empty() || std::all_of(arg.begin(), arg.end(), [](auto c) { return c == ' '; })) {
        continue;
      }

      // 选项结束前才把横线开头的参数当作选项。
      if (arg.starts_with("-") && !doubleDash) {
        // 双横线本身只表示结束选项解析。
        if (arg == "--") {
          // 后续参数统一按操作数规则检查。
          doubleDash = true;
          // 取消此前待跳过的参数，确保紧随其后的路径接受检查。
          skip = false;
        } else {
          // 其他选项一律跳过下一普通参数，例如 ln -s 后的目标由 extractServerDirPath 单独校验。
          skip = true;
        }
        // 选项本身不作为待删路径。
        continue;
      }

      // 遇到需要略过的普通参数时，本轮不做挂载路径比较。
      if (skip) {
        // 只跳过一次，下一普通参数恢复检查。
        skip = false;
        continue;
      }

      // 在路径分量层面消去点和可折叠的上级引用，不访问实际文件。
      auto path = Path(arg).lexically_normal();
      // 缺少绝对起点就无法确认属于本挂载，立即拒绝命令。
      if (!path.is_absolute()) {
        XLOGF(CRITICAL,
              "Recursive remove with invalid args, cmdline = '{}', path '{}' is not absolute",
              fmt::join(args.begin(), args.end(), " "),
              path);
        return false;
      }

      // 缓存规范化挂载点，后续按完整分量比较以避免同名前缀误匹配。
      static const auto mountPoint = d.fuseMountpoint.lexically_normal();
      // 仅在配置了重挂载前缀时保留第二个允许的路径起点。
      static const auto remountPref =
          d.fuseRemountPref ? std::make_optional(d.fuseRemountPref->lexically_normal()) : std::nullopt;
      // 比较到第一个不同分量或任一路径末尾。
      auto [mpm, pm] = std::mismatch(mountPoint.begin(), mountPoint.end(), path.begin(), path.end());
      // 挂载点全部匹配才算落在该路径下。
      auto is3fs = mpm == mountPoint.end();
      // 主挂载点未命中时，再尝试可选的重挂载前缀。
      if (!is3fs && remountPref) {
        // 使用相同的逐分量规则核对备用前缀。
        auto [mpm2, pm2] = std::mismatch(remountPref->begin(), remountPref->end(), path.begin(), path.end());
        // 只有备用前缀完整耗尽才接受该路径。
        if (mpm2 == remountPref->end()) {
          // 把匹配位置切到备用前缀之后，本检查不再解析剩余部分。
          pm = pm2;
          // 标记该操作数属于允许的挂载范围。
          is3fs = true;
        }
      }
      // 两个前缀都不匹配时终止整个命令，后续不会发起删除。
      if (!is3fs) {
        XLOGF(CRITICAL,
              "Recursive remove with invalid args, cmdline = '{}', path '{}' not on this 3fs, mount {}, remount {}",
              fmt::join(args.begin(), args.end(), " "),
              path,
              mountPoint,
              OptionalFmt(remountPref));
        return false;
      }
    }
  }
  // 参数检查通过或未识别为 ln，仅表示允许继续解析实际链接目标。
  return true;
}
#endif
}  // namespace

#ifndef FUSE_READ_ONLY
// 把调用方看到的挂载绝对路径还原为服务端父目录和末级名称。
CoTask<Result<NameInode>> extractServerDirPath(const char *link, const meta::UserInfo &userInfo) {
  // 首次解析时固定规范化挂载点，作为优先剥离的路径前缀。
  static const auto mountPoint = d.fuseMountpoint.lexically_normal();
  // 另存可选重挂载前缀，允许两种本地路径指向同一服务端根。
  static const auto remountPref =
      d.fuseRemountPref ? std::make_optional(d.fuseRemountPref->lexically_normal()) : std::nullopt;

  // 先做词法规范化，再检查路径归属，避免直接拼接未折叠的上级分量。
  auto p = Path(link).lexically_normal();
  // 拒绝相对目标，不使用守护进程的当前目录补全。
  if (p.is_relative()) {
    // can only link to absolute paths starting with our own mount point
    co_return makeError(StatusCode::kInvalidArg, "link is not absolute");
  }

  // 同时取得挂载点的匹配终点和目标中剩余部分的起点。
  auto [mpm, pm] = std::mismatch(mountPoint.begin(), mountPoint.end(), p.begin(), p.end());
  // 只有整个挂载点都是目标前缀时，剩余迭代器才能直接使用。
  auto is3fs = mpm == mountPoint.end();
  // 主路径不符且存在备用前缀时再做一次匹配。
  if (!is3fs && remountPref) {
    // 分别保留备用前缀和目标路径各自的停止位置。
    auto [mpm2, pm2] = std::mismatch(remountPref->begin(), remountPref->end(), p.begin(), p.end());
    // 备用前缀匹配完整才可以替代主挂载点。
    if (mpm2 == remountPref->end()) {
      // 后续拼装服务端路径必须从实际命中的前缀之后开始。
      pm = pm2;
      // 记录已找到可剥离的挂载前缀。
      is3fs = true;
    }
  }

  // 不属于本挂载的目标直接返回参数错误，不向元数据服务查询。
  if (!is3fs) {
    co_return makeError(StatusCode::kInvalidArg,
                        fmt::format("link '{}' is not on this mount of 3fs, mount point '{}' remount prefix '{}'",
                                    link,
                                    mountPoint,
                                    remountPref.value_or("")));
  }

  // auto svrp = Path(pm, p.end());
  // 从服务端根开始构造路径，去掉仅客户端可见的挂载位置。
  auto svrp = Path("/");
  // 依次保留前缀之后的所有分量，直到目标路径结束。
  for (auto it = pm; it != p.end(); ++it) {
    // 按路径规则追加分量，维持原目录层次。
    svrp /= *it;
  }

  // 先拆出末级名字，删除和移动都按父目录加名称寻址。
  auto fn = svrp.filename();
  // 只对剩余父路径发起本阶段的属性查询。
  auto svrd = svrp.parent_path();
  // 尾部为点时需要再上移一级，避免把点本身当成待删名称。
  if (svrp.filename_is_dot()) {
    // 取原父路径的末级作为实际操作对象。
    fn = svrd.filename();
    // 相应地把查询路径退到该对象的父目录。
    svrd = svrd.parent_path();
  }

  // 从元数据根查询父路径，最后一个分量不跟随符号链接。
  auto res = co_await d.metaClient->stat(userInfo, meta::InodeId::root(), svrd, false);
  // 父路径查询失败时原样返回，不构造无效的父编号。
  CO_RETURN_ON_ERROR(res);

  // 把末级名称和父 inode 一起交给命令执行方。
  co_return NameInode{fn.native(), *res};
}
#endif

// 把链接创建翻译为递归删除，成功后返回短暂可读的链接结果。
CoTryTask<VirtAttrs> RmRfNode::symlink(meta::InodeId,
                                       const std::string &link,
                                       const std::string &name,
                                       const meta::UserInfo &userInfo,
                                       const VirtCaller &caller) {
  // 命令目录里的新名字不决定删除对象，实际路径来自链接目标。
  (void)name;
  // 取线程组编号供命令行校验和记录使用。
  auto tgid = caller.tgid;
#ifdef FUSE_READ_ONLY
  (void)link;
  (void)userInfo;
  (void)tgid;
  // 只读构建在节点内拒绝删除，不进入路径解析或元数据调用。
  co_return makeError(StatusCode::kReadOnlyMode, "read-only fuse build");
#else
  // 虚拟链接先于普通挂载只读检查分派，删除节点必须自行核对用户策略。
  if (d.userConfig.readonly(userInfo)) {
    co_return makeError(StatusCode::kReadOnlyMode, "fuse mounted read-only");
  }

  // 仅开启额外检查时读取并判断命令行，未通过则不解析目标。
  if (d.config->check_rmrf() && !check_rmrf(tgid)) {
    co_return makeError(StatusCode::kInvalidArg, "invalid rm-rf command line");
  }
  XLOGF(INFO, "Try to recursive remove {}, uid {}, cmdline {}", link, userInfo.uid, proc_cmdline(tgid));
  // the handler replies as soon as this returns, so the metric ends in this
  // function, after the invalidation below, not in a notifier task
  // 从路径解析开始记录命令耗时，包含回复前的源名称失效通知。
  auto guard = recordRemoval("rmrf_symlink", userInfo.uid.toUnderType());

  // 用链接目标和业务用户定位服务端父目录及待删名称。
  auto res = co_await extractServerDirPath(link.c_str(), userInfo);
  // 路径或父目录查询失败时按实际状态码记录本次操作。
  if (res.hasError()) guard.reportWithCode(res.error().code());
  // 错误直接交给上层，尚未发出 remove。
  CO_RETURN_ON_ERROR(res);
  // 拒绝删除根的直接子项，避免持有命令目录锁时再等根锁，与从根移入的锁序相反。
  if (res->inode.id == meta::InodeId::root()) {
    // The reply below waits for the parent's dentry invalidation, which takes the
    // parent's i_rwsem while the kernel still holds rm-rf's. The mount root is an
    // ancestor of rm-rf, so a rename from the root into rm-rf takes the two locks
    // in the opposite order.
    XLOGF(WARN, "Reject rm-rf symlink of top-level entry {}, uid {}", res->name, userInfo.uid);
    // 把锁序限制计为权限拒绝，和返回给调用者的状态保持一致。
    guard.reportWithCode(MetaCode::kNoPermission);
    co_return makeError(MetaCode::kNoPermission,
                        "rm-rf symlink cannot remove a direct child of the mount root; "
                        "rename it into 3fs-virt/rm-rf or use HF3FS_IOC_REMOVE");
  }
  // removeImpl 在重试循环外查一次目标编号，同名项若已换成其他编号，服务端返回 kNotFound。
  auto res2 = co_await d.metaClient->remove(userInfo, res->inode.id, res->name, true);
  // 保留目标查询或递归删除失败的状态码。
  if (res2.hasError()) guard.reportWithCode(res2.error().code());
  // 删除未确认成功时不发布临时链接，也不发送下面的成功通知。
  CO_RETURN_ON_ERROR(res2);

  // invalidate the removed dentry before the handler replies;
  // at most 1 thread may wait on lock
  // 应答前通知原父目录中的旧名称过期或失效，通知接口不向这里返回错误。
  notify_inval_entry(res->inode.id, res->name);
  // 记录删除命令成功，内核是否收到链接应答仍由上层处理。
  guard.succ();

  // 用源父编号派生临时编号，保留本次链接原文供 readlink 返回。
  auto attrs = makeVirtSymlink(meta::InodeId::rmRfTemporary(res->inode.id), link, 0777);
  {
    // record the one-shot before the entry reply hands the kernel its
    // reference; the matching forget settles it
    // 取得结果表写锁，与并发 getattr 和 forget 互斥，锁内不等待元数据请求。
    auto locked = oneShots_.wlock();
    // 同一父目录的命令复用一个槽，首次访问时计数为零。
    auto &slot = (*locked)[attrs.id];
    // 用最新目标覆盖旧属性，先前尚未归还的引用仍计入同一槽。
    slot.attrs = attrs;
    // 在上层发送链接应答之前预记一次查询引用。
    // 当前 symlink 应答路径未检查发送结果，交付失败时这里没有对应的引用回退。
    ++slot.nlookup;
  }
  // 离开写锁后交付属性，AsyncFuse 回复后另行失效命令名。
  co_return attrs;
#endif
}

// 按编号区分永久目录和仍在引用期内的删除结果。
CoTryTask<VirtAttrs> RmRfNode::getattr(meta::InodeId ino, const meta::UserInfo &ui) {
  // 固定目录本身无需在临时结果表中登记。
  if (ino == meta::InodeId::rmRf()) {  // the dir this node is exposed as
    // 允许用户向命令目录创建链接或移入条目。
    co_return makeVirtDir(ino, 0777);
  }
  {
    // 读锁覆盖查表和属性复制，避免并发替换目标或删除槽位。
    auto locked = oneShots_.rlock();
    // 只查询已有记录，未知编号不会凭空创建计数。
    auto it = locked->find(ino);
    // 命中时返回该父目录最近一次记录的链接属性。
    if (it != locked->end()) {
      co_return it->second.attrs;
    }
  }
  // 记录已释放或从未登记时返回不存在，不再按路径访问已删除对象。
  co_return co_await VirtNode::getattr(ino, ui);  // not a recorded one-shot: kNotFound
}

// 合并处理内核对同一临时编号归还的多次查询引用。
CoTask<void> RmRfNode::forget(meta::InodeId ino, uint64_t n) {
  // 在同一写锁内完成查找、扣减和可能的删除，避免覆盖并发新增的引用。
  auto locked = oneShots_.wlock();
  // 未登记的临时编号只查不插入。
  auto it = locked->find(ino);
  // clamp instead of underflowing: forgets of the unrecorded mv: reply
  // symlink can land on a recorded rm-rf id (both derive their id from the
  // same parent dir)
  // 同一父目录的 mv: 应答未记账却共用编号，扣减上限只防止下溢，无法区分归还的是哪次命令。
  if (it != locked->end() && (it->second.nlookup -= std::min(it->second.nlookup, n)) == 0) {
    // 计数归零就删除文本，直到同编号再次登记前，getattr 都会返回未找到。
    locked->erase(it);
  }
  co_return;
}

// 把移入命令目录解释为直接递归删除源项，不建立实际目标目录项。
CoTryTask<void> RmRfNode::renameInto(meta::InodeId srcParent,
                                     const std::string &srcName,
                                     const std::string &,
                                     const meta::UserInfo &userInfo) {
#ifdef FUSE_READ_ONLY
  // unreachable: rename isn't registered in read-only builds; kept for symmetry
  (void)srcParent;
  (void)srcName;
  (void)userInfo;
  // 只读构建不注册重命名入口，保留防御性的只读返回。
  co_return makeError(StatusCode::kReadOnlyMode, "read-only fuse build");
#else
  // 单独统计移入式删除，回复后的目标名称失效由上层排队。
  auto guard = recordRemoval("rmrf_rename", userInfo.uid.toUnderType());
  // 直接用源父编号和源名删除，无需在应答前失效源名称，因此也接受根的直接子项。
  auto res = co_await d.metaClient->remove(userInfo, srcParent, srcName, true);
  // 按客户端结果记录成功或具体失败码。
  guard.reportWithCode(res.hasError() ? res.error().code() : StatusCode::kOK);
  // 失败时交给上层回复错误，不触发成功后的目标名失效。
  CO_RETURN_ON_ERROR(res);
  // 只返回成功状态，无需创建链接属性或预记临时引用。
  co_return Void{};
#endif
}

}  // namespace hf3fs::fuse
