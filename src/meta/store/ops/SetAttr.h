#include <algorithm>
#include <cmath>
#include <compare>
#include <folly/ScopeGuard.h>
#include <folly/lang/Ordering.h>
#include <folly/logging/xlog.h>
#include <limits>
#include <linux/fs.h>
#include <memory>
#include <optional>
#include <sys/stat.h>
#include <type_traits>

#include "common/kv/ITransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "fbs/meta/Schema.h"
#include "fbs/meta/Service.h"
#include "meta/base/Config.h"
#include "meta/service/MetaOperator.h"
#include "meta/store/ClientTime.h"
#include "meta/store/Inode.h"
#include "meta/store/Utils.h"

namespace hf3fs::meta::server {

// 单次事务和按编号批处理共用属性规则，校验、修改内存副本与实际写回分开执行。
class SetAttr {
 public:
  // 按修改前的 inode 判断整组属性能否一起应用，任一检查失败都不改动对象。
  static Result<Void> check(const Inode &inode, const SetAttrReq &req, const Config &config, bool protectedDirectory) {
    // 先检查时间、目录布局和标志位范围，拒绝不受支持的属性值。
    RETURN_ON_ERROR(req.valid());
    // 普通文件还要检查已有文件属性，避免在异常布局上继续扩展条带。
    if (inode.isFile()) RETURN_ON_ERROR(inode.asFile().valid());
    // 客户端缺少目标所需特性时拒绝修改，防止按不兼容的布局解释对象。
    RETURN_ON_ERROR(req.checkInodeFeatures(inode));

    // 受保护的回收目录必须保留零号属主、零号组和不可变标志。
    if (protectedDirectory && ((req.uid && *req.uid != Uid(0)) || (req.gid && *req.gid != Gid(0)) ||
                               (req.iflags && !(*req.iflags & FS_IMMUTABLE_FL)))) {
      // 即使特权调用者也不能通过属性接口解除这组保护。
      return makeError(MetaCode::kNoPermission, "GC system directories must remain root-owned and immutable");
    }

    // permission check for setPermission
    // 树根只要指定模式、属主或属组就拒绝，即使请求值与现值相同。
    if (inode.id.isTreeRoot() && (req.perm || req.uid || req.gid)) {
      XLOGF(WARN, "Don't allow change permission of tree root {}, request {}!", inode.id, req);
      return makeError(MetaCode::kNoPermission, fmt::format("Don't allow change permission of {}", inode.id));
    }
    // 仅在标志位实际变化时检查开关与修改者身份。
    if (req.iflags.has_value() && *req.iflags != inode.acl.iflags) {
      // 区分从未启用到启用链分配的变化，清除该位不受此开关限制。
      auto setChainAllocation = !(inode.acl.iflags & FS_CHAIN_ALLOCATION_FL) && (*req.iflags & FS_CHAIN_ALLOCATION_FL);
      // 未开放链分配时，任何调用者都不能新设该位。
      if (setChainAllocation && !config.iflags_chain_allocation()) {
        return makeError(MetaCode::kNoPermission, "FS_CHAIN_ALLOCATION_FL disabled");
      }
      // 异或得到本次新增或清除的全部位，未变化的标志不参与授权。
      auto changed = *req.iflags ^ inode.acl.iflags;
      // 属主可改大文件标志，配置还可允许其切换不可变标志。
      auto ownerChangeable = config.allow_owner_change_immutable() ? (uint32_t)(FS_HUGE_FILE_FL | FS_IMMUTABLE_FL)
                                                                   : (uint32_t)(FS_HUGE_FILE_FL);
      // 特权用户直接通过身份检查，普通属主只能改变允许集合内的位。
      auto permCheck = req.user.isRoot() || (req.user.uid == inode.acl.uid && changed == (changed & ownerChangeable));
      // 混入任一未授权的变化就拒绝整组标志更新。
      if (!permCheck) {
        // NOTE: only allow root user set inode flags, file owner can use chattr +/- i, or set FS_HUGE_FILE_FL
        return makeError(MetaCode::kNoPermission, "only root can set iflags");
      }
      // 单独记录不可变位的切换，便于追踪保护状态的变化。
      XLOGF_IF(CRITICAL, (changed & FS_IMMUTABLE_FL), "Request {} change immutable flag", req);
    }
    // 普通非属主只能传入原模式，真正改变模式需要属主或特权身份。
    if (req.perm.has_value() && *req.perm != inode.acl.perm && !req.user.isRoot() && req.user.uid != inode.acl.uid) {
      // man 2 chmod: The effective UID of the calling process must match the owner of the file, or the process must be
      // privileged (Linux: it must have the CAP_FOWNER capability).
      return makeError(MetaCode::kNoPermission, "no perm to set perm");
    }
    // 依据原属主和服务端授予的能力识别受限转让。
    const bool transfer = chownTransfer(inode, req);
    // 只有非特权属主使用转让能力时才需额外限制接收者。
    if (transfer) {
      // 服务层未确认接收者为合格注册用户时拒绝转让。
      if (!req.transferTarget) {
        return makeError(MetaCode::kNoPermission,
                         "chown-transfer only to a registered user without root, admin or chown-transfer");
      }
      // The new owner must not gain privileges from the transferring user: no set-ID bits, see permAfterSetPermission.
      // 禁止在转让的同一请求中显式授予设置用户或组身份的执行位。
      if (req.perm && (*req.perm & (S_ISUID | S_ISGID))) {
        return makeError(MetaCode::kNoPermission, "chown-transfer can't set set-ID bits");
      }
    }
    // 真正更换属主需要特权或满足前述转让条件，重复原编号不触发此限制。
    if (req.uid.has_value() && *req.uid != inode.acl.uid && !req.user.isRoot() && !transfer) {
      // Only a privileged process (Linux: one with the CAP_CHOWN capability) may change the owner of a file.
      return makeError(MetaCode::kNoPermission, "no perm to set uid");
    }
    // 非特权改组必须由原属主发起，目标组须属于本人或本次转让的接收者。
    if (req.gid.has_value() && *req.gid != inode.acl.gid && !req.user.isRoot() &&
        (req.user.uid != inode.acl.uid ||
         !(req.user.inGroup(*req.gid) || (transfer && req.transferTarget->inGroup(*req.gid))))) {
      // The owner of a file may change the group of the file to any group of which that owner is a member.  A
      // privileged process (Linux: with CAP_CHOWN) may change the group arbitrarily. A transfer may also choose a
      // group of the new owner.
      return makeError(MetaCode::kNoPermission, "no perm to set gid");
    }

    // permission check for utimes
    // To set both file timestamps to the current time (i.e., times is NULL, or both tv_nsec fields specify UTIME_NOW),
    // either:
    //   1. the caller must have write access to the file;
    //   2. the caller's effective user ID must match the owner of the file; or
    //   3. the caller must have appropriate privileges.
    // NOTE: SETATTR_TIME_NOW (-1us) stands for UTIME_NOW
    // 仅保留写权限判定结果，因为属主或特权身份也可以授权更新时间。
    auto cond1 = inode.acl.checkPermission(req.user, AccessType::WRITE).hasValue();
    // 属主身份以修改前的 ACL 为准，不能借本次改属主自行授权。
    auto cond2 = req.user.uid == inode.acl.uid;
    // 特权用户也可以直接指定时间值。
    auto cond3 = req.user.isRoot();
    // 两个时间字段均省略时不额外要求更新时间的权限。
    if (req.atime || req.mtime) {
      // 任一字段提供具体时间就按显式设时检查，另一个字段用当前时间也不例外。
      if ((req.atime && req.atime != SETATTR_TIME_NOW) || (req.mtime && req.mtime != SETATTR_TIME_NOW)) {
        // To make any change other than setting both timestamps to the current time (i.e., times is not NULL, and
        // neither tv_nsec field is UTIME_NOW and neither tv_nsec field is UTIME_OMIT), either condition 2 or 3 above
        // must apply.
        // 仅有写权限不能把文件时间设置为指定值。
        if (!cond2 && !cond3) {
          return makeError(MetaCode::kNoPermission);
        }
      } else {
        // 所有提供的字段都请求当前时间时，写权限、属主或特权满足一项即可。
        if (!cond1 && !cond2 && !cond3) {
          return makeError(MetaCode::kNoPermission);
        }
      }
    }

    // permission check for setLayout
    // 请求设置的是目录布局，不能通过这个字段替换已有文件的数据布局。
    if (req.layout) {
      // 非目录返回类型错误，避免访问不对应的目录属性。
      if (!inode.isDirectory()) {
        return makeError(MetaCode::kNotDirectory, "setLayout but not directory");
      }
      // 数据块按建目录时固定的布局寻址，修改后会破坏已有块的定位。
      if (inode.asDirectory().isBlobDir()) {
        // blob chunk ids are addressed through the layout fixed at mkdir, changing it would break addressing
        return makeError(StatusCode::kNotSupported, "blob dir layout is immutable");
      }
      // 修改普通目录布局还要求对该目录有写权限。
      RETURN_ON_ERROR(inode.acl.checkPermission(req.user, AccessType::WRITE));
    }

    // 外层可选值表示请求修改物理大小，清除已有记录同样要检查写权限。
    if (req.physicalSize) {
      // 物理大小保存在文件属性中，不能应用于目录或链接。
      if (!inode.isFile()) {
        return makeError(MetaCode::kNotFile, "setPhysicalSize but not file");
      }
      // 按现有 ACL 检查写权限，不能依赖同一请求即将赋予的权限。
      RETURN_ON_ERROR(inode.acl.checkPermission(req.user, AccessType::WRITE));
    }

    // 非零动态条带请求需要普通文件，确保应用阶段可以读取文件布局。
    if (!inode.isFile() && req.dynStripe) {
      return makeError(MetaCode::kNotFile, "extend dynStripe but not file");
    }

    // 校验通过后调用方才可修改快照副本。
    return Void{};
  }

  // 在已校验的副本上合并字段，返回调用方是否需要保存 inode。
  static bool apply(Inode &inode,
                    const SetAttrReq &req,
                    Duration resolution,
                    uint32_t stripeGrowth,
                    Duration maxAhead,
                    bool userGroupsTrusted) {
    // now we can do update.
    // 逐项累积写回需求，后续字段即使在已有变化时也必须执行。
    bool dirty = false;
    // 为本次自动时间和状态变更取同一个样本，显式时间另行处理。
    auto now = nowTime(inode, req, UtcClock::now(), resolution, maxAhead);

    // setPermission, judged against the owner before the change
    // 在替换属主前判定转让，之后再比较将丢失原始身份关系。
    const bool transfer = chownTransfer(inode, req);
    // 仅覆盖请求中明确提供且不同的 inode 标志。
    dirty |= update(inode.acl.iflags, req.iflags);
    // 先按旧属主和最终属组计算有效模式，再更新身份字段。
    dirty |= update(inode.acl.perm, permAfterSetPermission(inode, req, userGroupsTrusted));
    // 将已获授权的新属主写入 ACL，省略时保留原值。
    dirty |= update(inode.acl.uid, req.uid);
    // 独立应用属组变化，避免只改属主时连带替换属组。
    dirty |= update(inode.acl.gid, req.gid);
    // 仅首次受限转让记录来源，再转让时保留最初的属主。
    if (transfer && !inode.originalOwner) {
      // 记录发起转让的用户，此时 ACL 中可能已经是接收者。
      inode.originalOwner = req.user.uid;
      // 来源信息也属于需要持久化的 inode 状态。
      dirty = true;
    }
    // setLayout
    // 校验阶段已排除非目录和布局固定的目录。
    if (req.layout.has_value()) {
      // 只有目录布局与请求值不同时才因此要求写回。
      dirty |= update(inode.asDirectory().layout, req.layout);
    }
    // utimes
    // 访问时间可单独省略、显式指定或使用本次时间样本。
    dirty |= setTime(inode.atime, req.atime, now, resolution);
    // 修改时间独立处理，不能因访问时间已变化而跳过。
    dirty |= setTime(inode.mtime, req.mtime, now, resolution);
    // utimens is an event even for unchanged values: it may absorb pending writes. Permission
    // checks already cover every supplied time; unchanged chmod/chown retain their existing policy.
    // 显式设时即使数值相同也触发状态变更，后面的单纯条带扩展不计入此判断。
    auto ctimeEvent = dirty || req.atime.has_value() || req.mtime.has_value();

    // extend
    // 只有启用动态宽度且请求更宽时才扩展，零宽度表示已使用完整布局。
    if (req.dynStripe && inode.asFile().dynStripe && inode.asFile().dynStripe < req.dynStripe) {
      // 类型约束应由校验阶段保证，违反时属于内部错误。
      XLOGF_IF(FATAL, !inode.isFile(), "inode {} is not file", inode);

      // 布局给出条带宽度上限和渐进式映射规则。
      const auto &layout = inode.asFile().layout;
      // 从当前有效宽度开始计算，避免缩窄已有数据的寻址范围。
      auto dynStripe = inode.asFile().dynStripe;
      // 渐进式布局必须按持久化的增长因子选择合法宽度。
      if (layout.progressiveStripe()) {
        // Share the validated growth rule instead of duplicating a loop which
        // could fail to terminate for corrupt persisted G=0/1.
        // 共用布局校验和向上取整逻辑，结果不超过布局上限。
        dynStripe = layout.roundStripe(req.dynStripe);
      } else {
        // 普通布局将增长倍数下限设为二，确保每轮都会推进。
        const auto growth = std::max(2u, stripeGrowth);
        // 逐轮扩到覆盖请求宽度或达到布局上限，超大的请求不会无限扩展。
        while (dynStripe < std::min(req.dynStripe, layout.stripeSize)) {
          // 先用六十四位乘法计算下一档，再截到允许的最大宽度。
          dynStripe = std::min<uint64_t>(uint64_t(dynStripe) * growth, layout.stripeSize);
        }
      }
      // 取整后宽度未变时不单独触发写回。
      dirty |= update(inode.asFile().dynStripe, dynStripe);
    }

    // setRealLength
    // 只更新普通文件的物理大小，逻辑文件长度不在这里修改。
    if (req.physicalSize && inode.isFile()) {
      // 只有物理大小实际变化才额外触发状态时间更新。
      ctimeEvent |= inode.asFile().physicalSize != req.physicalSize.value();
      // 内层空值清除物理大小记录，显式零则保留一个已知的零字节值。
      inode.asFile().physicalSize = req.physicalSize.value();
      // 指定物理大小就要求写回，即使新旧数值相同。
      dirty = true;
    }

    // 只有前面识别出的属性或设时事件才推进状态时间。
    if (ctimeEvent) {
      // 自动时间即使遇到时钟回退也不倒退。
      advanceAuto(inode.ctime, now);
      // 将仅有状态时间变化的情况也纳入持久化。
      dirty = true;
    }
    // 由单次操作或批处理决定何时把变更写入事务。
    return dirty;
  }

  // A user with the chown-transfer capability (flat::UserCapabilities) transferring an inode of any type it owns to
  // another user: the one chown a non-root caller may do. The target must be in `req.transferTarget`, validated by
  // MetaOperator::setAttr. The transferred inode drops its set-ID bits and records the transferring user in
  // `originalOwner`; that user loses ownership, so it can't repeat or undo the transfer.
  // 判断是否由具有转让能力的非特权属主把自己的对象交给另一用户。
  static bool chownTransfer(const Inode &inode, const SetAttrReq &req) {
    // 省略属主、重复原属主或由特权用户操作均不走受限转让。
    return req.uid && *req.uid != inode.acl.uid && !req.user.isRoot() &&
           req.user.capabilities.has(flat::UserCapabilities::kChownTransfer) && req.user.uid == inode.acl.uid;
  }

  // S_ISGID with S_IXGRP grants the group on execution; without S_IXGRP it marks mandatory locking and grants nothing.
  // 仅当组执行位和设置组身份位同时存在时，执行才可能获得文件所属组身份。
  static bool execSetGid(Permission perm) { return (perm & (S_ISGID | S_IXGRP)) == (S_ISGID | S_IXGRP); }

  // Drop the set-ID bits that grant privileges on execution: S_ISUID and an executable S_ISGID. The sticky bit stays.
  // 清除执行时可提升身份的模式位，保留粘滞位和不授予执行特权的组标记。
  static Permission dropPrivileges(Permission perm) {
    // 用户身份位一律清除，组身份位仅在组可执行时清除。
    return Permission(perm & ~(S_ISUID | (execSetGid(perm) ? S_ISGID : 0)));
  }

  // A data change (writable open, truncate) of a regular file by a non-root user, the owner included, drops the
  // privileges like Linux file_remove_privs without CAP_FSETID, a mode change and so a ctime event. Writes bypass
  // meta, so the writable open stands for them. Returns whether the inode changed.
  // 写打开或截断代表数据修改，普通用户即使是属主也可能失去执行特权位。
  static bool killPrivileges(Inode &inode, const flat::UserInfo &user, UtcTime now) {
    // 非文件、特权写入或无需清位时均不额外更新状态时间。
    if (!inode.isFile() || user.isRoot() || !update(inode.acl.perm, dropPrivileges(inode.acl.perm))) return false;
    // 模式已改变，必须同时反映在状态变更时间中。
    advanceAuto(inode.ctime, now);
    // 通知写打开或截断的调用方保存修改后的属性。
    return true;
  }

  // Group-based stripping needs the caller's groups, trusted only from the user store (Config::userGroupsTrusted).
  // Otherwise the mode is kept, leaving the decision to the kernel for FUSE requests.
  // 只有可信组信息才能用来认定调用者不属于目标组。
  static bool outsideGroup(const flat::UserInfo &user, Gid gid, bool userGroupsTrusted) {
    // 组来源不可信或调用者为特权用户时不据此剥夺组身份位。
    return userGroupsTrusted && !user.isRoot() && !user.inGroup(gid);
  }

  // A file inheriting the group of a set-group-ID directory keeps S_ISGID with S_IXGRP only if its creator is root or
  // a member of that group, like Linux mode_strip_sgid. Directories always inherit S_ISGID (see Mkdirs).
  // 创建文件继承父目录属组时，按创建者的组资格修正执行模式。
  static Permission inheritedGroupPerm(Permission perm, Gid gid, const flat::UserInfo &user, bool userGroupsTrusted) {
    // 没有可提权的组执行组合或无法认定组外身份时保留原模式。
    if (!execSetGid(perm) || !outsideGroup(user, gid, userGroupsTrusted)) return perm;
    // 组外创建者不能借继承的属组获得该组的执行身份。
    return Permission(perm & ~S_ISGID);
  }

  // The mode after a setPermission request, following Linux chown/chmod:
  // - chown/chgrp of a regular file by root or the owner drops the privileges, even with unchanged IDs (Linux treats
  //   root like other users here); a mode in the same request replaces the current one, like chown then chmod.
  //   check() also lets other users pass unchanged IDs, which stay without effect.
  // - chmod by a non-root owner outside the resulting group drops S_ISGID. check() lets a non-owner pass only an
  //   unchanged mode, which is kept.
  // 计算组合改属主、改组和改模式后的权限，空结果表示保持原模式。
  static std::optional<Permission> permAfterSetPermission(const Inode &inode,
                                                          const SetAttrReq &req,
                                                          bool userGroupsTrusted) {
    // 此处必须读取旧属主，后续更新 ACL 后再判断会改变授权语义。
    const bool owner = req.user.uid == inode.acl.uid;
    // 受限转让优先于普通改模式规则，适用于所有 inode 类型。
    if (chownTransfer(inode, req)) {
      // Whatever the inode type, a transferred inode carries no set-ID bit; check() rejects them in `req.perm`.
      // 在请求模式或原模式上同时清掉两种身份位，包括不可执行的组身份位。
      return Permission(req.perm.value_or(inode.acl.perm) & ~(S_ISUID | S_ISGID));
    }
    // 显式模式覆盖通常由改属主或改组引起的清位结果。
    if (req.perm) {
      // 属主改模式时按修改后的组判断成员资格，未指定新组则沿用旧组。
      if (owner && outsideGroup(req.user, req.gid.value_or(inode.acl.gid), userGroupsTrusted)) {
        // 对可信的非特权组外属主清除组身份位，即使未设置组执行位。
        return Permission(*req.perm & ~S_ISGID);
      }
      // 其他已通过校验的显式模式按请求保留。
      return req.perm;
    }
    // 属主或特权用户给普通文件指定身份字段时，即使编号不变也清除执行特权。
    if ((req.uid || req.gid) && inode.isFile() && (owner || req.user.isRoot())) return dropPrivileges(inode.acl.perm);
    // 未触发改模式规则，不向通用更新函数提供新值。
    return std::nullopt;
  }

  // One operation sample for NOW fields and ctime, independent of explicit atime/mtime values.
  // Keep the existing client-clock eligibility policy; fallback samples already have meta granularity.
  // 为自动时间选择允许的客户端样本或按服务端精度取整的本地时钟。
  static UtcTime nowTime(const Inode &inode,
                         const SetAttrReq &req,
                         UtcTime now,
                         Duration resolution,
                         Duration maxAhead) {
    // 只有原属主或特权用户可为普通文件提供自动时间样本。
    auto ownerOrRoot = req.user.isRoot() || req.user.uid == inode.acl.uid;
    // 缺少客户端时间或目标不合条件时使用服务端时间。
    return req.clientTime && inode.isFile() && ownerOrRoot
               // 允许延迟到达的旧样本，超前超过配置上限则回退到服务端时间。
               ? checkedClientTime(*req.clientTime, now, maxAhead, "utimes", resolution)
               // 本地样本按元数据服务配置的时间粒度取整。
               : now.castGranularity(resolution);
  }

  // Explicit times are floored to resolution, the client clock sample is kept at 1us.
  // 按设时语义更新单个字段，返回存储值是否发生变化。
  static bool setTime(UtcTime &v, std::optional<UtcTime> nv, UtcTime timeNow, Duration resolution) {
    // 未指定该字段时保留原时间。
    if (!nv) {
      return false;
    }
    // 当前时间标记复用统一样本，显式值按配置粒度向下取整。
    auto t = *nv == SETATTR_TIME_NOW ? timeNow : nv->castGranularity(resolution);
    // 取整后相同时不改字段，外层仍可把设时请求计为状态事件。
    if (t == v) {
      return false;
    }
    // 显式设时允许向过去调整，与自动递增时间的规则不同。
    v = t;
    return true;
  }

  // Advance one timestamp by at least 1us, saturating at the representable maximum. Data writes
  // use this independently for mtime/ctime, except for the selective future-mtime recovery path.
  // 自动变更以微秒为单位单调推进，达到可表示上限后饱和。
  static void advanceAuto(UtcTime &v, UtcTime sample) {
    // 将旧值转换到实际用于比较和递增的微秒单位。
    auto us = v.toMicroseconds();
    // 最大值不再加一，避免有符号整数溢出。
    auto next = us == std::numeric_limits<int64_t>::max() ? us : us + 1;
    // 样本过旧时仍向前推进一个微秒，样本更新时直接采用样本。
    v = std::max(sample, UtcTime::fromMicroseconds(next));
  }

  // Parent directory mtime/ctime after an entry change, at most once per granularity (0: never). Both
  // take the meta clock sample and the throttle looks at the older one, so neither an explicit future
  // mtime nor any client clock can stop the updates. Unlike POSIX, which sets mtime to now, an explicit
  // future mtime is kept: entry changes advance it, never lower it. Returns whether the parent changed.
  // 目录项增删或改名后按配置节流，返回父目录是否需要写回。
  static bool touchParent(Inode &parent, UtcTime now, Duration granularity) {
    // 把节流间隔转换为与时间戳一致的微秒数。
    auto gran = granularity.asUs().count();
    // 以两个时间中较早的一个判断，避免单个未来时间阻止另一个更新。
    auto oldest = std::min(parent.mtime, parent.ctime).toMicroseconds();
    // 非正间隔禁用更新，未满间隔也跳过，恰好到边界则继续。
    if (gran <= 0 || oldest > now.toMicroseconds() - gran) {
      return false;
    }
    // 按目录内容变动推进修改时间，保留显式设置的未来值。
    advanceAuto(parent.mtime, now);
    // 状态时间独立推进，不能用修改时间直接覆盖。
    advanceAuto(parent.ctime, now);
    return true;
  }

  // 在目录项变更所属的事务内按需保存父目录时间。
  static CoTryTask<void> touchParent(IReadWriteTransaction &txn, Inode &parent, UtcTime now, Duration granularity) {
    // 节流命中时省去父目录冲突登记和写入。
    if (touchParent(parent, now, granularity)) {
      // 防止用快照中的父目录覆盖并发改动。
      CO_RETURN_ON_ERROR(co_await parent.addIntoReadConflict(txn));
      // 时间和目录项由同一事务提交，写入失败向调用者传播。
      CO_RETURN_ON_ERROR(co_await parent.store(txn));
    }
    // 未到更新时间或已成功暂存都允许外层继续。
    co_return Void{};
  }

  // The read sample of a sync/close, kept at 1us. atime is best-effort: a plain max, no ctime event.
  // 同步或关闭时合并读操作的访问时间样本，不额外触发状态变更。
  static bool updateAtime(UtcTime &v, std::optional<UtcTime> sample) {
    // 无样本或样本不晚于现值时跳过，避免乱序上报导致时间倒退。
    if (!sample || *sample <= v) {
      return false;
    }
    // 保留较新的微秒样本，调用方据返回值决定是否写回。
    v = *sample;
    return true;
  }

  // 可选字段用缺省值表达不修改，供多个属性共享写回判断。
  template <typename T>
  static bool update(T &v, std::optional<T> nv) {
    // 时间类型必须使用专门规则，不能绕过精度和当前时间标记处理。
    static_assert(!std::is_same_v<T, UtcTime>);
    // 只有明确给出的不同值才修改目标。
    if (nv.has_value() && nv != v) {
      // 解包后复制到目标，并向调用方报告变化。
      v = *nv;
      return true;
    } else {
      // 缺省与重复赋值都不产生额外写回需求。
      return false;
    }
  }

  // 对已经计算出的确定值比较后赋值，供清权限位或调整条带宽度使用。
  template <typename T>
  static bool update(T &v, T nv) {
    // 只有最终值不同才需要把变化合并到写回标志。
    if (nv != v) {
      // 用计算后的完整值替换旧字段。
      v = nv;
      return true;
    } else {
      // 重复应用同一值不会单独触发写回。
      return false;
    }
  }

  // 将权限变更的审计事件和追踪加入调用方操作的队列。
  static void addEvent(auto &op, const SetAttrReq &req, const Inode &inode) {
    // 以请求是否指定权限字段为准，纯设时或条带扩展不生成权限事件。
    if (req.uid || req.gid || req.perm || req.iflags) {
      // 记录目标、请求来源和完整结果 ACL，反映清除特权位之后的实际权限。
      auto &event = op.addEvent(Event::Type::SetPermission)
                        .addField("inode", inode.id.toHexString())
                        .addField("user", req.user.uid)
                        .addField("host", req.client.hostname)
                        .addRequestIps(req)
                        .addField("perm", serde::toJsonString(inode.acl));
      // 存在转让来源时附带最初属主，区别于当前操作用户。
      if (inode.originalOwner) event.addField("originalOwner", inode.originalOwner->toUnderType());
      // 追踪使用同一结果 ACL，并由操作对象补入请求来源信息。
      op.addTrace(MetaEventTrace{.eventType = Event::Type::SetPermission,
                                 .inodeId = inode.id,
                                 .userId = req.user.uid,
                                 .client = req.client,
                                 .extraInfo = serde::toJsonString(inode.acl)},
                  req);
    }
  }
};

}  // namespace hf3fs::meta::server