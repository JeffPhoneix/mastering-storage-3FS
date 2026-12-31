#include "UserConfig.h"

#include "fbs/meta/Common.h"

namespace hf3fs::fuse {
// 在挂载客户端初始化期间建立用户表，并把全局配置变动同步到已登记用户。
void UserConfig::init(FuseConfig &config) {
  // 保存借用地址，未建槽的用户直接读取这个对象。
  config_ = &config;
  // UID 从零开始且包含 max_uid，预留最后一个合法下标。
  configs_.reset(new AtomicSharedPtrTable<LocalConfig>(config.max_uid() + 1));

  // 在首次收到配置回调前就为系统并发参数的范围检查准备基准。
  storageMaxConcXmit_ = config.storage().net_client().rdma_control().max_concurrent_transmission();

  // 全局配置在自身更新锁内调用此回调，守卫由 stop 释放。
  onConfigUpdated_ = config.addCallbackGuard([&config = config, this] {
    // 系统键写入也触发此回调，下一次预检的两倍上限随之变化。
    storageMaxConcXmit_ = config.storage().net_client().rdma_control().max_concurrent_transmission();

    // 持锁遍历已建槽用户，阻止 setConfig 同时插入用户或追加待重放的记录。
    std::lock_guard lock(userMtx_);
    // 只重建已建立本地配置的 UID，其他用户会直接读取新全局值。
    for (auto u : users_) {
      // 按 UID 载入共享指针，在本轮赋值结束前持有本地对象。
      auto lconf = configs_->table[u.toUnderType()].load();
      // 登记项若没有对应对象就跳过，继续刷新其余用户。
      if (!lconf) {
        continue;
      }

      // 每轮从新的全局值复制，避免把上一个用户的覆盖带给下一个用户。
      FuseConfig conf2 = config;

      // 在用户表锁内再锁定当前副本，直到覆盖重放和赋值完成才释放内锁。
      std::lock_guard lock2(lconf->mtx);
      // 覆盖按记录顺序整批试写，失败时忽略错误并沿用全局副本，记录保留到下次回调再试。
      conf2.atomicallyUpdate(lconf->updatedItems, true);
      // 全局只读优先于历史记录中允许写入的用户设置。
      if (config.readonly()) {
        // 强制本次副本只读，保留原覆盖记录供以后再次重放。
        conf2.set_readonly(true);
      }
      // 原地赋值保留已借出的引用，未取 userMtx_ 的请求逐字段读取时可能跨越这次刷新。
      lconf->config = std::move(conf2);
    }
  });
}

// 将虚拟文件名拆成键类别和类别内下标，拒绝白名单外的配置路径。
Result<std::pair<bool, int>> UserConfig::parseKey(const char *key) {
  // 只把以 sys. 开头的名称送入挂载级白名单。
  if (!strncmp(key, "sys.", 4)) {
    // 跳过四字节前缀，按完整配置路径精确查找。
    auto it = std::find(systemKeys.begin(), systemKeys.end(), key + 4);
    // 真正存在的配置项如果未开放给虚拟目录，同样不能访问。
    if (it == systemKeys.end()) {
      // 返回参数错误，防止未知系统键进入全局更新路径。
      return makeError(StatusCode::kInvalidArg, fmt::format("no such system key or key not customizable {}", key));
    } else {
      // 系统键从零开始编号，生成 inode 时无需跨过其他键。
      return std::make_pair(true, it - systemKeys.begin());
    }
  // 系统前缀不匹配时再识别按用户生效的 usr. 前缀。
  } else if (!strncmp(key, "usr.", 4)) {
    // 只在用户白名单里找后缀，不能借用户前缀操作系统项。
    auto it = std::find(userKeys.begin(), userKeys.end(), key + 4);
    // 用户列表中无此项时拒绝查询和更新。
    if (it == userKeys.end()) {
      // 把原始带前缀名称放入错误信息以定位无效输入。
      return makeError(StatusCode::kInvalidArg, fmt::format("no such user key or key not customizable {}", key));
    } else {
      // 返回用户列表内的相对下标，生成 inode 时再加系统项数量。
      return std::make_pair(false, it - userKeys.begin());
    }
  } else {
    // 未显式指定作用域时拒绝请求，不猜测应修改哪份配置。
    return makeError(StatusCode::kInvalidArg, fmt::format("key {} has to be prefixed with 'sys.' or 'usr.'", key));
  }
}

// 执行 SetConfNode 交来的符号链接命令，链接名选键，链接目标提供值。
Result<VirtAttrs> UserConfig::setConfig(const char *key, const char *val, const meta::UserInfo &ui) {
  // 在改变配置前同时确认键的作用范围和允许访问的下标。
  auto kres = parseKey(key);
  // 无效名称直接回传给虚拟节点，不分配用户槽位。
  RETURN_ON_ERROR(kres);
  // 后续配置接口接收不含 sys. 或 usr. 的路径，原字符串仍由调用者持有。
  key += 4;

  // 类别决定更新目标，下标用于构造成功应答的虚拟 inode。
  auto [isSys, kidx] = *kres;
  XLOGF(DBG, "key {} is sys {} idx {}", key - 4, isSys, kidx);

  // 系统项直接更新挂载全局对象，不在这里取得回调也要申请的用户表锁。
  if (isSys) {
    // 只给存储网络的 RDMA 并发数增加相对当前系统值的限制。
    if (!strcmp(key, "storage.net_client.rdma_control.max_concurrent_transmission")) {
      // 先用整数转换做范围预检，实际更新仍会解析原始文本。
      auto n = atoi(val);
      // 拒绝非正数以及超过最近全局并发数两倍的请求，等于两倍允许继续。
      if (n <= 0 || n > 2 * storageMaxConcXmit_) {
        // 预检失败就返回参数错误，不进入配置更新和回调。
        return makeError(
            StatusCode::kInvalidArg,
            fmt::format(
                "invalid value '{}' for key '{}', possible reason is it is larger than twice of system setting {}",
                val,
                key - 4,
                storageMaxConcXmit_.load()));
      }
    }

    // 试写失败直接返回错误，正式写入会同步重放各用户覆盖，若正式写入失败则触发致命日志。
    RETURN_ON_ERROR(config_->atomicallyUpdate({std::make_pair(key, val)}, true));
    // 以原始值和调用者身份构造命令回执，SetConfNode 会将目录项缓存时间置零。
    return makeVirtSymlink(configIid(true, kidx), val, 0400, ui.uid.toUnderType(), ui.gid.toUnderType());
  } else {
    // 用户覆盖绑定发起命令的 UID，同一用户的后续请求共享此设置。
    auto uid = ui.uid;

    // 锁住从只读复查到追加记录的全过程，并发全局更新可以先改字段，但重放回调必须等本次解锁。
    std::lock_guard lock(userMtx_);
    // 全局只读期间仅接受把 readonly 设为字面值 true，其他键照常处理。
    if (!strcmp(key, "readonly") && strcmp(val, "true") && config_->readonly()) {
      // Recheck under userMtx_: a concurrent cluster-wide update must not leave
      // a newly published user configuration with readonly disabled.
      // 拒绝解除管理员限制，尚未建槽的用户也不会因此占用槽位。
      return makeError(StatusCode::kInvalidArg, "cannot turn off readonly mode when it is turned on by the sys admin");
    }

    // 检查该用户是否已有副本，避免重复初始化时丢失既有覆盖。
    auto uit = users_.find(uid);
    // 取 UID 的底层整数作为固定表下标。
    auto uidx = uid.toUnderType();
    XLOGF(DBG, "uid {} in user table {} max uid {}", uid, uit != users_.end(), configs_->table.size() - 1);

    // 只在第一次设置时发布本地对象，后续更新复用同一地址。
    if (uit == users_.end()) {
      // 发布前按实际容量检查边界，恰好等于表长也已越界。
      if (uidx >= configs_->table.size()) {
        // 过大的 UID 不能定制配置，普通读取仍可回退到全局值。
        return makeError(MetaCode::kNoPermission, fmt::format("uid {} too large for user config", uid));
      }

      // 先原子发布全局配置的副本，未取用户表锁的读者此时可能先看到初值。
      configs_->table[uidx].store(std::make_shared<LocalConfig>(*config_));
      // 把新 UID 纳入后续全局回调的遍历范围。
      users_.insert(uid);
    }

    // 持有槽内对象直到本次更新和记录追加完成。
    auto lconf = configs_->table[uidx].load();

    // 将去掉前缀的键和目标文本配对，交由配置层按字段类型解析。
    auto kv = std::make_pair(key, val);
    // 以热更新规则验证并应用单项修改，不写回挂载全局对象。
    auto res = lconf->config.atomicallyUpdate({kv}, true);
    // 失败时不追加重放记录，首次分配的槽位和用户登记仍保留。
    RETURN_ON_ERROR(res);
    // 只保存成功的覆盖，转入记录时复制调用方字符串内容供以后重放。
    lconf->updatedItems.emplace_back(std::move(kv));

    // 用用户项编号和原输入构造仅属主可读的虚拟链接属性。
    return makeVirtSymlink(configIid(false, kidx), val, 0400, uid.toUnderType(), ui.gid.toUnderType());
  }

  // 前面的系统和用户分支均已返回，当前控制流不会到达这条拒绝路径。
  return makeError(MetaCode::kNoPermission, fmt::format("key '{}' not found in config, or not allowed to be set", key));
}

// 把 GetConfNode 的按名查询转为按 inode 查询，复用同一套取值和权限规则。
Result<VirtAttrs> UserConfig::lookupConfig(const char *key, const meta::UserInfo &ui) {
  XLOGF(DBG, "lookup config got uid {}", ui.uid);

  // 查询和设置共用前缀及白名单检查。
  auto kres = parseKey(key);
  // 名称不合法时直接返回解析错误，不能据此构造条目编号。
  RETURN_ON_ERROR(kres);
  key += 4;

  // 取出类别和局部下标，用户身份仍由查询请求单独提供。
  auto [isSys, kidx] = *kres;
  // 编码成统一的配置条目编号后按当前调用者读取。
  return statConfig(configIid(isSys, kidx), ui);
}

// 请求路径按 UID 查找生效配置，查表本身不取得用户表锁。
const FuseConfig &UserConfig::getConfig(const meta::UserInfo &ui) {
  // 使用调用者 UID 直接定位槽位，无需遍历已登记集合。
  const auto index = ui.uid.toUnderType();
  // 先判断表的实际范围，超出容量的用户仍可使用全局配置。
  if (index < configs_->table.size()) {
    // Entries are published once and retained until shutdown.
    // 原子读取已发布的指针，空槽位表示尚未定制。
    if (auto local = configs_->table[index].load()) {
      // 返回对象内的引用，局部共享指针释放后仍由槽位持有对象。
      return local->config;
    }
  }
  // 未定制或越界都回退到同一个挂载全局对象。
  return *config_;
}

// 反解 get-conf 虚拟 inode，按当前调用者重新生成配置链接属性。
Result<VirtAttrs> UserConfig::statConfig(meta::InodeId iid, const meta::UserInfo &ui) {
  XLOGF(DBG, "stat config got uid {}", ui.uid);

  // 只接受配置条目标记，零载荷保留给目录本身。
  if (iid.virtTag() != meta::InodeId::VirtTag::kGetConf || iid.virtPayload() == 0) {
    // 其他虚拟节点或目录编号不能作为配置键读取。
    return makeError(MetaCode::kNotFound, "iid not a config entry");
  }
  // 去掉 confEntry 编码时加的一，恢复两张表合并后的零基下标。
  auto kidx = (int64_t)(iid.virtPayload() - 1);
  // 先检查合并后的总长度，防止任意虚拟编号造成越界访问。
  if (kidx >= (int64_t)(systemKeys.size() + userKeys.size())) {
    // 超出已公开键范围的编号按条目不存在返回。
    return makeError(MetaCode::kNotFound, "iid not a config entry");
  }
  // 系统项占用编号前段，分界处的第一项已经属于用户列表。
  auto isSys = kidx < (int64_t)systemKeys.size();
  // 只有用户项需要从合并下标换回列表内下标。
  if (!isSys) {
    // 减去完整系统段长度，使首个用户键落到下标零。
    kidx -= (int)systemKeys.size();
  }

  // Copying item metadata must not race the global-update callback's assignment.
  // 与全局回调及用户设置共用外层锁，避免复制配置元数据时本地对象正被赋值。
  std::lock_guard lock(userMtx_);
  // 系统键始终复制全局配置，用户键则复制该 UID 当前生效的配置。
  auto config = isSys ? *config_ : getConfig(ui);
  // 从对应白名单取配置路径，依赖列表中的每个名称都能被配置层解析。
  auto key = isSys ? systemKeys[kidx] : userKeys[kidx];
  // 生成归请求者所有的链接，目标为当前值的序列化文本，系统项和用户项的读权限不同。
  return makeVirtSymlink(iid,
                         // 直接解引用查找结果，白名单路径必须与配置声明保持一致。
                         config.find(key).value()->toString(),
                         // 系统项允许所有人读，用户项只给属主读权限。
                         isSys ? 0444u : 0400u,
                         ui.uid.toUnderType(),
                         ui.gid.toUnderType());
}

// 为 GetConfNode 枚举两类配置，逐项查询期间全局值可能发生变化。
VirtEntries UserConfig::listConfig(const meta::UserInfo &ui) {
  XLOGF(DBG, "list config got uid {}", ui.uid);

  // 共享持有条目数组，供目录句柄跨多次分页读取使用。
  auto entries = std::make_shared<std::vector<VirtEntry>>();
  // 两张白名单决定条目总数，一次预留空间避免逐项扩容。
  entries->reserve(systemKeys.size() + userKeys.size());

  // 按声明顺序先列出所有挂载级键。
  for (const auto &k : systemKeys) {
    // 补回系统前缀，使目录名可以直接用于查询。
    auto key = "sys." + k;
    // 按刚构造的白名单名称取属性，直接解引用依赖该名称必然可解析。
    entries->push_back(VirtEntry{key, *lookupConfig(key.data(), ui)});
  }
  // 再依次列出按当前调用者取值的用户键。
  for (const auto &k : userKeys) {
    // 添加用户前缀，确保查询选择本地配置或其全局回退值。
    auto key = "usr." + k;
    // 将名称和该 UID 看到的链接属性一起保存到目录列表。
    entries->push_back(VirtEntry{key, *lookupConfig(key.data(), ui)});
  }

  // 交出共享列表，后续分页不必重新枚举键名。
  return entries;
}
}  // namespace hf3fs::fuse
