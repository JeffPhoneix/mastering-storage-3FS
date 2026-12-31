#pragma once

#include "FuseConfig.h"
#include "common/utils/AtomicSharedPtrTable.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Schema.h"
#include "fuse/virt/VirtNode.h"

namespace hf3fs::fuse {
// 连接虚拟配置目录与请求路径，按 UID 在挂载全局配置之上保存用户覆盖。
class UserConfig {
 public:
  // 默认构造尚未绑定挂载配置，须由 FuseClients 初始化后再供请求访问。
  UserConfig() = default;
  // 借用全局配置并按最大 UID 建表，订阅后续全局更新。
  void init(FuseConfig &config);
  // FuseClients 在等待环工作协程退出前注销回调，已发布的槽位仍可供在途请求读取。
  void stop() { onConfigUpdated_.reset(); }
  // set-conf 成功时用原输入值和 get-conf 编号构造命令回执，按编号再查时才序列化当前值。
  Result<VirtAttrs> setConfig(const char *key, const char *val, const meta::UserInfo &ui);
  // 按带前缀的名称查询，用户键按调用者身份取值。
  Result<VirtAttrs> lookupConfig(const char *key, const meta::UserInfo &ui);
  // 从虚拟 inode 解码键下标，目录本身和越界编号均返回未找到。
  Result<VirtAttrs> statConfig(meta::InodeId iid, const meta::UserInfo &ui);
  // 为目录遍历生成系统键在前、用户键在后的共享条目列表。
  VirtEntries listConfig(const meta::UserInfo &ui);

 public:
  // 返回挂载或本地对象的借用引用，调用者不能将它当成固定版本的快照。
  const FuseConfig &getConfig(const meta::UserInfo &ui);
  // 供写请求和元数据客户端检查编译、挂载及用户三层只读限制。
  bool readonly(const meta::UserInfo &ui) {
#ifdef FUSE_READ_ONLY
    (void)ui;
    // 只读构建直接返回只读，无需访问全局或用户配置。
    return true;
#else
    // 先检查全局开关，即使本地副本还没刷新也不能绕过挂载只读。
    return config_->readonly() || getConfig(ui).readonly();
#endif
  }

 public:
  // 系统键指向挂载全局配置，向量次序也决定虚拟 inode 的前半段编号。
  const std::vector<std::string> systemKeys{"storage.net_client.rdma_control.max_concurrent_transmission",
                                            "storage.net_client.enable_rdma_control",
                                            "periodic_sync.enable",
                                            "periodic_sync.interval",
                                            "periodic_sync.flush_write_buf",
                                            "max_jobs_per_ioring",
                                            "blob_dir.revalidate_on_first_read",
                                            "blob_dir.estale_as_enoent",
                                            "fdatasync_update_length"};
  // 用户键只覆盖本 UID 的副本，所有用户共用同一套键编号。
  const std::vector<std::string> userKeys{"enable_read_cache",
                                          "readonly",
                                          "dryrun_bench_mode",
                                          "flush_on_stat",
                                          "sync_on_stat",
                                          "attr_timeout",
                                          "entry_timeout",
                                          "negative_timeout",
                                          "symlink_timeout",
                                          "auto_lazy_eof",
                                          "auto_lazy_eof_min_appends"};

 private:
  // 校验前缀及白名单，返回是否为系统项和在相应向量内的下标。
  Result<std::pair<bool, int>> parseKey(const char *key);
  // config entries share the get-conf payload space (system keys first, then
  // user keys), whether addressed through get-conf (lookupConfig) or created
  // through set-conf (setConfig), so both are served by the same statConfig
  // 将两个白名单的局部下标映射到同一 get-conf 编号空间。
  meta::InodeId configIid(bool isSys, int kidx) {
    // 用户项跳过全部系统项，confEntry 再加一以保留目录的零载荷。
    return meta::InodeId::confEntry((isSys ? 0 : systemKeys.size()) + kidx);
  }

 private:
  // 借用挂载的运行配置，注销回调后仍须保留到最后一个使用全局值的请求结束。
  FuseConfig *config_;
  // 一个已登记 UID 对应一个长期保留的配置对象和一份可重放的修改记录。
  struct LocalConfig {
    // 首次设置时复制当前全局值，使未覆盖的键有初始值。
    LocalConfig(const FuseConfig &globalConfig)
        : config(globalConfig) {}
    // 仅全局重放在 userMtx_ 内再取此锁，与用户设置和属性查询互斥靠的是 userMtx_。
    std::mutex mtx;
    // 请求直接引用这份配置，刷新时给原对象赋值，槽位保持不变。
    FuseConfig config;
    // 按成功设置的顺序保存键值，同一键多次出现时重放到最后一次为准。
    std::vector<config::KeyValue> updatedItems;
  };
  // 按 UID 直接索引原子共享指针，空槽位表示该用户沿用全局配置。
  std::unique_ptr<AtomicSharedPtrTable<LocalConfig>> configs_;
  // 串行化首次建槽、记录修改、全局重放和 stat 复制，不参与普通 getConfig 查表。
  std::mutex userMtx_;
  // 记录已建槽的 UID，回调只遍历这些用户，避免扫描整张稀疏表。
  std::set<meta::Uid> users_;

 private:
  // 保存初始化或最近一次全局回调读到的并发数，范围预检与随后写入不在同一临界区。
  std::atomic<int> storageMaxConcXmit_;
  // 独占全局回调的注册守卫，stop 时通过析构从配置对象注销。
  std::unique_ptr<ConfigCallbackGuard> onConfigUpdated_;
};
}  // namespace hf3fs::fuse
