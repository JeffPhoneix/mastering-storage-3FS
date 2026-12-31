#pragma once

#include <string>

#include "common/utils/AtomicSharedPtrTable.h"
#include "fbs/meta/Schema.h"
#include "fuse/virt/VirtNode.h"
#include "lib/common/Shm.h"

namespace hf3fs::fuse {
// 把虚拟目录中的注册名和请求携带的缓冲区标识分别映射到同一组共享内存槽位。
class IovTable {
 public:
  // 默认构造只建立空索引，使用槽位前由挂载初始化流程分配表空间。
  IovTable() = default;
  // 按挂载配置限定同时可分配的槽位数，并保存指标使用的挂载名。
  void init(const Path &mount, int cap);
  // maps the file at `shmPath`, or, for an fd registration, the already opened
  // and checked `memFd` (then `shmPath` is the registration target, shown by
  // readlink, and there is no file to unlink on removal)
  // 借用已核验的描述符或按路径映射，返回链接属性并仅为环附带共享引用。
  Result<std::pair<VirtAttrs, std::shared_ptr<lib::ShmBuf>>> addIov(const char *key,
                                                                    const Path &shmPath,
                                                                    int memFd,
                                                                    pid_t pid,
                                                                    uint64_t pidStartTime,
                                                                    const meta::UserInfo &ui,
                                                                    folly::Executor::KeepAlive<> exec,
                                                                    storage::client::StorageClient &sc);
  // 按注册名和用户撤下索引与槽位，把缓冲区引用交给调用方继续清理环或文件。
  Result<std::shared_ptr<lib::ShmBuf>> rmIov(const char *key, const meta::UserInfo &ui);
  // 按完整注册名查找链接属性，访问其他用户的条目会返回权限错误。
  Result<VirtAttrs> lookupIov(const char *key, const meta::UserInfo &ui);
  // 从虚拟节点编号解出候选槽号，槽位是否仍有效由属性查询确认。
  std::optional<int> iovDesc(meta::InodeId iid);
  // 按整数槽号检查范围、占用状态和属主，构造当前用户可读的虚拟链接。
  Result<VirtAttrs> statIov(int key, const meta::UserInfo &ui);

 public:
  // 列出提交信号量别名和本用户的注册项，固定的轮询与能力入口由目录节点另加。
  VirtEntries listIovs(const meta::UserInfo &ui);

 private:
  //  static const std::string linkPref;

 public:
  // 保存挂载路径的原生字符串，供注册与映射指标标记来源。
  std::string mountName;
  // 批量请求查找缓冲区时共享持锁，注册和移除时独占修改标识索引。
  std::shared_mutex shmLock;
  // 以请求中的缓冲区 UUID 查找槽号，省去重新解析带参数的注册名。
  robin_hood::unordered_map<Uuid, int> shmsById;
  // 槽位原子持有映射的共享引用，读者取得副本后可跨越目录项删除继续使用。
  std::unique_ptr<AtomicSharedPtrTable<lib::ShmBuf>> iovs;

 private:
  // 这把读写锁只保护名称索引，查到槽号后会先释放它再读取槽位。
  mutable std::shared_mutex iovdLock_;
  // 用包含块大小和环参数等后缀的完整链接名定位槽号，供目录查找和删除。
  robin_hood::unordered_map<std::string, int> iovds_;
};
}  // namespace hf3fs::fuse
