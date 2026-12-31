#include "fuse/virt/GetConfNode.h"

#include "common/utils/StatusCode.h"
#include "fuse/AsyncFuse.h"

namespace hf3fs::fuse {
namespace {
// 读写两个配置节点共用挂载实例中的 UserConfig。
FuseClients &d = AsyncFuse::getFuseClientsInstance();
}  // namespace

// 把目录项名称交给配置表解析，查询和按编号取属性走同一套取值逻辑。
CoTryTask<VirtAttrs> GetConfNode::lookup(meta::InodeId, const std::string &name, const meta::UserInfo &ui) {
  // 前缀或键不在允许范围时直接返回解析错误，合法键按类别和下标编码。
  co_return d.userConfig.lookupConfig(name.c_str(), ui);
}

// conf entries are regenerated per request by statConfig, whether they were
// materialized through get-conf or set-conf (both produce the same canonical
// inode ids)
// 内核可直接拿旧编号重新取属性，因此每次都按请求身份读取配置。
CoTryTask<VirtAttrs> GetConfNode::getattr(meta::InodeId ino, const meta::UserInfo &ui) {
  // 载荷为零的固定编号代表查询目录，不参与键下标解码。
  if (ino == meta::InodeId::getConf()) {  // the dir this node is exposed as
    // 目录允许列举和穿越，修改配置另走 set-conf。
    co_return makeVirtDir(ino, 0555);
  }
  // 检查编号范围后在用户配置锁内取值，用户无独立配置时读取全局值。
  co_return d.userConfig.statConfig(ino, ui);
}

// 为目录句柄构造带名称和链接属性的配置列表。
CoTryTask<VirtEntries> GetConfNode::list(meta::InodeId, const meta::UserInfo &ui) {
  // 逐键查询时各自取锁，整张列表不保证来自同一配置版本。
  co_return d.userConfig.listConfig(ui);
}

}  // namespace hf3fs::fuse
