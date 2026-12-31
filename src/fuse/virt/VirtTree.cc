#include "fuse/virt/VirtTree.h"

#include <memory>
#include <string_view>

#include "common/utils/VersionInfo.h"
#include "fuse/AsyncFuse.h"
#include "fuse/FuseNotify.h"
#include "fuse/virt/BlobDeleteNode.h"
#include "fuse/virt/BlobDirNode.h"
#include "fuse/virt/BlobFileNode.h"
#include "fuse/virt/BlobPutDirNode.h"
#include "fuse/virt/BlobUsrbioNode.h"
#include "fuse/virt/GetConfNode.h"
#include "fuse/virt/IovsNode.h"
#include "fuse/virt/MetaJsonNode.h"
#include "fuse/virt/RmRfNode.h"
#include "fuse/virt/SetConfNode.h"

namespace hf3fs::fuse {

using meta::InodeId;

// 根目录查找与枚举按同一字面名称识别虚拟入口。
const std::string virtDir = "3fs-virt";
// 为真实根目录的枚举适配元数据格式，父目录为真实根，权限与虚拟根一致。
const meta::Inode virtDirInode =
    meta::Inode{InodeId::virt(),
                meta::InodeData{meta::Directory{InodeId{InodeId::root()}},
                                meta::Acl{flat::Uid{0}, flat::Gid{0}, meta::Permission{0555}}}};

namespace {
// /3fs-virt/version: a fixed symlink to the build version string - the one
// inode this node serves
// 把当前进程的构建版本作为单个固定链接暴露给内核。
class VersionNode : public VirtNode {
 public:
  // 按编号查询版本链接，readlink 也通过这个接口取得目标。
  CoTryTask<VirtAttrs> getattr(InodeId ino, const meta::UserInfo &ui) override {
    // 标签只选中节点，还需完整编号匹配才能返回版本。
    if (ino == InodeId::fuseVersion()) {
      // 复制首次构造的链接属性供本次应答使用。
      co_return versionAttrs();
    }
    // 同标签的其他编号按不存在处理。
    co_return co_await VirtNode::getattr(ino, ui);
  }

 private:
  // 缓存构建时已确定的版本内容，避免每次读取都重建字符串。
  static const VirtAttrs &versionAttrs() {
    // 局部静态初始化只执行一次，后续调用共享只读属性。
    static const VirtAttrs attrs = [] {
      // 取得包含可能的展示前缀在内的版本文本。
      auto ver = VersionInfo::full();
      // 仅识别这段固定前缀，长度包含末尾空格。
      constexpr std::string_view prefix = "Version: ";
      // 版本文本本身没有前缀时应完整保留。
      if (ver.starts_with(prefix)) {
        // 推进视图起点，去掉展示标签。
        ver.remove_prefix(prefix.size());
      }
      // 复制剩余文本到链接属性中，目标长度也决定链接大小。
      return makeVirtSymlink(InodeId::fuseVersion(), std::string(ver), 0444);
    }();
    // 返回静态对象的引用，调用者无需管理缓存寿命。
    return attrs;
  }
};
}  // namespace

// 一次性组装虚拟目录，并为后续按标签直接访问保留节点地址。
VirtTree &virtTree() {
  // 局部静态引用在初始化完成后才对并发调用者可用。
  static VirtTree &tree = []() -> VirtTree & {
    // 树在进程内常驻，分派返回的裸指针无需随请求释放。
    auto *t = new VirtTree;
    // 把删除命令排在首项，节点由根目录接管。
    t->rmRf = t->root.addChild("rm-rf", InodeId::rmRf(), std::make_unique<RmRfNode>());
    // 把共享内存注册和环轮询挂在同一个 iovs 目录下。
    t->iovs = t->root.addChild("iovs", InodeId::iovDir(), std::make_unique<IovsNode>());
    // 登记配置查询目录，配置项本身也使用它的标签。
    t->getConf = t->root.addChild("get-conf", InodeId::getConf(), std::make_unique<GetConfNode>());
    // 写配置使用独立入口，以便同名键可以反复提交。
    t->setConf = t->root.addChild("set-conf", InodeId::setConf(), std::make_unique<SetConfNode>());
    // 版本入口直接指向链接，无需再查一级目录。
    t->version = t->root.addChild("version", InodeId::fuseVersion(), std::make_unique<VersionNode>());
    // 把 JSON 命令文件及其大请求执行回调一起装入树中。
    t->metaJson = t->root.addChild(
        "meta-json",
        InodeId::metaJson(),
        // 回调按值接管请求正文，执行时使用打开会话时保存的用户。
        std::make_unique<MetaJsonNode>([](const meta::UserInfo &user, std::string payload) -> CoTryTask<std::string> {
          // 提交时取得当前挂载客户端，建树时不捕获请求对象。
          auto &clients = AsyncFuse::getFuseClientsInstance();
          // 读取提交时对该用户生效的只读策略。
          bool readonly = clients.userConfig.readonly(user);
#ifdef FUSE_READ_ONLY
          // 只读构建强制限制服务端操作，用户配置不能放宽。
          readonly = true;
#endif
          // 转移请求正文并等待元数据客户端返回，响应上限使用会话通道的限制。
          auto result = co_await clients.metaClient->jsonRequest(user,
                                                                 std::move(payload),
                                                                 readonly,
                                                                 meta::JsonReq::kMaxResponseSize);
          // 请求失败时直接向会话返回错误，不消费失效列表。
          CO_RETURN_ON_ERROR(result);
          // 逐个处理服务端指出的属性变更对象。
          for (auto target : result->invalidatedInodes) {
            // 仅通知内核刷新真实 inode 的属性，虚拟编号由节点自身解释。
            if (!target.isVirt()) notify_inval_inode(target);
          }
          // 通知后将响应正文交回会话保存，供后续分段读取。
          co_return std::move(result->payload);
        }));
    // 真实 Blob 目录通过内容判定进入这里，无需在虚拟根下注册名称。
    t->blobDir = std::make_unique<BlobDirNode>();
    // 目录返回的 Blob 文件编号由独立节点承接打开和读写。
    t->blobFile = std::make_unique<BlobFileNode>();
    // 为原子写入口保留可按虚拟标签找到的目录实例。
    t->blobAtomicPut = std::make_unique<BlobPutDirNode>();
    // 为 Blob 删除操作安装专用节点。
    t->blobDelete = std::make_unique<BlobDeleteNode>();
    // 为 Blob 批量 I/O 控制文件安装专用节点。
    t->blobUsrbio = std::make_unique<BlobUsrbioNode>();
    // 全部分派目标就绪后才发布树引用。
    return *t;
  }();
  // 每次分派都借用同一棵树，节点内状态可跨请求延续。
  return tree;
}

// 按虚拟标签选择服务节点，具体载荷是否有效由该节点判断。
VirtNode *virtNodeOf(InodeId ino) {
  // 取常驻树，下面返回的地址均由树或其根目录持有。
  auto &t = virtTree();
  // 只检查标签，不能凭此确认动态条目仍然存在。
  switch (ino.virtTag()) {
    // 虚拟根自身的查询和子项查找都从固定目录开始。
    case InodeId::VirtTag::kRoot:
      return &t.root;
    // 删除目录与按源父目录生成的临时链接共用一张引用表。
    case InodeId::VirtTag::kRmRf:  // the dir + the rm-rf/mv one-shot reply symlinks
      return t.rmRf;
    // 共享内存描述符和轮询等固定编号都在 IovsNode 内细分。
    case InodeId::VirtTag::kIov:
      return t.iovs;
    // 配置命令返回的规范编号也进入查询节点。
    case InodeId::VirtTag::kGetConf:  // conf entries, whether looked up or created via set-conf
      return t.getConf;
    // 写入标签只对应接收命令的目录。
    case InodeId::VirtTag::kSetConf:
      return t.setConf;
    // 元数据命令文件的打开、读写和提交都路由到同一节点。
    case InodeId::VirtTag::kMetaJson:
      return t.metaJson;
    // 固定版本链接由只读版本节点提供。
    case InodeId::VirtTag::kVersion:
      return t.version;
    // Blob 条目编号进入文件节点，真实父目录另走内容分派。
    case InodeId::VirtTag::kBlob:  // blob entry vinos
      return t.blobFile.get();
    // 原子写目录的操作按专用标签路由。
    case InodeId::VirtTag::kBlobAtomicPut:
      return t.blobAtomicPut.get();
    // 删除控制入口由 Blob 删除节点接收。
    case InodeId::VirtTag::kBlobDelete:
      return t.blobDelete.get();
    // 用户态批量 I/O 控制请求交给专用文件节点。
    case InodeId::VirtTag::kBlobUsrbio:
      return t.blobUsrbio.get();
    // 未分配标签交由上层报错，不能把虚拟编号发送给元数据服务。
    default:
      return nullptr;
  }
}

// 为真实目录选择内容操作的执行者，目录自身属性仍走元数据路径。
VirtNode *virtNodeOfInode(const meta::Inode &inode) {
  // the fuse-side gate (blob_dir.enable AND negotiated ATOMIC_O_TRUNC):
  // when off, no new content dispatch hits - blob dirs browse as empty
  // normal dirs; entry vinos the kernel already holds keep serving through
  // the tag dispatch above until their caches expire
  // 同时满足 Blob 目录标记与挂载启用条件才接管新请求。
  if (inode.isBlobDir() && AsyncFuse::getFuseClientsInstance().blobDirActive()) {
    // 多个真实目录共享一个节点，由请求携带的父编号区分。
    return virtTree().blobDir.get();
  }
  // 未接管时由上层继续普通目录流程，已有虚拟编号仍可按标签访问。
  return nullptr;
}

}  // namespace hf3fs::fuse
