#pragma once
#include <fcntl.h>
#include <memory>
#include <string>

#include "client/blobdir/PutSession.h"
#include "client/fs/BlobScan.h"
#include "client/meta/MetaClientImpl.h"
#include "client/mgmtd/MgmtdClient.h"
#include "client/mgmtd/MgmtdClientForAdmin.h"
#include "client/storage/StorageClient.h"
#include "client/storage/StorageClientImpl.h"
#include "client/storage/StorageClientTxn.h"
#include "common/serde/Serde.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/UtcTime.h"
#include "fbs/core/user/User.h"
#include "fbs/meta/Schema.h"
#include "fbs/storage/Common.h"

namespace hf3fs::client::fs {

// 文件、目录操作和管理接口通过共享指针延长同一个运行环境的寿命。
struct Inner;
// 打开操作返回持有元数据快照和可选写会话的文件句柄。
class File;
// 文件系统入口负责组装元数据、路由和存储客户端。
class Client;
// 管理入口复用启动时建立的连接和身份。
class ClientForAdmin;

// 同一文件句柄的读写与发布共用可变状态，调用者须串行使用。
class File {
 public:
  // 打开成功后固定用户与权限，并用返回的文件属性初始化本地视图。
  File(std::shared_ptr<Inner> inner,
       flat::UserInfo user,
       meta::Inode inode,
       bool readonly,
       std::optional<meta::client::SessionId> sessionId,
       bool readable = true)
      // 持有打开时的运行环境，客户端重新启动不会切换此句柄。
      : inner_(std::move(inner)),
        // 后续数据请求和会话关闭都使用打开者的身份。
        user_(std::move(user)),
        // 保留完整节点，以便用节点号和布局共同定位块。
        inode_(inode),
        // 只读方式禁止提交写请求。
        readonly_(readonly),
        // 可写打开产生的会话号留给关闭请求使用。
        sessionId_(sessionId),
        // 从元数据长度开始，成功写批次可先在本句柄内扩展可读范围。
        localLength_(inode.asFile().length),
        // 单独保存能否读取，区分只写和读写两种可写方式。
        readable_(readable) {}
  // 防止多个副本各自发布同一写会话。
  File(const File &) = delete;
  // 转移运行环境后，源句柄析构时不会再次关闭会话。
  File(File &&) = default;
  // 若运行环境仍在且写会话尚未关闭，析构会阻塞等待关闭，失败只能记日志。
  ~File();

  // Operations on one File must be externally serialized.
  // Metadata/layout snapshot from open or the last sync/close.
  // 返回节点中的文件属性引用，本地未发布的扩展长度另存。
  auto &file() const { return inode_.asFile(); }
  // The snapshot length extended by successful local writes; sync() refreshes it from meta.
  // 读取本句柄当前的字节上界，其他客户端的修改需刷新后才能看到。
  auto length() const { return localLength_; }

  // Read at most data.size() bytes, stopping at length(). Storage errors fail the whole call, even
  // after earlier batches were copied into data. Without fillZero, a missing chunk is an error and
  // a short chunk ends the read. fillZero reads holes as zeros, but returns kInvalidFileLayout if the
  // layout changed since open/sync. length() is a snapshot: after another client truncates the file,
  // fillZero reads zeros up to the old length. sync() or reopen to refresh it.
  // 从指定字节偏移读入已有字符串，返回实际复制字节数，出错时先前批次的内容仍留在字符串中。
  // 开启补零后，缺块须先复查布局，单纯的成功短读直接补齐该片尾部。
  CoTryTask<uint64_t> read(std::string &data, uint64_t offset, bool fillZero = false) const;

  // A failed write may have partially reached storage; sync() before relying on length().
  // 按显式偏移写入借用的数据，调用者需保持数据和写选项有效直到任务完成。
  CoTryTask<Void> write(std::string_view data, size_t offset, const storage::client::WriteOptions &options = {}) const;

  // Publish this handle's writes and timestamps, then refresh the metadata snapshot.
  // Check the result before reporting an upload as complete.
  // 即使没有待提交的时间也会刷新属性，可写句柄继续保留会话。
  CoTryTask<Void> sync();

  // 只读句柄也可显式关闭以上报访问时间，可写句柄收到成功回复后才清除会话号。
  CoTryTask<Void> close();

 private:
  // 同步和关闭共用发布路径，参数决定是否同时交还会话。
  CoTryTask<Void> publish(bool close);

  // 让存储、元数据客户端和缓冲池随句柄存活，显式停机仍会停止服务。
  std::shared_ptr<Inner> inner_;
  // Not a serde field: credentials must not reach logs.
  // 将打开者凭据留在句柄内部，排除在文件日志序列化之外。
  flat::UserInfo user_;
  // 保存最近一次打开或发布成功得到的节点，决定后续分块布局。
  SERDE_CLASS_FIELD(inode, meta::Inode{});
  // 控制写权限，也决定析构时是否需要代为关闭。
  SERDE_CLASS_FIELD(readonly, false);
  // 只读打开不登记文件会话，成功关闭后此值也为空。
  SERDE_CLASS_FIELD(sessionId, std::optional<meta::client::SessionId>{});
  // 按字节记录本地读边界，写入部分失败时可能落后于存储。
  mutable uint64_t localLength_ = 0;
  // 暂存成功读操作的访问时间，发布成功后清空。
  mutable std::optional<UtcTime> readTime_;
  // 记录最近一次准备提交写批次的时间，失败也据此请求校准长度。
  mutable std::optional<UtcTime> writeTime_;
  // 只写打开将此位清零，即使读取长度为零也先检查权限。
  bool readable_ = true;
};

// A native put session paired with its immutable authorization/deadline check.
// Keep this owner alive while using session(); do not move the session out or
// substitute another upload's check. Operations must be externally serialized.
// Release the last runtime owner outside client executors: cleanup may block.
// 将原生上传会话与同一次上传的目录复查和期限绑定。
class BlobPut {
 public:
  // 复用目录协议的分段写入、提交和放弃操作。
  using Session = blobdir::BlobDirectory::PutSession;

  // 上传进度及其提交权不能复制给两个独立持有者。
  BlobPut(const BlobPut &) = delete;
  // 允许把会话连同原检查条件一起移交调用者。
  BlobPut(BlobPut &&) = default;

  // 借出原生会话，使用期间外层对象必须存活。
  // 提交结果为已被替代时，不能把本次上传的代次当成已发布对象交给读者。
  Session &session() { return session_; }
  // 写前和提交入口由调用者执行检查，提交时还须把它传给原生会话。
  // 数据阶段后、首次写索引前执行一次回调，索引重试时不再复查。
  // 回调返回错误时会话终止并尝试清理本代数据，清理失败不覆盖原错误。
  const Session::PreIndexCheck &check() const { return check_; }

 private:
  // 仅文件系统客户端能从当前运行环境发起受检上传。
  friend class Client;

  // 同时接收已建立的会话和绑定原始起点的回调。
  BlobPut(Session session, Session::PreIndexCheck check)
      // 先构造回调以使它在会话析构后才释放环境。
      : check_(std::move(check)),
        // 移入原生会话，保留其对目录客户端的借用关系。
        session_(std::move(session)) {}

  // 按名称和覆盖策略创建上传，旧代属性及提交标记开关原样交给目录协议。
  static CoTryTask<BlobPut> begin(std::shared_ptr<Inner> inner,
                                  flat::UserInfo user,
                                  meta::InodeId inode,
                                  meta::Layout layout,
                                  std::string name,
                                  blobdir::BlobDirectory::PutMode mode,
                                  std::optional<blobdir::BlobDirectory::BlobAttr> existingGeneration,
                                  bool enableCommitMarker,
                                  BootTime openedAt);

  // The check retains the runtime until after the native session is destroyed.
  // 捕获目录、身份、布局和开始时间，复制回调也不会重置期限。
  Session::PreIndexCheck check_;
  // 会话借用环境内的目录对象，按逆声明顺序先于回调销毁。
  Session session_;
};

// 为原生调用方提供从根目录或指定父节点出发的文件系统操作。
class Client {
 private:
  // 未指定用户时采用进程的真实用户号。
  static flat::Uid defaultUid;
  // 未指定主组时采用进程的真实组号。
  static flat::Gid defaultGid;
  // 启动配置默认沿用进程的附加组列表。
  static std::vector<flat::Gid> defaultGids;

 public:
  // 汇集默认请求和管理会话所用的身份信息。
  class UserConfig : public ConfigBase<UserConfig> {
    // 用户号参与所有者权限判断和属性缓存匹配。
    CONFIG_ITEM(uid, defaultUid);
    // 主组号随请求发送，并参与缓存散列。
    CONFIG_ITEM(gid, defaultGid);
    // 附加组影响组权限检查，缓存相等判断也会比较它。
    CONFIG_ITEM(gids, defaultGids);
    // 令牌随身份提交，不同令牌的属性结果不能互用。
    CONFIG_ITEM(token, flat::Token{});
  };

  // 每个客户端持有一份配置快照，启动时据此创建各子客户端。
  class Config : public ConfigBase<Config> {
    // 标识管理端请求所属集群。
    CONFIG_ITEM(cluster_id, "");
    // 为未显式传入用户的接口提供统一凭据。
    CONFIG_OBJ(user_info, UserConfig);
    // 指定启动远程直接内存访问所需的设备配置。
    CONFIG_OBJ(ib_devices, net::IBDevice::Config);
    // 控制网络客户端及其执行请求的线程资源。
    CONFIG_OBJ(client, net::Client::Config);
    // 配置管理端连接、路由刷新及客户端会话续期。
    CONFIG_OBJ(mgmtd, client::MgmtdClientForAdmin::Config);
    // 传给元数据客户端，控制命名空间请求行为。
    CONFIG_OBJ(meta, meta::client::MetaClientImpl::Config);
    // 选择存储后端，读写流控上限同时约束本地分批。
    CONFIG_OBJ(storage, storage::client::StorageClient::Config);
    // Successful stat results only; zero TTL disables caching. External changes,
    // including permission/token revocation, may remain invisible for this long.
    // 从查询发起时计算属性有效期，设为零则每次直查元数据。
    CONFIG_ITEM(metadata_cache_ttl, 1_s);
    // 按缓存键数量限制容量，同一路径的不同身份可占多个位置。
    CONFIG_ITEM(metadata_cache_capacity, size_t(4096), ConfigCheckers::checkPositive);
    // A blob put must finish before scrub may reclaim unindexed generations.
    // Count from begin_blob_put on CLOCK_BOOTTIME, including host suspension.
    // 从调用上传工厂开始计时，包含主机挂起时间且最长三小时。
    CONFIG_ITEM(blob_put_max_duration, 3_h, [](Duration value) { return value > 0_s && value <= 3_h; });
    // Maximum age of a successful blob-directory stat, measured from request
    // start on CLOCK_BOOTTIME. Meta's blob_dir_gc_delay must stay >= 5x this
    // bound; the upload lifetime above does not protect against stale stat replies.
    // 目录属性返回后才检查耗时，超过此值就拒用回复，等待中的请求不会由此配置中断。
    CONFIG_ITEM(blob_dir_stat_max_age, 1_min, [](Duration value) { return value > 0_s && value <= 1_min; });

   public:
    // 默认开启路由和客户端会话的后台维护。
    Config() {
      // 后续请求可借助自动刷新获知目标节点变化。
      mgmtd().set_enable_auto_refresh(true);
      // 定期续期承载文件会话的客户端身份。
      mgmtd().set_enable_auto_extend_client_session(true);
    }
  };
  // 克隆外部配置并提前固定默认身份，实际连接在启动时建立。
  Client(const Config &config)
      // 共享独立副本，使调用者的原配置可以先释放。
      : config_(std::make_shared<Config>(config.clone())),
        // 按用户号、主组、附加组和令牌组装默认请求身份。
        userInfo_{config_->user_info().uid(),
                  config_->user_info().gid(),
                  config_->user_info().gids(),
                  config_->user_info().token()} {}

  // 禁止复制客户端，避免多个外层对象分别控制同一运行环境。
  Client(const Client &) = delete;
  // 禁止用另一个客户端的配置和运行环境覆盖当前对象。
  Client &operator=(const Client &) = delete;

  // Lifecycle calls must be serialized with all requests, including implicit close
  // during File destruction. Close files before stop().
  // The client owns a configuration snapshot; outstanding handles retain its runtime.
  // stop(), destruction of an unclosed writable File, and release of the last
  // runtime handle must run outside the 3FS executors: cleanup blocks/joins them.
  // 阻塞到初始路由、客户端会话及数据和元数据客户端全部就绪。
  Result<Void> start();
  // 在文件关闭且请求结束后从客户端执行器之外调用，等待各层停机。
  void stop();

  // Overloads without a user use the configured identity. Tasks start lazily:
  // reference arguments must remain valid until the operation completes.
  // 以默认身份建目录，默认权限为八进制 0755，默认不补建父目录。
  CoTryTask<meta::Inode> mkdir(const Path &path,
                               meta::Permission perm = meta::Permission{0755},
                               bool recursive = false,
                               std::optional<meta::Layout> layout = {});
  // 用指定用户从根解析路径，可递归创建并指定目录布局。
  CoTryTask<meta::Inode> mkdir(const flat::UserInfo &user,
                               const Path &path,
                               meta::Permission perm = meta::Permission{0755},
                               bool recursive = false,
                               std::optional<meta::Layout> layout = {});

  // Open from the root, with the same flag and path rules as open_at.
  // 从根打开文件，创建权限仅在走创建路径时传入元数据端。
  CoTryTask<File> open(const Path &path, int flags = O_RDONLY, meta::Permission perm = meta::Permission{0644});

  // Resolve a relative path from parent; an absolute path starts at the root.
  // Input paths containing ".." are rejected. Other paths follow symlinks and may
  // leave parent; callers must enforce any exported subtree boundary.
  // O_NOFOLLOW requires one basename (not "." or ".."). It rejects
  // symlinks and opens existing files by inode, without a second path lookup.
  // Writable opens reject an already deleted parent; concurrent namespace
  // changes may race. Supported flags: an access mode other than O_ACCMODE,
  // O_CREAT, O_EXCL, O_TRUNC and O_NOFOLLOW; O_TRUNC requires O_WRONLY or O_RDWR.
  // Others (e.g. O_APPEND, O_SYNC) are rejected; publish via File::sync().
  // 用默认身份相对父节点打开，禁止跟随链接时仅接受单个普通名称。
  CoTryTask<File> open_at(meta::InodeId parent,
                          const Path &path,
                          int flags = O_RDONLY,
                          meta::Permission perm = meta::Permission{0644});

  // The returned handle uses this identity for its IO, sync and close.
  // The same flag and path rules apply.
  // 把指定身份绑定到结果句柄，访问模式决定读写能力和是否登记会话。
  CoTryTask<File> open_at(const flat::UserInfo &user,
                          meta::InodeId parent,
                          const Path &path,
                          int flags = O_RDONLY,
                          meta::Permission perm = meta::Permission{0644});

  // Cache successful results by full request identity, path and follow flag.
  // TTL starts at query issue. Local namespace changes, writable opens and
  // sync/close of written files invalidate it; read-only handles don't.
  // list/open and IO consistency checks always query metadata.
  // 默认查询末级链接的目标，传入假值可查询链接本身。
  CoTryTask<meta::Inode> stat(const Path &path, bool followLastSymlink = true);
  // 用户号、主组、附加组顺序、令牌、原始路径和末级链接策略都相同才可复用属性。
  CoTryTask<meta::Inode> stat(const flat::UserInfo &user, const Path &path, bool followLastSymlink = true);

  // The existing blob protocol client, retained with this runtime. It does not
  // perform Meta authorization. Keep it alive until all PutSessions are destroyed.
  // Releasing the last runtime owner blocks; do so outside client executors.
  // See README.md for the native blob protocol and caller responsibilities.
  // 取得共享运行环境的原生目录客户端，直接操作前需另行核验权限。
  Result<std::shared_ptr<blobdir::BlobDirectory>> blob_client() const;

  // Refresh directory liveness and ACLs before direct blob operations. Pass the
  // original layout on later checks; removal always requires WRITE | EXEC in
  // addition to access and enforces the sticky bit. Always pass removing=true
  // before calling BlobDirectory::removeBlob, even for a non-sticky directory.
  // 按节点号复查目录存活和权限，删除时须开启额外的写入、搜索和粘滞位检查。
  CoTryTask<meta::Inode> check_blob_directory(const flat::UserInfo &user,
                                              meta::InodeId inode,
                                              meta::AccessType access,
                                              std::optional<meta::Layout> expectedLayout = {},
                                              bool removing = false) const;

  // Bind a native session to its check before any data can be written. The deadline
  // starts when this factory is called, before authorization or awaiting the task;
  // both the task and result retain the runtime and own their input values.
  // Await put.check()() before each write and at commit entry, then pass
  // put.check() to put.session().commit(). Copies of the check keep the same deadline.
  // A failed write requires abort/discard; never commit that upload. If commit throws
  // or is cancelled, discard without abort: the index may already be published.
  // PutSession owns normal result cleanup. Release the last owner (including a copied
  // callback or awaited check task) outside client executors because cleanup blocks.
  // `layout` is the directory (index) layout; data uses the directory's current data layout.
  // 固定索引布局和上传起点，数据布局由首次检查返回的目录决定。
  // 写失败后应放弃上传，提交中断时索引可能已经可见，不能再主动删除这一代数据。
  CoTryTask<BlobPut> begin_blob_put(flat::UserInfo user,
                                    meta::InodeId inode,
                                    meta::Layout layout,
                                    std::string name,
                                    blobdir::BlobDirectory::PutMode mode,
                                    std::optional<blobdir::BlobDirectory::BlobAttr> existingGeneration = {},
                                    bool enableCommitMarker = false) const;

  // Incremental enumeration; each next() rechecks READ permission and liveness,
  // including at EOF. Like begin_blob_put, this binds the runtime when called, not
  // when the task is awaited; the task and cursor retain it and own their inputs.
  // The cursor also retains the original layout.
  // 从目录节点创建独立游标，每次取页都按原身份和布局复核读权限。
  CoTryTask<BlobScan> scan_blobs(flat::UserInfo user, meta::InodeId inode) const;

  // limit is a page-size hint; the actual count may be larger or smaller.
  // Pass the last entry name as prev while ListRsp::more is true.
  // 按默认身份列一页目录，仍有后续时以上页末项名称继续。
  CoTryTask<meta::ListRsp> list(const Path &path, std::string prev = {}, int32_t limit = 1024, bool needStatus = true);
  // 指定用户和页大小提示，可用最后一个参数控制是否返回节点属性。
  CoTryTask<meta::ListRsp> list(const flat::UserInfo &user,
                                const Path &path,
                                std::string prev = {},
                                int32_t limit = 1024,
                                bool needStatus = true);

  // 默认只删除指定路径，递归删除需显式开启。
  CoTryTask<Void> remove(const Path &path, bool recursive = false);
  // 以指定身份删除，递归时由元数据客户端先确认目标节点号。
  CoTryTask<Void> remove(const flat::UserInfo &user, const Path &path, bool recursive = false);

  // 使用默认用户移动或改名，标志交给元数据端解释。
  CoTryTask<meta::Inode> rename(const Path &src, const Path &dst, uint8_t flags = 0);
  // 源和目标均从根解析，返回改名后的节点属性。
  CoTryTask<meta::Inode> rename(const flat::UserInfo &user, const Path &src, const Path &dst, uint8_t flags = 0);

  // get a client for admin.
  // 返回共享当前运行环境的管理接口，权限由服务端核验。
  ClientForAdmin client_for_admin() const;

  // for testing
  std::shared_ptr<MgmtdClientForAdmin> mgmtd_client() const;

  // For testing. Direct metadata mutations bypass the FS stat cache invalidation.
  std::shared_ptr<meta::client::MetaClient> meta_client() const;

  // for testing
  std::shared_ptr<storage::client::StorageClient> storage_client() const;
  std::shared_ptr<storage::client::StorageClientImpl> storage_client_impl() const;
  std::shared_ptr<storage::client::txn::StorageClientTxn> storage_client_txn() const;

 private:
  // 保持配置副本只读，供后续启动和句柄使用。
  std::shared_ptr<const Config> config_;
  // 默认身份独立于逐次请求传入的用户。
  const flat::UserInfo userInfo_;
  // 仅在各子客户端启动成功后指向新环境。
  std::shared_ptr<Inner> inner_;
};

// 用客户端配置身份管理目标、复制链、链表和纠删码映射。
class ClientForAdmin {
 public:
  // 管理对象保留取得它时的环境，后续不重新查找客户端。
  ClientForAdmin(std::shared_ptr<Inner> inner)
      // 共享现有连接及管理会话，不单独启动网络线程。
      : inner_(inner) {}

  // get routing info.
  // 默认要求强制刷新，接口仅返回当前路由指针，未单独返回刷新状态。
  std::shared_ptr<flat::RoutingInfo> routing_info(bool force = true) const;

  // create storage target.
  // 向指定存储节点提交目标创建请求，请求中的用户由客户端覆盖。
  CoTryTask<Void> create_target(flat::NodeId node_id, storage::CreateTargetReq req);

  // set chains.
  // 将链和目标配置批量交给管理端，等待更新结果。
  CoTryTask<Void> set_chains(const std::vector<flat::ChainSetting> &chains);

  // set chain table.
  // 按给定顺序设置链表，可附描述，接口不返回管理端生成的版本号。
  CoTryTask<Void> set_chain_table(flat::ChainTableId tableId,
                                  const std::vector<flat::ChainId> &chains,
                                  std::string_view desc = {});

  // 将两张链表的第一版按复制组大小和数据、校验分片数建立映射。
  CoTryTask<Void> add_cr_ec_mapping(flat::CrEcMappingId id,
                                    flat::ChainTableId crChainTableId,
                                    flat::ChainTableId ecChainTableId,
                                    uint32_t crGroupSize,
                                    uint32_t dataFragments,
                                    uint32_t parityFragments);

 private:
  // 保活管理端和存储端接口，显式停机仍由文件系统客户端控制。
  std::shared_ptr<Inner> inner_;
};

}  // namespace hf3fs::client::fs
