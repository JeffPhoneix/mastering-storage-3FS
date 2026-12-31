#include "MetadataWriter.h"

#include "common/net/Client.h"
#include "meta/components/MetaCache.h"

namespace hf3fs::meta::server {
namespace {

// BYPASS permits need only FDB. Delay network setup (including RDMA device
// discovery and read-buffer allocation) until registration or cleanup needs it.
// 把缓存目录访问推迟到真正需要远程操作时，旁路许可可只访问数据库。
class LazyDirectory final : public meta_cache_directory::client::Directory {
 public:
  // 接管客户端工厂，构造时不触发网络设备初始化。
  explicit LazyDirectory(MetadataWriter::ClientGetter clientGetter)
      : clientGetter_(std::move(clientGetter)) {}

  // 批量登记即将写入的依赖，将各项登记结果交回写入器。
  CoTryTask<std::vector<meta_cache_directory::client::BeginResult>> beginBatch(
      std::vector<meta_cache_directory::client::Registration> requests) override {
    // 空批直接返回，全部分片都走旁路时 Writer 在调用此接口前就已跳过登记。
    if (requests.empty()) co_return std::vector<meta_cache_directory::client::BeginResult>{};
    // 首次非空登记才需要实际目录。
    auto directory = get();
    // 整批报错时 Writer 仍会尝试收尾，因为单凭批次错误无法排除部分登记已送达。
    CO_RETURN_ON_ERROR(directory);
    // 转移请求数组并等待目录返回各项登记结果。
    co_return co_await (*directory)->beginBatch(std::move(requests));
  }
  // 已提交的登记携带提交版本，确定未写入时上界为空，结果未知的登记留给服务端恢复。
  CoTryTask<std::vector<Result<Void>>> finishBatch(
      std::vector<meta_cache_directory::client::Completion> requests) override {
    // 没有待收尾项时直接完成，不触发网络初始化。
    if (requests.empty()) co_return std::vector<Result<Void>>{};
    // 获取与登记阶段共用的目录实例。
    auto directory = get();
    // 获取失败作为整批错误返回，区别于单项收尾失败。
    CO_RETURN_ON_ERROR(directory);
    // Writer 统计失败项后交由服务端恢复，通知失败不会改写业务事务的提交结果。
    co_return co_await (*directory)->finishBatch(std::move(requests));
  }
  // 按调用方提供的位置写回目录字读取结果，两个视图都借用外部缓冲区。
  CoTask<void> readWords(std::span<const meta_cache_directory::client::WordRead> reads,
                         std::span<Result<uint64_t>> words) override {
    // 无读取项时无需触碰输出缓冲区。
    if (reads.empty()) co_return;
    // 读取也通过延迟创建的同一个目录客户端执行。
    auto directory = get();
    // 此接口没有整批错误返回值，获取失败须写入各输出槽。
    if (!directory) {
      // 遍历输出位置，让每项都能看到客户端初始化错误。
      for (auto &word : words) word = makeError(directory.error());
      // 填完错误后结束，避免解引用无效目录。
      co_return;
    }
    // 等待目录填完调用方借出的结果数组再返回。
    co_await (*directory)->readWords(reads, words);
  }
  // 批量探测分片描述符对应的目录服务，保留逐项状态。
  CoTryTask<std::vector<Result<Void>>> probeBatch(
      std::vector<meta_cache_directory::ShardDescriptor> descriptors) override {
    // 空探测直接成功且不申请网络资源。
    if (descriptors.empty()) co_return std::vector<Result<Void>>{};
    // 非空探测与读写共用目录实例。
    auto directory = get();
    // 目录不可用时返回批次级初始化错误。
    CO_RETURN_ON_ERROR(directory);
    // 转交描述符所有权并等待对应的探测结果。
    co_return co_await (*directory)->probeBatch(std::move(descriptors));
  }

 private:
  // 按需创建并持有目录，返回的裸指针只供当前对象存活期间借用。
  Result<meta_cache_directory::client::RpcDirectory *> get() {
    // 已完成初始化时复用现有客户端和目录。
    if (!directory_) {
      // 只有实际需要网络时才要求配置客户端工厂。
      if (!clientGetter_) {
        // 缺少工厂属于配置错误，无法发起目录调用。
        return makeError(StatusCode::kInvalidConfig, "Metadata writes require a cache directory RPC client getter");
      }
      // 保留客户端的共享所有权，让目录引用在调用间持续有效。
      rpc_ = clientGetter_();
      // 工厂存在但没有提供可用客户端时也不能构造目录。
      if (!rpc_) {
        // 返回配置错误，目录仍为空，下次访问会再次尝试获取。
        return makeError(StatusCode::kInvalidConfig, "Metadata writes require a cache directory RPC client");
      }
      // 目录借用客户端，二者的析构顺序由下方字段声明保证。
      directory_ = std::make_unique<meta_cache_directory::client::RpcDirectory>(*rpc_);
    }
    // 只借出指针，目录所有权仍属于延迟初始化对象。
    return directory_.get();
  }

  // 保存工厂以便首次目录访问时获取客户端。
  MetadataWriter::ClientGetter clientGetter_;
  // 持有网络客户端直到依赖它的目录已析构。
  std::shared_ptr<net::Client> rpc_;
  // 独占实际目录，空指针表示尚未成功初始化。
  std::unique_ptr<meta_cache_directory::client::RpcDirectory> directory_;
};

// 复用元数据服务的依赖规则，使外部写入也能影响对应缓存。
class MetadataKeyPolicy final : public meta_cache_directory::client::KeyPolicy {
 public:
  // 将本次变更影响的点键及可能的目录前缀追加到输出。
  void dependencies(std::string_view key, std::vector<meta_cache_directory::Dependency> &out) const override {
    // INOD 和 DENT 都登记完整键，DENT 还登记前十二字节的父目录前缀，使列目录也能察觉变化。
    MetaKeyPolicy::dependenciesOf(key, out);
  }
  // 此写入路径没有本地元数据缓存需要在提交成功后更新。
  void committed(std::span<const String>) const override {}
};

}  // namespace

// 集中持有事务跟踪器借用的依赖，按声明逆序销毁。
struct MetadataWriter::Impl {
  // 先持有两个引擎，再构造借用它们的控制组件及写入器。
  Impl(std::shared_ptr<kv::IKVEngine> engine, std::shared_ptr<kv::IKVEngine> controlEngine, ClientGetter clientGetter)
      : engine(std::move(engine)),
        controlEngine(std::move(controlEngine)),
        // 控制存储使用独立传入的控制引擎读取许可依据。
        control(*this->controlEngine),
        // 视图从控制存储刷新各分片的写许可。
        view(control),
        // 将网络工厂交给延迟目录，暂不分配远程调用资源。
        directory(std::move(clientGetter)),
        // 写入器借用目录和许可视图，使用默认写入配置。
        writer(directory, view) {}

  // 数据引擎负责创建实际提交元数据变更的读写事务。
  std::shared_ptr<kv::IKVEngine> engine;
  // 保持控制引擎存活，供控制存储读取安全版本。
  std::shared_ptr<kv::IKVEngine> controlEngine;
  // 将控制键的数据库访问封装给许可视图。
  meta_cache_directory::ControlStore control;
  // 各次事务准备提交时从此视图取得许可。
  meta_cache_directory::client::ControlView view;
  // 负责按需建立登记和收尾共用的远程通道。
  LazyDirectory directory;
  // 由跟踪事务借用，决定哪些写入需要缓存协调。
  MetadataKeyPolicy policy;
  // 最后构造、最先销毁，停止前须排空已接纳的提交尝试。
  meta_cache_directory::client::Writer writer;
};

// 接管引擎和工厂，把相互借用的组件固定在同一个实现对象内。
MetadataWriter::MetadataWriter(std::shared_ptr<kv::IKVEngine> engine,
                               std::shared_ptr<kv::IKVEngine> controlEngine,
                               ClientGetter clientGetter)
    : impl_(std::make_unique<Impl>(std::move(engine), std::move(controlEngine), std::move(clientGetter))) {}

// 默认析构只释放成员，无法代替调用方等待异步停止。
MetadataWriter::~MetadataWriter() = default;

// 用独立事务读取各分片控制记录并生成许可，期限从刷新发起时算起，内部重试不会续期。
CoTryTask<void> MetadataWriter::refresh() { co_return co_await impl_->view.refresh(); }

// 为数据引擎的新事务加上按写集合登记缓存依赖的提交逻辑。
std::unique_ptr<kv::IReadWriteTransaction> MetadataWriter::createTransaction() {
  // 无缓存依赖时直接提交，有依赖时先准备登记并复查许可，许可过期则放弃登记并返回 kRetryable。
  return meta_cache_directory::client::trackTransaction(impl_->engine->createReadWriteTransaction(),
                                                        impl_->writer,
                                                        impl_->policy);
}

// Writer 从受理 prepare 起计数，调用方仍须自行结束并销毁未进入准备阶段的事务。
CoTask<void> MetadataWriter::stop() { return impl_->writer.stop(); }

}  // namespace hf3fs::meta::server
