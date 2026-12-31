#include "client/blob_kv/lib/BlobKvLib.h"

#include <utility>

#include "client/blob_kv/BlobReader.h"
#include "client/blob_kv/BlobWriter.h"
#include "client/blob_kv/Metrics.h"
#include "client/blob_kv/internal/Runtime.h"
#include "client/blob_kv/internal/TableAccess.h"

namespace hf3fs::blob_kv::lib {
namespace {

// 把公开写请求转换成异步客户端接受的单项请求。
blob_kv::PutReq fromLib(const PutRequest &req) {
  // 键和标签按值复制，值只借用地址与长度，依赖外层同步等待期间原内存有效。
  return {.key = req.key, .data = req.data, .size = req.size, .tags = req.tags};
}

// 复制查询键，后续若需重查，内部读计划可独立保存该键。
blob_kv::GetReq fromLib(const GetRequest &req) { return {.key = req.key}; }

// 删除只需复制用户键，墓碑及删除时间由内层统一生成。
blob_kv::DeleteReq fromLib(const DeleteRequest &req) { return {.key = req.key}; }

// 把已检查过的指针和项数转换为协程调用期间持有的请求数组。
template <typename T>
auto fromLib(const T *reqs, size_t count) {
  // 从单项重载推导目标类型，读写删除共用同一套下标映射。
  using Inner = decltype(fromLib(std::declval<const T &>()));
  // 由本地容器拥有各请求的键和标签副本。
  std::vector<Inner> innerReqs;
  // 已知输入项数，预留全部槽位以免构造期间反复搬移。
  innerReqs.reserve(count);
  // 按原始下标逐项转换，空批次不会解引用请求指针。
  for (size_t i = 0; i < count; ++i) {
    // 此处不去重，批写检查总字节数时仍会计入同键的早先项。
    innerReqs.push_back(fromLib(reqs[i]));
  }
  // 调用方持有数组直至使用其视图的协程完成。
  return innerReqs;
}

// 非空批次缺少请求数组时，直接构造与请求等长的失败结果。
template <typename LibResult>
std::vector<LibResult> makeInvalidArgResults(size_t count, std::string_view msg) {
  // 让命中标志和数据等非状态字段保持默认值。
  LibResult invalid;
  // 复制具体接口的参数说明，错误结果不借用传入的字符串视图。
  invalid.status = {.code = hf3fs::StatusCode::kInvalidArg, .message = std::string(msg)};
  // 填充构造会为每个下标复制同一失败项。
  return std::vector<LibResult>(count, std::move(invalid));
}

// 保留原始代码并复制完整诊断文本，使返回值脱离内部状态对象。
Status toLib(const hf3fs::Status &status) { return {.code = status.code(), .message = status.describe()}; }

// 将无载荷协程的完成结果压成公开状态，成功沿用默认零码。
Status toLib(const Result<Void> &result) { return result.hasError() ? toLib(result.error()) : Status{}; }

// 从目录记录提取允许通过表句柄查看的身份信息。
TableInfo toLib(TableRecord &&record) {
  // UUID 转成十六进制串，移走表名并保留建表时的微秒时间戳。
  return {.id = record.id.toHexString(), .name = std::move(record.name), .createdAtUs = record.createdAtUs};
}

// 写响应只对外报告状态，不区分实际发布和时间戳裁决后的成功跳过。
PutResult toLib(Result<blob_kv::PutRsp> &&result) {
  // 保留该键的失败原因，不影响同批其他结果。
  if (result.hasError()) return {.status = toLib(result.error())};
  // 内部写操作成功时返回默认零码。
  return {};
}

// 按外层执行结果和内层可选值区分读取失败、未命中与命中。
GetResult toLib(Result<std::optional<blob_kv::GetRsp>> &&result) {
  // 先取出错误，避免把失败项当作不存在的键。
  if (result.hasError()) return {.status = toLib(result.error())};
  // 空可选值表示未命中，返回成功并保持 found 为假。
  if (!result->has_value()) return {};

  // 得到活值后才能访问元数据及可能为空的载荷。
  auto &value = result->value();
  // 即使逻辑长度为零，存在的键也要标记为命中。
  return {.found = true,
          // 转移库持有的字节，直写外部缓冲区时这里为空。
          .data = std::move(value.data),
          // 返回键记录中的整值校验码，元数据读取也可取得。
          .crc32 = value.meta.crc32,
          // 移交标签容器，避免返回时再次复制所有键值对。
          .tags = std::move(value.meta.tags),
          // 独立返回逻辑长度，使只查元数据和外部接收都能获知值大小。
          .size = value.logicalSize};
}

// 将墓碑写入结果转换为调用方可见的删除状态和命中标志。
DeleteResult toLib(Result<blob_kv::DeleteRsp> &&result) {
  // 操作失败时不推断旧键是否存在。
  if (result.hasError()) return {.status = toLib(result.error())};
  // 内层仅在墓碑覆盖活值时报告命中。
  return {.found = result->found};
}

// 按输入顺序将异步批次的逐项结果转成交付给 SDK 的数组。
template <typename T>
auto toLib(std::vector<T> &&innerResults) {
  // 按响应类型选择单项版本，保留各操作特有的成功语义。
  using LibResult = decltype(toLib(std::declval<T &&>()));
  // 创建独立的公开结果容器，内部 Result 不越过库边界。
  std::vector<LibResult> results;
  // 为成功、失败和未命中项各保留对应位置。
  results.reserve(innerResults.size());
  // 逐项移交可复用的载荷，某项出错也继续转换余下各项。
  for (auto &result : innerResults) results.push_back(toLib(std::move(result)));
  // 返回顺序与内层请求下标一致，供调用方逐项检查。
  return results;
}

}  // namespace

// 隐藏客户端实现，让表和流式句柄可共同延长运行时寿命。
struct HF3FS_BLOB_KV_NO_EXPORT BlobKvLibClient::Impl {
  // 直接用服务配置路径在共享对象中构造地址稳定的运行时。
  explicit Impl(const std::string &configPath)
      : runtime(configPath) {}

  // 运行时持有网络、管理会话和异步客户端，负责统一停止这些资源。
  internal::Runtime runtime;
};

// 一次开表生成一份共享快照，后续操作不再按名称重新查目录。
struct HF3FS_BLOB_KV_NO_EXPORT Table::Impl {
  // 接收客户端所有权引用、目录记录及已通过校验的表配置。
  Impl(std::shared_ptr<BlobKvLibClient::Impl> owner, TableRecord record, TableConfig &&config)
      // 保留客户端实现，独立释放外层客户端对象不会切断表的访问。
      : owner(std::move(owner)),
        // 固定本次打开的布局和限制，供后续打包及读计划使用。
        config(std::move(config)),
        // 在转移目录记录之前保存内部路由使用的二进制 UUID。
        id(record.id),
        // 趁表名和特性仍完整，算出后续所有写入口共用的拒绝原因。
        readOnlyReason(computeReadOnlyReason(record)),
        // 最后才移走记录里的表名，生成对外只读信息。
        info(toLib(std::move(record))) {}

  // 将归档状态和特性兼容性归并成可缓存的只读原因。
  static std::optional<std::string> computeReadOnlyReason(const TableRecord &record) {
    // 归档直接禁止写入，即使本客户端支持全部特性。
    if (record.lifecycle.state == TableState::kArchived) {
      // 将表名写入诊断，后续拒绝请求时无需再次访问目录。
      return fmt::format("Table {} is archived", record.name);
    }
    // 可读性已经校验过，未知的只读兼容特性仍会阻止写入。
    if (auto writable = record.features.checkWritable(record.name); writable.hasError()) {
      // 复制错误文本，避免引用临时校验结果。
      return std::string(writable.error().message());
    }
    // 没有拒绝原因时才允许此句柄提交修改。
    return std::nullopt;
  }

  // Writes to an archived table or a table requiring unsupported ro_compat features fail;
  // lifecycle state and features are checked when the table is opened.
  // TODO: Refresh TableRecord periodically on long-lived Table handles (failing closed if Catalog cannot be refreshed
  // within kMinDeleteRetention) so archive/delete/feature transitions fence existing writers without reopening.
  // 每次写入只查打开时的快照，后续归档或特性变更不会自动刷新。
  bool checkWritable() const noexcept { return !readOnlyReason.has_value(); }

  // 本地拒绝不会进入异步写路径，在此补记调用和失败项并构造状态。
  [[gnu::cold]] Status failReadOnly(std::string_view api, size_t count) const {
    // 以表 UUID 和操作名称区分批写、删除和流式写入。
    const auto apiTag = tableMetricTag(id, api);
    // 作用域退出时记录本地拒绝耗时，不包含远端写入。
    monitor::ScopedLatencyWriter latTotal(overall_latency, apiTag);
    // 整批只算一次接口调用。
    num_ops.addSample(1, apiTag);
    // 将请求项数作为这次批量大小的样本。
    batch_size.addSample(count, apiTag);
    // 统计被请求的对象总量，即使没有提交任何存储操作。
    num_blobs.addSample(count, apiTag);
    // 空批次仍统计调用，但没有对象需要计入失败。
    if (count != 0) {
      // 所有被拒项统一计入只读错误码对应的失败数。
      num_failed_blobs.addSample(
          count,
          apiTag.newTagSet(monitor::TagKey::kStatusCode, StatusCode::toString(StatusCode::kReadOnlyMode)));
    }
    // 仅在已有只读原因时进入此路径，把缓存说明附在只读状态上。
    return toLib(hf3fs::Status(StatusCode::kReadOnlyMode, *readOnlyReason));
  }

  // 批写与批删共用按项拒绝逻辑，保持各自返回类型。
  template <typename LibResult>
  [[gnu::cold]] std::vector<LibResult> makeReadOnlyResults(std::string_view api, size_t count) const {
    // 生成一个默认结果作为全批填充的样本。
    LibResult rejected;
    // 只调用一次拒绝逻辑，避免按项重复累计整批指标。
    rejected.status = failReadOnly(api, count);
    // 复制到全部槽位，空批次仍返回空数组。
    return std::vector<LibResult>(count, std::move(rejected));
  }

  // 表持有客户端实现，显式关闭仍会停止其中的运行时。
  std::shared_ptr<BlobKvLibClient::Impl> owner;
  // 只读配置的地址在表实现存活期间稳定，可供两阶段读借用。
  const TableConfig config;
  // 数据操作传递该 UUID，表名重用不会使旧句柄自动指向新表。
  const Uuid id;
  // 空值表示可写，有值时保存可直接反馈给调用方的说明。
  const std::optional<std::string> readOnlyReason;
  // 保存公开信息以支持 info 按引用返回。
  const TableInfo info;
};

// 共享实现初始化时启动运行时，加载配置失败由构造路径向外传播。
BlobKvLibClient::BlobKvLibClient(const std::string &configPath)
    : impl_(std::make_shared<Impl>(configPath)) {}

// 默认析构仅释放当前引用，最后一个所有者离开才触发运行时析构。
BlobKvLibClient::~BlobKvLibClient() = default;

// 显式关闭会先停后台任务再释放客户端和网络，调用方须先排空请求。
void BlobKvLibClient::close() { impl_->runtime.close(); }

// 未传表选项的入口沿用相同的建表校验与目录写入过程。
TableResult BlobKvLibClient::createTable(std::string_view name, std::optional<uint64_t> timeoutUs) {
  // 默认不启用内联或扩展键长，原样传递调用方超时。
  return createTable(name, CreateTableOptions{}, timeoutUs);
}

// 先在本地确定表格式和配置，再按名称向目录申请创建。
TableResult BlobKvLibClient::createTable(std::string_view name,
                                         const CreateTableOptions &options,
                                         std::optional<uint64_t> timeoutUs) {
  // 使用当前客户端加载的集群布局和服务级超时设置。
  auto &runtime = impl_->runtime;
  // 目录借用键存储，后面的同步等待使它覆盖整个目录操作。
  TableCatalog catalog(runtime.client().keyStore());
  // 为新表分配独立 UUID，连同表名、当前 UTC 微秒时间和集群布局生成记录。
  auto record = runtime.makeTableRecord(Uuid::random(), name, UtcTime::now().toMicroseconds());
  // 只有显式启用时才变更内联阈值及对应的不兼容特性。
  if (options.enableInlineValues) {
    // 先保存期望身份，避免在移交记录时还从同一对象取值。
    const auto tableId = record.id;
    // 取键存储能容纳的元数据块字节上限，用于校验内联预算。
    const uint32_t budget = runtime.client().keyStore().tableConfig().key_max_meta_chunk_size();
    // 要求整条元数据记录满足内联上限，禁止放宽到外部元数据块。
    auto prepared = prepareTableMaxInlineMetaChunkSize(std::move(record),
                                                       tableId,
                                                       kInlineValueMaxSize,
                                                       budget,
                                                       /*allowExternalMetaChunk=*/false);
    // 记录或预算不合法时尚未发起目录写入。
    if (!prepared) {
      // 返回校验错误且不创建句柄。
      return {.status = toLib(prepared.error())};
    }
    // 后续键长校验与建表都必须沿用已加内联特性的记录。
    record = std::move(*prepared);
  }
  // 仅显式指定键长时检查允许范围及是否需要长键特性。
  if (options.maxKeyLen.has_value()) {
    // 在移动记录前取得用于比对的表身份。
    const auto tableId = record.id;
    // 按用户指定的字节数校验上限，超过默认值时同时登记长键特性。
    auto prepared = prepareTableMaxKeyLenIncrease(std::move(record), tableId, *options.maxKeyLen);
    // 键长无效时放弃尚未持久化的全部选项变更。
    if (!prepared) {
      // 将准备阶段的具体错误返回给建表调用者。
      return {.status = toLib(prepared.error())};
    }
    // 保留叠加了两组选项的最终目录记录。
    record = std::move(*prepared);
  }
  // 根据记录还原表配置，校验可读特性、集群归属和客户端支持的布局。
  auto config = runtime.tableConfig(record);
  // 本地无法使用该配置时不应先把表名写入目录。
  if (!config) {
    // 用配置错误结束本次建表，调用方拿不到表句柄。
    return {.status = toLib(config.error())};
  }
  // 零或缺省超时取默认微秒数，再按配置上限裁剪并生成目录操作的截止时间。
  const auto deadline = Deadline::fromTimeout(runtime.config().resolveTimeout(timeoutUs));
  // 目录先按新 UUID 初始化统计日志，即使初始化失败也会尝试排他写入表名。
  auto result = runtime.run(catalog.create(record, Client::makeUserInfo(), deadline));
  // 同名冲突或写入失败都不直接构造本地句柄。
  if (!result) {
    // 目录写入可能已生效，失败结果不含本次 UUID，按名重开只能取得当时可见的表。
    return {.status = toLib(result.error())};
  }
  // 创建成功后复用本地记录和已验证配置，无需再次往返读取目录。
  return {.table = Table(std::make_shared<Table::Impl>(impl_, std::move(record), std::move(*config)))};
}

// 按名称读取目录记录并把仍可访问的表封装为固定身份的句柄。
TableResult BlobKvLibClient::openTable(std::string_view name, std::optional<uint64_t> timeoutUs) {
  // 后续读目录和解释布局共用同一个客户端运行时。
  auto &runtime = impl_->runtime;
  // 通过键存储读取目录项，尚不访问表内用户数据。
  TableCatalog catalog(runtime.client().keyStore());
  // 将可选微秒预算解析为本次目录查询的截止时间。
  const auto deadline = Deadline::fromTimeout(runtime.config().resolveTimeout(timeoutUs));
  // 沿用 makeUserInfo 首次取得的进程 UID 和 GID，等待目录读取和解码完成。
  auto result = runtime.run(catalog.open(name, Client::makeUserInfo(), deadline));
  // 名称缺失、存储读取失败或记录无法解析时保留原错误。
  if (!result) return {.status = toLib(result.error())};
  // 已删除或已清理的记录即使仍能按名读到，也不再向调用方开放。
  if (result->lifecycle.state == TableState::kDeleted || result->lifecycle.state == TableState::kPurged) {
    // A delete under way; once done, the name is gone.
    // 统一返回表不存在，使删除过渡期和名称移除后的表现一致。
    return {.status =
                toLib(hf3fs::Status(StorageClientCode::kChunkNotFound, fmt::format("Table {} is deleted", name)))};
  }
  // 对仍可见的记录检查可读性并恢复该表的布局与键长限制。
  auto config = runtime.tableConfig(*result);
  // 不支持的格式或集群不匹配会阻止产生可用句柄。
  if (!config) return {.status = toLib(config.error())};
  // 归档表也能到达这里，由表实现保存只读原因供写入口检查。
  return {.table = Table(std::make_shared<Table::Impl>(impl_, std::move(*result), std::move(*config)))};
}

// 接管已完成校验的表实现，句柄副本此后共享同一身份。
Table::Table(std::shared_ptr<Impl> impl)
    : impl_(std::move(impl)) {}

// 返回打开时保存的公开信息，不触发目录刷新。
const TableInfo &Table::info() const { return impl_->info; }

// 按整批覆盖策略执行写入，保持各项状态与输入下标对应。
std::vector<PutResult> Table::batchPut(const PutRequest *reqs,
                                       size_t count,
                                       bool overwrite,
                                       std::optional<uint64_t> timeoutUs) {
  // 空批次允许空地址，非空批次必须先验证数组再检查写权限。
  if (count != 0 && reqs == nullptr) {
    // 无法遍历请求时为每项返回参数错误，不进入存储路径。
    return makeInvalidArgResults<PutResult>(count, "batchPut reqs is null with non-zero count");
  }
  // 归档或存在不支持的只读兼容特性时整批拒绝。
  if (!impl_->checkWritable()) [[unlikely]] {
    // 以批写接口记一次拒绝，按原项数返回只读错误。
    return impl_->makeReadOnlyResults<PutResult>(kPutApi, count);
  }
  // 复用表所属的运行时，将异步请求调度到其处理线程池。
  auto &runtime = impl_->owner->runtime;
  // 请求副本持有键和标签，调用方的值缓冲区仍须保持有效。
  auto innerReqs = fromLib(reqs, count);
  // 等待内层打包、写入和时间戳裁决结束，重复键的早先项沿用最后一项的结果。
  return toLib(runtime.run(runtime.client().batchPut(impl_->id, innerReqs, overwrite, timeoutUs, impl_->config)));
}

// 在同一同步调用中完成查键和按需取值，只读表也可使用。
std::vector<GetResult> Table::batchGet(const GetRequest *reqs,
                                       size_t count,
                                       bool metaOnly,
                                       std::optional<uint64_t> timeoutUs) {
  // 项数非零时必须能从请求数组中取得每个查询键。
  if (count != 0 && reqs == nullptr) {
    // 用参数错误占满各槽位，避免将坏请求表示为键未命中。
    return makeInvalidArgResults<GetResult>(count, "batchGet reqs is null with non-zero count");
  }
  // 从表的持有者取出执行查询所需的异步客户端。
  auto &runtime = impl_->owner->runtime;
  // 按调用方顺序复制键，供内层建立元数据请求和结果映射。
  auto innerReqs = fromLib(reqs, count);
  // 只查元数据时仍返回命中项的逻辑长度，但不展开内联值或调度 HDD 读取。
  return toLib(runtime.run(runtime.client().batchGet(impl_->id, innerReqs, metaOnly, timeoutUs, impl_->config)));
}

// 公开读计划将内层状态与其来源表绑定，并能延迟报告整批输入错误。
struct HF3FS_BLOB_KV_NO_EXPORT PreparedBatchGet::Impl {
  // 固定表实现，保证可能重读时借用的配置仍在，也供完成阶段核对归属。
  std::shared_ptr<Table::Impl> table_;
  // 保存查键结果、物理读取计划和首次准备时确定的截止时间。
  blob_kv::PreparedBatchGet inner_;
  // 仅外层未能构造请求数组时记录原始项数和统一错误。
  std::optional<std::pair<size_t, Status>> invalidBatch_;
};

// 查键时已带回内联字节，完成阶段才把它们复制到目标缓冲区或按计划读取 HDD。
PreparedBatchGet Table::prepareBatchGet(const GetRequest *reqs, size_t count, std::optional<uint64_t> timeoutUs) {
  // 非空批次缺少数组时无法逐键规划，但仍要遵守两阶段接口。
  if (count != 0 && reqs == nullptr) {
    // 返回可移动的失败计划，调用方在完成阶段统一取得错误。
    return PreparedBatchGet(std::make_unique<PreparedBatchGet::Impl>(PreparedBatchGet::Impl{
        // 无效计划仍绑定来源表，防止交给其他表时跳过归属检查。
        .table_ = impl_,
        // 未调度任何查询，内部计划保持为空。
        .inner_ = {},
        // 单独保留失败信息，不能从空计划中反推请求数。
        .invalidBatch_ =
            std::pair<size_t, Status>{
                // 用调用方声明的项数维持 size 和最终结果长度。
                count,
                // 保存非空批次缺少数组的错误，后续不再解引用原请求。
                toLib(hf3fs::Status(StatusCode::kInvalidArg, "prepareBatchGet reqs is null with non-zero count")),
            },
    }));
  }
  // 正常计划由来源表的异步客户端建立。
  auto &runtime = impl_->owner->runtime;
  // 按序复制键，内层需要重读时另存请求，不借用这个局部数组。
  auto innerReqs = fromLib(reqs, count);
  // 公开准备接口始终规划完整值，等待元数据查询完成后才能提供各项长度。
  auto inner =
      runtime.run(runtime.client().prepareBatchGet(impl_->id, innerReqs, /*metaOnly=*/false, timeoutUs, impl_->config));
  // 将计划装入独占对象，供调用方在两次同步调用之间安排内存。
  return PreparedBatchGet(std::make_unique<PreparedBatchGet::Impl>(PreparedBatchGet::Impl{
      // 延长配置和运行时的生命周期直至计划被消费或丢弃。
      .table_ = impl_,
      // 移交已经填好的结果槽位和待执行的读计划。
      .inner_ = std::move(inner),
      // 此时每项的业务错误均由内部计划携带，无需另存整批参数错误。
      .invalidBatch_ = std::nullopt,
  }));
}

// 按值接管计划并一次性完成读取，无论哪条返回路径都会释放本次持有的计划。
std::vector<GetResult> Table::finishBatchGet(PreparedBatchGet prepared) {
  // 移动后的源对象已没有内部计划。
  if (!prepared.impl_) {
    // 再次交入空对象只得到空结果，不会重复读取或写入目标内存。
    return {};
  }
  // 比较实现地址，同一表的句柄副本可用，按相同名称重新打开的句柄不可用。
  if (prepared.impl_->table_.get() != impl_.get()) {
    // 此时尚未消费查键结果，调用方只能依据错误状态判断本次失败。
    GetResult invalid;
    // 归属错误优先于准备阶段保存的参数错误。
    invalid.status = toLib(hf3fs::Status(StatusCode::kInvalidArg, "PreparedBatchGet does not belong to this Table"));
    // 根据计划类型取回原项数，整批无效时内部数组本身为空。
    const size_t count =
        prepared.impl_->invalidBatch_ ? prepared.impl_->invalidBatch_->first : prepared.impl_->inner_.size();
    // 逐项拒绝跨表消费，不触碰计划附带的外部缓冲区。
    return std::vector<GetResult>(count, std::move(invalid));
  }
  // 归属正确后再处理准备时缺少请求数组的情况。
  if (prepared.impl_->invalidBatch_) {
    // 创建可复制到每个下标的失败项。
    GetResult invalid;
    // 沿用准备阶段的原始诊断，不再尝试查键。
    invalid.status = prepared.impl_->invalidBatch_->second;
    // 按保存的请求数还原整批失败结果。
    return std::vector<GetResult>(prepared.impl_->invalidBatch_->first, std::move(invalid));
  }
  // 通过已核对的表取得客户端，显式关闭后不能再完成计划。
  auto &runtime = impl_->owner->runtime;
  // 无需 HDD 读取时在当前线程展开内联值并完成统计，否则保留计划待调度。
  auto local = runtime.client().tryCompleteBatchGetLocally(&prepared.impl_->inner_);
  // 可选结果是否有值决定本次是否还需要执行协程。
  auto innerResults = local.has_value()
                          // 本地已完成时直接接收结果，包括空批次和逐项错误。
                          ? std::move(*local)
                          // 外置值读到 kChunkNotFound 时沿用原截止时间重查一次键记录，查键失败保留原缺块错误。
                          : runtime.run(runtime.client().finishBatchGet(std::move(prepared.impl_->inner_)));
  // 重查仍指向同一外置版本时报数据损坏，键消失则返回未命中，新值另存于结果中。
  return toLib(std::move(innerResults));
}

// 接管表与计划组成的唯一状态，完成阶段通过移动消费它。
PreparedBatchGet::PreparedBatchGet(std::unique_ptr<Impl> impl)
    : impl_(std::move(impl)) {}

// 析构未完成的计划会释放持有的表引用，不接管调用方的输出内存。
PreparedBatchGet::~PreparedBatchGet() = default;
// 移动构造转交唯一指针，源对象随后可按空批次查询。
PreparedBatchGet::PreparedBatchGet(PreparedBatchGet &&) noexcept = default;
// 移动赋值会释放目标原先持有的计划，不触发隐式读取。
PreparedBatchGet &PreparedBatchGet::operator=(PreparedBatchGet &&) noexcept = default;

// 统一报告正常、无效及已移动计划的请求数量。
size_t PreparedBatchGet::size() const noexcept {
  // 先检查唯一指针，移动后已没有内部数组可访问。
  if (!impl_) {
    // 空对象对外呈现零个槽位。
    return 0;
  }
  // 参数错误使准备阶段没有建立内部结果数组。
  if (impl_->invalidBatch_) {
    // 返回准备时保存的项数，直到完成阶段才按此数量构造错误结果。
    return impl_->invalidBatch_->first;
  }
  // 正常计划按结果槽位计数，未命中和失败项也包含在内。
  return impl_->inner_.size();
}

// 查询指定下标需要的目标字节数，供第二阶段之前分配内存。
uint64_t PreparedBatchGet::valueSize(size_t index) const noexcept {
  // 已移动或整批无效的对象没有可填充的数据。
  if (!impl_ || impl_->invalidBatch_) {
    // 零表示无需分配，不能据此判断键是否存在。
    return 0;
  }
  // 内层会排除越界、失败和无待取值的槽位，再给出逻辑长度。
  return impl_->inner_.valueSize(index);
}

// 为单项登记调用方提供的目标内存，写入发生在完成阶段。
void PreparedBatchGet::setOutputBuffer(size_t index, uint8_t *dst, size_t size) {
  // 没有可用计划时忽略绑定，保留原有整批结果。
  if (!impl_ || impl_->invalidBatch_) {
    // 不保存地址，也不改变空计划或整批错误。
    return;
  }
  // 非零长度不能与空地址组成有效的内存视图。
  if (dst == nullptr && size != 0) {
    // 用空视图触发内层长度检查，有待取值时解除旧绑定并将该项标为参数错误。
    impl_->inner_.setOutputBuffer(index, {});
    // 不再用无效地址构造非空视图。
    return;
  }
  // 借用目标字节区间，内层只接受与计划完全等长的缓冲区，零计划长度直接忽略。
  impl_->inner_.setOutputBuffer(index, std::span<uint8_t>(dst, size));
}

// 请求按键发布带时间戳的墓碑，物理数据留待按引用回收。
std::vector<DeleteResult> Table::batchDelete(const DeleteRequest *reqs,
                                             size_t count,
                                             std::optional<uint64_t> timeoutUs) {
  // 非空请求需要可访问的删除键数组。
  if (count != 0 && reqs == nullptr) {
    // 数组缺失时逐项报参数错误，不能解释为没有可删的值。
    return makeInvalidArgResults<DeleteResult>(count, "batchDelete reqs is null with non-zero count");
  }
  // 删除需要改写键记录，必须与写入遵守相同的权限限制。
  if (!impl_->checkWritable()) [[unlikely]] {
    // 按删除操作统计拒绝并为所有键返回只读状态。
    return impl_->makeReadOnlyResults<DeleteResult>(kDeleteApi, count);
  }
  // 使用表所属运行时提交删除协程。
  auto &runtime = impl_->owner->runtime;
  // 复制各键并保留原下标，内层可跳过非法键后按下标回填。
  auto innerReqs = fromLib(reqs, count);
  // 同批墓碑共用删除时间，只有裁决为 kOverwrittenValue 的项才返回 found 为真。
  return toLib(runtime.run(runtime.client().batchDelete(impl_->id, innerReqs, timeoutUs, impl_->config)));
}

// 读句柄独占快照和游标，同时与表共享客户端的生命周期。
struct HF3FS_BLOB_KV_NO_EXPORT BlobReader::Impl {
  // 内层读者借用客户端，先声明所有者使其在读者之后析构。
  std::shared_ptr<BlobKvLibClient::Impl> owner;
  // 保存内层读者，后续顺序读和区间读共用其在途标记。
  blob_kv::BlobReader inner;
};

// 用只取元数据和内联内容的查询打开单键读者，不预读 HDD 上的整值。
OpenBlobResult Table::openBlob(std::string_view key, std::optional<uint64_t> timeoutUs) {
  // 从当前表取得查键以及后续按需读取所用的运行时。
  auto &runtime = impl_->owner->runtime;
  // 等待内层建立快照，按表配置解释键并复制读者所需的布局。
  auto opened = runtime.run(runtime.client().openBlob(impl_->id, key, timeoutUs, impl_->config));
  // 先区分查键失败和查询成功但没有活值。
  if (opened.hasError()) {
    // 出错时只返回诊断，调用方没有可继续使用的读者。
    return {.status = toLib(opened.error()), .reader = std::nullopt};
  }
  // 查询成功但键不存在或已被墓碑遮蔽。
  if (!opened->has_value()) {
    // 以零码和空句柄表示未命中，区别于可打开的零字节值。
    return {.status = {}, .reader = std::nullopt};
  }
  // 命中时将本次快照装入可移动的公开句柄。
  return {.status = {},
          .reader = BlobReader(std::make_unique<BlobReader::Impl>(BlobReader::Impl{
              // 即使表句柄先释放，读者仍持有其运行时。
              .owner = impl_->owner,
              // 取出成功结果中的实际读者，转移快照而不复制值字节。
              .inner = std::move(**opened),
          }))};
}

// 由表将已经打开的读者交给唯一所有者。
BlobReader::BlobReader(std::unique_ptr<Impl> impl)
    : impl_(std::move(impl)) {}

// 释放内部快照后再放弃对运行时的引用。
BlobReader::~BlobReader() = default;
// 移动时连同当前位置和累计校验码一起转交。
BlobReader::BlobReader(BlobReader &&) noexcept = default;
// 替换目标原有的读者，后续操作沿用源读者的进度。
BlobReader &BlobReader::operator=(BlobReader &&) noexcept = default;

// 从快照读取逻辑总长，不因已读部分而缩短。
uint64_t BlobReader::size() const noexcept { return impl_->inner.size(); }
// 内层以总长度减去顺序游标得到剩余字节数。
uint64_t BlobReader::remaining() const noexcept { return impl_->inner.remaining(); }
// 返回元数据中预期的整值校验码，不是当前已读前缀的累计值。
uint32_t BlobReader::crc32c() const noexcept { return impl_->inner.crc32c(); }
// 引用来自内部快照，调用方须确保对应实现尚未销毁。
const std::map<std::string, std::string> &BlobReader::tags() const noexcept { return impl_->inner.tags(); }

// 从当前游标同步读取至多一个目标缓冲区的内容。
BlobReadResult BlobReader::readNext(uint8_t *dst, size_t size, std::optional<uint64_t> timeoutUs) {
  // 非空目标必须有可写地址，零长度允许空指针。
  if (dst == nullptr && size != 0) {
    // 在调度前拒绝无效内存，返回零字节且不动游标。
    return {.status = toLib(hf3fs::Status(StatusCode::kInvalidArg, "readNext dst is null with non-zero size")),
            .bytesRead = 0};
  }
  // 顺序读与区间读共用原子在途标记，已有读取时直接报参数错误，持有标记的协程退出时释放它。
  auto readRes = impl_->owner->runtime.run(impl_->inner.readNext(std::span<uint8_t>(dst, size), timeoutUs));
  // 读取或末尾校验出错时内层不会提交本次游标变化。
  if (readRes.hasError()) {
    // 零字节配合失败状态表示无可用结果，目标区可能已有部分内容。
    return {.status = toLib(readRes.error()), .bytesRead = 0};
  }
  // 成功时返回实际推进量，目标为空或到达末尾都会得到零。
  return {.status = {}, .bytesRead = *readRes};
}

// 按显式偏移同步读取多段，共享读者的互斥检查但不更新顺序读进度。
Status BlobReader::readRanges(const BlobReadRange *ranges, size_t count, std::optional<uint64_t> timeoutUs) {
  // 只有零项时才允许省略区间描述数组。
  if (count != 0 && ranges == nullptr) {
    // 数组缺失直接失败，不进入读协程或发起存储请求。
    return toLib(hf3fs::Status(StatusCode::kInvalidArg, "readRanges ranges is null with non-zero count"));
  }
  // 内层先校验全部区间再读非空段，即使有些段已写入，失败时也只返回整体错误。
  return toLib(
      impl_->owner->runtime.run(impl_->inner.readRanges(std::span<const BlobReadRange>(ranges, count), timeoutUs)));
}

// 同一次上传的状态由写句柄独占，客户端运行时则可由多个句柄共享。
struct HF3FS_BLOB_KV_NO_EXPORT BlobWriter::Impl {
  // 保持被写者借用的客户端存活，成员逆序析构时最后释放此引用。
  std::shared_ptr<BlobKvLibClient::Impl> owner;
  // 内层写者保存暂存数据、分片进度和分配记录的条件更新标记。
  blob_kv::BlobWriter inner;
};

// 为一个已知总长度的值打开顺序上传，尚未发布键记录。
OpenWriteResult Table::openWrite(std::string_view key,
                                 uint64_t totalSize,
                                 const BlobWriteOptions &options,
                                 std::optional<uint64_t> timeoutUs) {
  // 只读句柄在规划分片和探测旧键之前就拒绝写入。
  if (!impl_->checkWritable()) [[unlikely]] {
    // 按一个对象记录流式写失败，不交付写句柄。
    return {.status = impl_->failReadOnly("blob_write", /*count=*/1), .writer = std::nullopt};
  }
  // 后续打开和分次追加都使用当前表所属客户端。
  auto &runtime = impl_->owner->runtime;
  // 将公开写选项转换为内层规划和最终发布共用的参数。
  blob_kv::BlobWriteOptions innerOptions{
      // 复制标签以计算记录开销，内层写者也会保存提交所需的副本。
      .tags = options.tags,
      // 禁止覆盖时打开会预查活键，提交仍需处理期间的竞争。
      .overwrite = options.overwrite,
  };
  // 多片值在此预分配块标识，直到首次刷写才创建 Pending 记录。
  auto opened =
      runtime.run(runtime.client().openWrite(impl_->id, key, totalSize, innerOptions, timeoutUs, impl_->config));
  // 规划不合法或预查失败时未取得可追加的写者。
  if (opened.hasError()) {
    // 保留具体失败码，例如禁止覆盖时已有活键。
    return {.status = toLib(opened.error()), .writer = std::nullopt};
  }
  // 仅打开成功才把上传状态交给调用方继续操作。
  return {.status = {},
          .writer = BlobWriter(std::make_unique<BlobWriter::Impl>(BlobWriter::Impl{
              // 令写者在表句柄释放后仍能通过原客户端执行操作。
              .owner = impl_->owner,
              // 移交已经确定的写入计划及覆盖策略。
              .inner = std::move(*opened),
          }))};
}

// 接收唯一实现，此后每次追加都推进同一份上传状态。
BlobWriter::BlobWriter(std::unique_ptr<Impl> impl)
    : impl_(std::move(impl)) {}

// 默认析构不执行提交或中止，未关闭的分配记录可能需要后台核查。
BlobWriter::~BlobWriter() = default;
// 转交当前上传及此前已接收的全部进度。
BlobWriter::BlobWriter(BlobWriter &&) noexcept = default;
// 覆盖目标原有实现不会自动提交其暂存字节。
BlobWriter &BlobWriter::operator=(BlobWriter &&) noexcept = default;

// 直接读取打开时声明的总长，作为提交时的完整性条件。
uint64_t BlobWriter::size() const noexcept { return impl_->inner.size(); }
// 返回已接收字节数，包含尚未刷到 HDD 的暂存内容。
uint64_t BlobWriter::writtenBytes() const noexcept { return impl_->inner.writtenBytes(); }
// 内层只把已提交和已中止视为结束，失败的写者可能仍需中止。
bool BlobWriter::isFinished() const noexcept { return impl_->inner.isFinished(); }

// 同步追加一段连续字节，内层以同一在途标记排斥并发追加、提交和中止。
Status BlobWriter::write(const uint8_t *data, size_t size, std::optional<uint64_t> timeoutUs) {
  // 先检查非空输入是否缺少源地址，避免构造无效视图。
  if (data == nullptr && size != 0) {
    // 此错误在进入内层前返回，尚未修改累计字节和上传状态。
    return toLib(hf3fs::Status(StatusCode::kInvalidArg, "write data is null with non-zero size"));
  }
  // 多片值暂存满四块后，有更多输入才在追加前刷写，恰好填满的尾批可留到提交。
  return toLib(impl_->owner->runtime.run(impl_->inner.write(std::span<const uint8_t>(data, size), timeoutUs)));
}

// 请求结束上传，只有累计长度匹配才会进入发布流程。
Status BlobWriter::commit(std::optional<uint64_t> timeoutUs) {
  // 非分片值复用单项批写，多片值刷完尾段后按时间戳裁决，关闭分配记录失败不改变裁决结果。
  return toLib(impl_->owner->runtime.run(impl_->inner.commit(timeoutUs)));
}

// 丢弃尚未提交的暂存内容，已提交或已中止的写者可重复调用。
Status BlobWriter::abort(std::optional<uint64_t> timeoutUs) {
  // 发布结果不确定时内层已清除分配记录的 ETag，中止会跳过条件写，留给维护端核查引用。
  return toLib(impl_->owner->runtime.run(impl_->inner.abort(timeoutUs)));
}

}  // namespace hf3fs::blob_kv::lib

namespace hf3fs::blob_kv::internal {

// 仓内入口直接交付内部计划，允许调用方选择只查元数据。
PreparedBatchGet TableAccess::prepareBatchGet(const lib::Table &table,
                                              std::span<const lib::GetRequest> reqs,
                                              bool metaOnly,
                                              std::optional<uint64_t> timeoutUs) {
  // 借用表实现，调用方须让它覆盖计划使用配置的整个期间。
  const auto &tableImpl = *table.impl_;
  // 使用该表所属的客户端，内部计划本身不持有公开表句柄。
  auto &runtime = tableImpl.owner->runtime;
  // 按视图中的请求数复制查询键，保留输出槽位顺序。
  auto innerReqs = lib::fromLib(reqs.data(), reqs.size());
  // 在当前表配置下等待查键完成，保留调用方的读取模式及本次超时预算。
  return runtime.run(runtime.client().prepareBatchGet(tableImpl.id, innerReqs, metaOnly, timeoutUs, tableImpl.config));
}

// 消费仓内计划，额外保留公开结果未单列的外部缓冲区写入标志。
std::vector<TableAccess::GetResult> TableAccess::finishBatchGet(const lib::Table &table, PreparedBatchGet prepared) {
  // 此路径没有公开计划的归属检查，调用方负责提供原表。
  auto &runtime = table.impl_->owner->runtime;
  // 先尝试本地完成，纯元数据查询或只涉及内联值的批次无需再调度 HDD 读取。
  auto local = runtime.client().tryCompleteBatchGetLocally(&prepared);
  // 有待取的 HDD 数据时才移交计划并等待异步读取和可能的重查。
  auto innerResults =
      local.has_value() ? std::move(*local) : runtime.run(runtime.client().finishBatchGet(std::move(prepared)));
  // 为每项同时保存公开结果和实际写入位置的标志。
  std::vector<GetResult> results;
  // 结果与原始请求一一对应，提前预留全部项的空间。
  results.reserve(innerResults.size());
  // 逐项在移动响应前提取调用方判断数据来源所需的信息。
  for (auto &innerResult : innerResults) {
    // 仅成功且命中时才检查直写标志，避免误用失败或未命中项的输出内存。
    const bool readIntoOutputBuffer =
        innerResult.hasValue() && innerResult->has_value() && (**innerResult).readIntoOutputBuffer;
    // 将标志与同一项转换后的结果配对，重读返回替代值时应使用结果中的数据。
    results.push_back({.result = lib::toLib(std::move(innerResult)), .readIntoOutputBuffer = readIntoOutputBuffer});
  }
  // 依照请求顺序交还所有结果，调用方可逐项选取有效载荷。
  return results;
}

}  // namespace hf3fs::blob_kv::internal
