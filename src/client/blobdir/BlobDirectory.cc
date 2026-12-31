#include "BlobDirectory.h"

#include <algorithm>
#include <array>
#include <folly/Math.h>
#include <folly/lang/Bits.h>

#include "client/blobdir/Internal.h"
#include "client/storage/StorageClientImpl.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/utils/MurmurHash3.h"
#include "fbs/storage/ChunkIdPrefix.h"

// The addressing side of BlobDirectory: construction, chunk id encoding/parsing and
// chain routing — pure protocol, no IO. The IO paths live in Read.cc (stat/read/list),
// Write.cc (the put path) and Remove.cc (deletion and the GC sweeps).

namespace hf3fs::blobdir {

namespace detail {

// 为不同实现文件中的对象操作提供统一的统计入口。
monitor::OperationRecorder &opRecorder() {
  // 首次调用时构造共享记录器，开启错误码维度以区分失败原因。
  static monitor::OperationRecorder recorder("blob_dir.op", std::nullopt, true /*recordErrorCode*/);
  // 返回长期存活的实例，单次操作只持有自己的计时守卫。
  return recorder;
}

}  // namespace detail

namespace {

// Full chunk id byte layout (every value below is a
// protocol constant baked into on-disk ids — never change any of them):
//
//   index : [0x04][0x01][8B dirInode BE][1B nameLen][name]      11 + nameLen
//   data i: [0x00][0x01][8B dirInode BE][16B putUuid][2B i BE]  28 fixed
//   marker: [0x04][0x01][8B dirInode BE][0x00][16B putUuid]   27 fixed
//
// Both namespaces share the isomorphic header [type][0x01][8B dirInode], so one codec
// covers them; the namespaces themselves are told apart by byte 0 alone. Within the
// index namespace, nameLen = 0 is reserved for receipts (user names cannot be empty).
// The data namespace's byte 0 must stay DataChunk (0x00): the blob
// backend derives sibling physical chunks by rewriting it. The index namespace's byte 0
// (0x04) is the first value outside StorageClientBlobImpl's ChunkType range 0x00~0x03 and
// is deliberately not a valid blob-backend id. Byte 1 = 0x01 marks the blob-dir
// sub-namespace under either type byte (files keep this byte 0x00 in their 16-byte
// layout — the reserved field of meta::ChunkId documents the reservation on its side).
//
// Prefix freedom: data ids are fixed length, so no two can be prefixes;
// the index namespace's nameLen byte pins its total id length, giving (a) no valid id is
// a prefix of another and (b) no valid id is a proper prefix or extension of an
// incrementedAsBigEndian() range endpoint: validateName() bans all-0xff names, so an
// endpoint's carry always stops inside the name field — it never rewrites nameLen or
// earlier structure bytes, the endpoint keeps the exact [header][nameLen][name] shape
// and length of the ids it bounds, and nameLen-pinned lengths leave no room for
// mutual-prefix ids around it. Receipts have the same properties: their UUID suffix
// has fixed length; incrementing an all-0xff UUID carries into nameLen = 1 with an
// all-zero suffix, below every valid one-byte name
// (NUL is forbidden), so no valid name is a prefix of that endpoint either.
// Both properties matter because byte-inverted metadata keys can change the relative
// order of an id and its extensions. A range scan can then skip keys, even for a
// range that should contain exactly one id.
// Consequently every point operation uses [id, id.incrementedAsBigEndian()) —
// never rangeEndForCurrentChunk(), which appends 0x00 and makes the id a prefix of its
// own endpoint.
// 数据键保留逻辑数据类型，供对象后端派生其他物理块键。
constexpr char kDataChunkType = static_cast<char>(storage::ChunkIdPrefix::Data);
// 索引和提交回执共用独立类型，必须交给原始链复制客户端。
constexpr char kIndexChunkType = static_cast<char>(storage::ChunkIdPrefix::BlobDirIndex);
// 第二字节区分对象目录与同样使用数据类型的普通文件。
constexpr char kNamespaceByte = static_cast<char>(storage::DataChunkSubtype::BlobDir);
// 两类键都用十字节前缀确定命名空间和目录。
constexpr size_t kNsPrefixLength = 10;  // [type][namespace][8B dirInode]

// The dir inode sits at bytes [2, 10) big-endian — the same offset and byte order as the
// inode field of file chunk ids (meta::ChunkId, src/fbs/meta/Schema.h), so per-inode
// tooling can extract it with one set of offsets.
// 把块类型和目录号编码为可直接用于整目录扫描的二进制前缀。
std::string nsPrefix(char type, meta::InodeId dirId) {
  std::string prefix;
  // 多留一个字节，索引键还要写名字长度或回执标志。
  prefix.reserve(kNsPrefixLength + 1);
  // 首字节决定后续操作使用哪个存储接口。
  prefix.push_back(type);
  // 写入目录子类型，使范围清理能排除普通文件。
  prefix.push_back(kNamespaceByte);
  // 目录号按大端转成八个字节，使键序与无符号编号顺序一致。
  auto inode = folly::bit_cast<std::array<char, 8>>(folly::Endian::big64(dirId.u64()));
  // 按固定长度追加，目录号中的零字节也必须保留。
  prefix.append(inode.data(), inode.size());
  // 调用方可继续拼接名称或代际标识，也可直接求前缀范围。
  return prefix;
}

// All ids under `prefix` form the range [prefix, prefix + 1) in lexicographic order.
// 将同一前缀的所有后缀归入左闭右开的扫描区间。
std::pair<storage::ChunkId, storage::ChunkId> prefixRange(std::string prefix) {
  // 下界使用前缀本身，不需要枚举最小合法后缀。
  storage::ChunkId begin(std::move(prefix));
  // 把整个前缀按大端加一，允许末尾连续满字节向前进位。
  auto end = begin.incrementedAsBigEndian();
  // 两个端点都交由调用方持有，供跨页扫描复用。
  return {std::move(begin), std::move(end)};
}

// Chain routing hash for index chunks. The function and its seed are protocol
// constants: readers recompute this hash to locate existing chunks, so changing either
// silently breaks addressing of every existing blob directory.
// 选链种子属于持久化寻址约定，变更会使旧名字落到其他槽位。
constexpr uint32_t kNameHashSeed = 0xB10BD1E5;

// 按原始名称字节计算索引和默认布局首块共用的散列值。
uint64_t hashName(std::string_view name) {
  // 为算法的两个六十四位输出字预留空间。
  uint64_t out[2];
  // 显式传入字节数，不依赖字符串终止符或字符编码。
  MurmurHash3_x64_128(name.data(), int(name.size()), kNameHashSeed, out);
  // 只取第一个输出字参与条带取模。
  return out[0];
}

// 将散列值映射到布局槽位，物理链号稍后再从路由表解析。
Result<flat::ChainRef> chainAt(const meta::Layout &layout, uint64_t hashValue) {
  // 取出布局原有的链下标序列，不在点查前去重。
  auto chains = detail::layoutChains(layout);
  // 拒绝空条带，避免下式对零取模。
  RETURN_ON_ERROR(chains);
  // 保留链表编号及版本，同一槽位在不同链表中可能对应不同链。
  return flat::ChainRef(layout.tableId, layout.tableVersion, (*chains)[hashValue % chains->size()]);
}

}  // namespace

// 固定数据后端和暂存池的所有权，再为索引找到可执行原子更新的客户端。
BlobDirectory::BlobDirectory(std::shared_ptr<StorageClient> storage,
                             std::shared_ptr<net::RDMABufPool> stagingPool,
                             uint32_t removeBatchSize,
                             uint32_t listBatchSize)
    // 清理每批至少允许一个对象，防止配置为零时无法推进。
    : removeBatchSize_(std::max(1u, removeBatchSize)),
      // 列举也需要非零页容量，但与清理使用不同上限。
      listBatchSize_(std::max(1u, listBatchSize)),
      // 持有后端以覆盖后面借用的两个实现指针的生命周期。
      storage_(std::move(storage)),
      // 写会话提交时才租用暂存缓冲，纯读和回收允许空池。
      stagingPool_(std::move(stagingPool)),
      // 索引客户端在辨认实际后端后赋值。
      indexStorage_(nullptr) {
  // The blob backend can neither express InlineChunk writes nor address the 0x04 index
  // namespace (class comment): route the index namespace to its raw CR client, whose
  // lifetime storage_ covers. Data-namespace ops stay on the blob client — its logical
  // deletion and CR/EC handling must see every data chunk.
  // 保留对象后端指针，后续还需查询直写纠删码和批量删除配置。
  blobStorage_ = dynamic_cast<storage::client::blob::StorageClientBlobImpl *>(storage_.get());
  // 对象后端只接收逻辑数据键，索引必须绕过其类型转换。
  if (blobStorage_ != nullptr) {
    // 借用内部链复制实现，供内联索引和回执读写共用。
    indexStorage_ = dynamic_cast<storage::client::StorageClientImpl *>(&blobStorage_->getRawClient());
  } else {
    // 直接接入链复制时，两个命名空间共用传入的客户端。
    indexStorage_ = dynamic_cast<storage::client::StorageClientImpl *>(storage_.get());
  }
  // 无法取得具体链复制实现时构造即致命失败，后续代码会直接解引用。
  XLOGF_IF(FATAL, indexStorage_ == nullptr, "blob directory requires a CR or blob storage client");
}

// 允许挂载端在线调整两个独立的批量上限。
void BlobDirectory::setBatchSizes(uint32_t removeBatchSize, uint32_t listBatchSize) {
  // 已启动的代际清理沿用原快照，新任务读取调整后的值。
  removeBatchSize_.store(std::max(1u, removeBatchSize), std::memory_order_relaxed);
  // 列举下一轮重新取页容量，两次原子写不提供成对快照。
  listBatchSize_.store(std::max(1u, listBatchSize), std::memory_order_relaxed);
}

// 由单键或范围下界选择后端，调用方另行校验键是否合法。
BlobDirectory::StorageClient &BlobDirectory::storageFor(const storage::ChunkId &id) const {
  // 借用键字节，只需检查首字节即可识别索引。
  const auto &data = id.data();
  // 只有非空的索引类键走原始客户端，其他输入沿用数据后端。
  return !data.empty() && data[0] == kIndexChunkType ? *indexStorage_ : *storage_;
}

// 写端确认首块与索引同链后，再判断是否应让首块单独写入。
bool BlobDirectory::combinedCommitEligible(uint32_t chunk0Length, uint32_t chunkSize) const {
  // 仅对象后端的满块可能需要保留直接纠删码写入机会。
  if (blobStorage_ != nullptr && chunk0Length == chunkSize) {
    // A full chunk 0 on the blob backend belongs to its direct-EC write path: fusing it
    // into the raw batch would demote the data to CR form and leave the EC conversion to
    // a later ec_worker rewrite. Same static gates the blob client itself applies
    // (BatchWrite.cc writeImpl); its dynamic fallbacks (mapping/divisibility/chain
    // availability) still land CR, costing only the missed fusion.
    // 读取当前后端配置，和实际写入入口使用同一组静态条件。
    const auto &config = blobStorage_->getConfig();
    // 直写开关开启且达到字节阈值时，交给对象后端判断动态条件。
    if (config.direct_write_ec() && chunk0Length >= config.direct_wirte_ec_threshould()) {
      // 禁止把首块并入原始更新批次，索引需等数据写完再发布。
      return false;
    }
  }
  // 调用方已确认同链，可以把首块和索引放进同一批更新。
  return true;
}

// 在使用 inode 中的目录寻址规则前检查类型和协议版本。
Result<Void> BlobDirectory::checkDirFormat(const meta::Inode &dir) {
  // 先判定对象目录，避免访问普通 inode 不具备的扩展字段。
  if (!dir.isBlobDir()) {
    // 类型不符属于传入对象错误。
    return makeError(StatusCode::kInvalidArg, fmt::format("inode {} is not a blob directory", dir.id));
  }
  // 这里检查的是目录寻址格式，单个对象的格式另由索引解码器检查。
  const auto version = dir.asDirectory().blobDir->formatVersion;
  // 只接受不高于本客户端能力的目录格式。
  if (version > meta::BlobDirInfo::kCurrentFormatVersion) {
    // 遇到新版立即停止，避免按旧键规则访问错误范围。
    return makeError(StatusCode::kNotSupported,
                     fmt::format("blob directory {} uses format version {}, this client supports up to {}",
                                 dir.id,
                                 version,
                                 meta::BlobDirInfo::kCurrentFormatVersion));
  }
  // 调用方可以继续从目录取布局并定位名称。
  return Void{};
}

// 为新写会话选择当前布局，历史对象仍按各自索引读取。
std::optional<meta::Layout> BlobDirectory::putDataLayout(const meta::Directory &dir) {
  // 没有对象目录信息或尚未配置独立布局时沿用索引布局。
  if (!dir.isBlobDir() || dir.blobDir->dataLayouts.empty()) return std::nullopt;
  // 追加列表末项是新写入使用的布局，旧项留给目录回收。
  return dir.blobDir->dataLayouts.back();
}

// 按字节验证单个目录分量，点查和生成索引键共用这些限制。
Result<Void> BlobDirectory::validateName(std::string_view name) {
  // Names are raw byte strings under POSIX filename rules, the same as regular 3FS
  // directories — deliberately no charset (e.g. UTF-8) requirement, so any file a normal
  // directory accepts can be copied into a blob dir unchanged. The one carve-out is the
  // ".hf3fs_" prefix, reserved for future internal objects: a reserved namespace can
  // only be claimed before any user data exists, never afterwards.
  // 零长度留作回执标志，超过一字节能表达的长度也无法编码。
  if (name.empty() || name.size() > kMaxNameLength) {
    // 在长度转换为单字节前拒绝越界输入。
    return makeError(StatusCode::kInvalidArg, fmt::format("invalid blob name length {}", name.size()));
  }
  // 显式取两个字节，使查找集合包含嵌入的空字符。
  if (name.find_first_of(std::string_view("/\0", 2)) != std::string_view::npos) {
    // 路径分隔符和字符串终止符都不能进入单个对象名。
    return makeError(StatusCode::kInvalidArg, "blob name contains '/' or NUL");
  }
  // 排除指向当前目录和父目录的两个特殊分量。
  if (name == "." || name == "..") {
    // 防止以导航分量发布用户对象。
    return makeError(StatusCode::kInvalidArg, "blob name is . or ..");
  }
  // 内部前缀下的整个名称空间都预留给系统。
  if (name.starts_with(".hf3fs_")) {
    // 即使后缀合法也拒绝占用保留名称。
    return makeError(StatusCode::kInvalidArg, "blob name uses the reserved .hf3fs_ prefix");
  }
  // All-0xff names are the one input whose incrementedAsBigEndian() range endpoint
  // carries out of the name field into the nameLen / header structure bytes. No real
  // filename looks like this — ban it so endpoint carries provably stay inside the name
  // (where the NUL prohibition already keeps them harmless, see the encoding comment).
  // 若没有任何字节能吸收进位，单键区间的上界会改写长度字段。
  if (name.find_first_not_of('\xff') == std::string_view::npos) {
    // 拒绝这种名称以保持范围端点结构稳定。
    return makeError(StatusCode::kInvalidArg, "blob name is all 0xff bytes");
  }
  // 通过校验的名称可按原始字节编码，无需规范化。
  return Void{};
}

// 按目录和名称生成稳定索引键，替换对象时仍更新同一个键。
Result<storage::ChunkId> BlobDirectory::indexChunkId(meta::InodeId dirId, std::string_view name) {
  // 先排除空名、保留名及无法安全构造端点的输入。
  RETURN_ON_ERROR(validateName(name));
  // 选择索引前缀，把同一目录的名称聚在同一区间。
  auto id = nsPrefix(kIndexChunkType, dirId);
  // 容量包括固定头、长度字节和完整名称。
  id.reserve(kIndexIdOverhead + name.size());
  // 长度先于名称写入，短名称的键不会成为较长名称键的前缀。
  id.push_back(char(name.size()));  // nameLen pins the total length — prefix freedom
  // 保留原始名称供列举时直接还原。
  id.append(name);
  // 交出完整索引键，链位置由名称散列另算。
  return storage::ChunkId(std::move(id));
}

// 按目录、写入代和零起始块号定位数据，不把修订号编码进键。
Result<storage::ChunkId> BlobDirectory::dataChunkId(meta::InodeId dirId, const Uuid &putUuid, uint32_t index) {
  // 块号必须能完整写入末尾两个字节。
  if (index >= kMaxDataChunks) {
    // 拒绝截断高位后可能与已有块冲突的编号。
    return makeError(StatusCode::kInvalidArg, fmt::format("data chunk index {} out of range", index));
  }
  // 数据使用独立前缀，使单代清理不会触及同名索引。
  auto id = nsPrefix(kDataChunkType, dirId);
  // 所有数据键固定为二十八字节。
  id.reserve(kDataIdLength);
  // 追加十六字节原始 UUID，同代所有块共享此前缀。
  id.append(putUuid.asStringView());
  // 先写高八位，使同代键按块号顺序排列。
  id.push_back(char((index >> 8) & 0xff));
  // 低八位补全块号，零号块也保留两个字节。
  id.push_back(char(index & 0xff));
  // 返回可交给逻辑数据后端的完整键。
  return storage::ChunkId(std::move(id));
}

// 根据名称选择索引链，供索引、回执和默认布局首块复用。
Result<flat::ChainRef> BlobDirectory::indexChain(const meta::Layout &layout, std::string_view name) {
  // 独立调用选链接口时也要拒绝非法名字。
  RETURN_ON_ERROR(validateName(name));
  // 相同布局和名字在不同写入代仍选中同一链。
  return chainAt(layout, hashName(name));
}

// 依据该代是否记录独立布局决定首块与后续块的放置规则。
Result<flat::ChainRef> BlobDirectory::dataChain(const meta::Layout &layout,
                                                const std::optional<meta::Layout> &dataLayout,
                                                std::string_view name,
                                                const Uuid &putUuid,
                                                uint32_t index) {
  // 选链和造键使用相同的块号上限。
  if (index >= kMaxDataChunks) {
    // 超出键空间的块不应得到看似可用的链引用。
    return makeError(StatusCode::kInvalidArg, fmt::format("data chunk index {} out of range", index));
  }
  // 只有沿用索引布局的首块按名字放置。
  if (index == 0 && !dataLayout) {
    // the index chunk's chain, so the put commit writes both in one atomic same-chain
    // batch
    // 复用索引选链规则，为同链原子提交提供条件。
    return indexChain(layout, name);
  }
  // low 64 bits of the uuid, read little-endian (matches Uuid::from(low, high))
  // 按 UUID 构造约定读取低位字，不能假设字节地址对齐。
  const auto uuidLow = folly::Endian::little(folly::loadUnaligned<uint64_t>(putUuid.data));
  // 将 UUID 低 64 位与块号相加后按槽数取模，独立布局的零号块也按此规则选链。
  return chainAt(dataLayout ? *dataLayout : layout, uuidLow + index);
}

// 目录回收使用完整索引前缀，连同遗留提交回执一起覆盖。
std::pair<storage::ChunkId, storage::ChunkId> BlobDirectory::indexRange(meta::InodeId dirId) {
  return prefixRange(nsPrefix(kIndexChunkType, dirId));
}

// 列举和判空只需要真实名称，不能把回执当作仍存在的对象。
std::pair<storage::ChunkId, storage::ChunkId> BlobDirectory::indexNameRange(meta::InodeId dirId) {
  // 从完整索引区间出发，保留原来的排他上界。
  auto range = indexRange(dirId);
  // Receipts occupy nameLen = 0; every user name has nameLen >= 1. Keep them out of
  // listing/emptiness probes in storage, without scanning/filtering historical receipts.
  // 将下界推进到长度一，排除所有长度零的回执键。
  range.first = storage::ChunkId(range.first.data() + std::string(1, '\x01'));
  // 返回可直接下推给存储的名称范围。
  return range;
}

// 数据前缀跨越目录内全部 UUID，能够扫到已无索引的残留块。
std::pair<storage::ChunkId, storage::ChunkId> BlobDirectory::dataRange(meta::InodeId dirId) {
  return prefixRange(nsPrefix(kDataChunkType, dirId));
}

// 提交回执按写入代区分，即使名称后来被替换仍可识别该次提交。
storage::ChunkId BlobDirectory::commitMarkerChunkId(meta::InodeId dirId, const Uuid &putUuid) {
  // 回执与名称共用索引命名空间，由提交方指定相同链。
  auto id = nsPrefix(kIndexChunkType, dirId);
  // 零长度标识让常规列举在存储端就能跳过回执。
  id.push_back('\0');  // reserved nameLen = 0
  // 固定长度的 UUID 使重试构造出同一个回执键。
  id.append(putUuid.asStringView());
  // 返回供条件创建和成功后清理使用的键。
  return storage::ChunkId(std::move(id));
}

// 将清理范围限制在一个 UUID 下，覆盖所有可能的块号。
std::pair<storage::ChunkId, storage::ChunkId> BlobDirectory::generationRange(meta::InodeId dirId, const Uuid &putUuid) {
  // 先选目录数据前缀，排除索引和回执。
  auto prefix = nsPrefix(kDataChunkType, dirId);
  // 追加代际标识但不追加块号，避免误删同名新代。
  prefix.append(putUuid.asStringView());
  // 对完整代际前缀求后继，不依赖逐块枚举。
  return prefixRange(std::move(prefix));
}

// 整目录清理按索引、数据的固定顺序配对链集合与轮次计数。
std::array<std::pair<storage::ChunkId, storage::ChunkId>, 2> BlobDirectory::dirRanges(meta::InodeId dirId) {
  // Under the deleted-directory GC contract, the full index range reclaims both
  // names and receipts in the same sweep.
  // 第一段包含回执，第二段包含所有代的数据。
  return {indexRange(dirId), dataRange(dirId)};
}

/* Chain resolution against the current routing info */

// 将带链表版本的逻辑引用解析为存储请求需要的物理链号。
Result<flat::ChainId> BlobDirectory::resolveChain(const flat::ChainRef &ref) const {
  // 从数据客户端关联的管理客户端取得当前路由视图。
  auto routing = storage_->getMgmtdClient().getRoutingInfo();
  // 路由外壳和底层表都存在时才能查链。
  if (!routing || !routing->raw()) {
    // 未拿到路由时报告版本不匹配，不能将其解释为对象不存在。
    return makeError(StorageClientCode::kRoutingVersionMismatch, "no routing info");
  }
  // 表号和版本均为零时直接把槽内值当作链号，否则按链表解析，版本零取该表最新版。
  auto chainId = routing->raw()->getChainId(ref);
  // 已有路由也可能无法解析该条历史引用。
  if (!chainId) {
    // 将缺失的引用随错误返回，调用者不能跳过这条链继续扫描。
    return makeError(StorageClientCode::kRoutingVersionMismatch,
                     fmt::format("chain ref {} not found in routing info", ref));
  }
  // 返回链号值，不把路由视图的生命周期传给请求。
  return *chainId;
}

// 为目录列举或清理求主布局与附加布局的物理链并集。
Result<std::vector<flat::ChainId>> BlobDirectory::allChains(const meta::Layout &layout,
                                                            std::span<const meta::Layout> more) const {
  // 先收集物理编号，跨表的相同下标未必代表相同链。
  std::vector<flat::ChainId> chainIds;
  // 每个布局都用自身链表版本解析，不能套用主布局版本。
  auto add = [&](const meta::Layout &l) -> Result<Void> {
    // 取出本布局全部条带槽位。
    auto chains = detail::layoutChains(l);
    // 布局异常使整个集合不可用，避免返回不完整的扫描范围。
    RETURN_ON_ERROR(chains);
    // 逐槽解析，即使不同槽最终落在同一条链上。
    for (auto chainIndex : *chains) {
      // 将本布局的表身份与槽内下标组合后查路由。
      auto chainId = resolveChain(flat::ChainRef(l.tableId, l.tableVersion, chainIndex));
      // 任一链无法解析都停止收集。
      RETURN_ON_ERROR(chainId);
      // 保存实际链号供所有布局合并后去重。
      chainIds.push_back(*chainId);
    }
    return Void{};
  };
  // 主布局同时覆盖索引以及未记录独立布局的数据。
  RETURN_ON_ERROR(add(layout));
  // 目录数据回收还需遍历历史上使用过的每个附加布局。
  for (const auto &l : more) {
    // 附加布局解析失败也不能将目录判为已清空。
    RETURN_ON_ERROR(add(l));
  }
  // Stripes may repeat a chain and layouts may share chains; directory-wide scans visit
  // each physical chain once. Keep the original stripe list unchanged for point addressing.
  // 按物理编号排序，让跨布局重复值相邻。
  std::sort(chainIds.begin(), chainIds.end());
  // 在扫描集合中移除重复链，原布局仍保留全部槽位。
  chainIds.erase(std::unique(chainIds.begin(), chainIds.end()), chainIds.end());
  // 每个物理链只需建立一个扫描任务。
  return chainIds;
}

// 根据对象长度上界缩小单代清理需要访问的链集合。
Result<std::vector<flat::ChainId>> BlobDirectory::generationChains(const meta::Layout &layout,
                                                                   const std::optional<meta::Layout> &dataLayout,
                                                                   std::string_view name,
                                                                   const Uuid &putUuid,
                                                                   uint64_t length) const {
  // 名称参与默认首块选链，构造清理计划前先验证。
  RETURN_ON_ERROR(validateName(name));
  // 取这一代使用的布局，不能用当前新写入布局代替。
  const auto &data = dataLayout ? *dataLayout : layout;
  // 条带宽度决定何时可以直接覆盖整个布局。
  auto stripes = detail::layoutChains(data);
  // 排除零块大小和不可用条带再做长度运算。
  RETURN_ON_ERROR(stripes);
  // 用六十四位计算块号空间所能覆盖的最大字节数。
  if (length > uint64_t(kMaxDataChunks) * data.chunkSize) {
    // 无法表达的长度不能通过截断块号来估算清理范围。
    return makeError(StatusCode::kInvalidArg, "blob generation length exceeds the chunk index limit");
  }
  // 向上取整，将不足整块的尾部也计入。
  const uint64_t numChunks = folly::divCeil(length, uint64_t(data.chunkSize));
  // 零长度对象没有需要清理的数据块。
  if (numChunks == 0) {
    // 空链集合令范围删除直接返回零。
    return std::vector<flat::ChainId>{};
  }
  // Chunks >= 1 wrap around the stripe; once they cover every slot, there is no
  // need to resolve every chunk individually. Chunk 0 has independent placement.
  // 块数恰等于条带宽度时，按名称放置的首块可能与后续块同链，仍逐块选链。
  if (numChunks > stripes->size()) {
    // 全布局路径同样会对物理链去重。
    return allChains(data);
  }
  std::vector<flat::ChainId> chains;
  // 小对象最多涉及与块数相等的链。
  chains.reserve(numChunks);
  // 从首块开始复现实际写入时每块的放置规则。
  for (uint32_t i = 0; i < numChunks; ++i) {
    // 同时传入名字和 UUID，以覆盖首块可能独立选链的情况。
    auto ref = dataChain(layout, dataLayout, name, putUuid, i);
    // 块号或布局无效时放弃本次清理计划。
    RETURN_ON_ERROR(ref);
    // 把各块的逻辑位置转换成可提交的链号。
    auto chain = resolveChain(*ref);
    // 路由不全时禁止只清理已解析的部分。
    RETURN_ON_ERROR(chain);
    // 记录本块可能所在链，稍后合并重复项。
    chains.push_back(*chain);
  }
  // Chunk 0 can overlap the UUID-routed tail; stripes may also repeat a chain.
  // 将首块与其他块可能共用的链排到一起。
  std::sort(chains.begin(), chains.end());
  // 同一物理链只加入一次清理计划，范围内有剩余块时仍需多轮删除。
  chains.erase(std::unique(chains.begin(), chains.end()), chains.end());
  // 返回适用于此长度上界的物理链集合。
  return chains;
}

// 一次解析得到按名点读、提交和条件删除共用的链号与索引键。
Result<std::pair<flat::ChainId, storage::ChunkId>> BlobDirectory::resolveIndex(meta::InodeId dirId,
                                                                               const meta::Layout &layout,
                                                                               std::string_view name) const {
  // 目录号进入键，确保不同目录的同名对象互不覆盖。
  auto indexId = indexChunkId(dirId, name);
  // 键无效时无需继续查路由。
  RETURN_ON_ERROR(indexId);
  // 名字在索引布局上确定逻辑槽位。
  auto chainRef = indexChain(layout, name);
  // 布局错误在发送请求前返回。
  RETURN_ON_ERROR(chainRef);
  // 查出本次操作应使用的物理链。
  auto chainId = resolveChain(*chainRef);
  // 找不到链时不能将该名字视为未创建。
  RETURN_ON_ERROR(chainId);
  // 返回拥有键字节的地址对，异步操作可在解析结束后继续使用。
  return std::pair<flat::ChainId, storage::ChunkId>(*chainId, std::move(*indexId));
}

// 为一次数据分片请求组合逻辑数据键和实际承载链。
Result<std::pair<flat::ChainId, storage::ChunkId>> BlobDirectory::resolveData(
    meta::InodeId dirId,
    const meta::Layout &layout,
    const std::optional<meta::Layout> &dataLayout,
    std::string_view name,
    const Uuid &putUuid,
    uint32_t index) const {
  // 数据键由目录、代和块号唯一确定，与名字的后续绑定无关。
  auto chunkId = dataChunkId(dirId, putUuid, index);
  // 块号越界时停止，防止生成截断的键。
  RETURN_ON_ERROR(chunkId);
  // 用该代布局和首块规则复原写入位置。
  auto chainRef = dataChain(layout, dataLayout, name, putUuid, index);
  // 不能选出条带槽位时不创建读写请求。
  RETURN_ON_ERROR(chainRef);
  // 经当前路由把槽位转换成存储链号。
  auto chainId = resolveChain(*chainRef);
  // 路由缺失直接上报，不能把它当成数据缺块。
  RETURN_ON_ERROR(chainId);
  // 将实际链号和逻辑数据键交给数据后端。
  return std::pair<flat::ChainId, storage::ChunkId>(*chainId, std::move(*chunkId));
}

}  // namespace hf3fs::blobdir
