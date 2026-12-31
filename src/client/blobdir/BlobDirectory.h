#pragma once

#include <array>
#include <atomic>
#include <cstdint>
#include <folly/experimental/coro/Mutex.h>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "client/blobdir/ReadVersion.h"
#include "client/storage/StorageClient.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"
#include "fbs/core/user/User.h"
#include "fbs/meta/Schema.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client {
// 原始链复制实现提供内联索引需要的批量更新接口。
class StorageClientImpl;
namespace blob {
// 对象后端负责逻辑数据读写和删除，并提供底层链复制客户端。
class StorageClientBlobImpl;
}  // namespace blob
}  // namespace hf3fs::storage::client

namespace hf3fs::blobdir {

// Blob directory storage protocol.
//
// A blob is one inline index chunk — the commit point, addressed by (directory inode,
// name), whose whole content is a small serde BlobIndex record {blobLength} resident in
// the chunk engine's meta KV — plus N = ceil(blobLength / chunkSize) uniform data chunks
// addressed by the put generation's uuid (an empty blob is just the index). The
// index chunk's storage etag contains the raw 16 UUID bytes. From record format 2
// on it also carries an 8-byte big-endian sequence number (>= 1) identifying a revision
// of the same data UUID. Current writers publish only formats 0/1 and use the complete etag
// for conditional replacement and removal. Etag support (write desiredTag/expectedTag/
// TagMatchOrCreate, conditional remove, etag returned by read/list/query) is a hard
// capability of the backend.
// Because the index is an inline chunk, lookup/stat and directory enumeration are
// memory-level metadata operations with zero data-disk IO: point reads answer from the
// engine meta, and range lists carry the record back in ChunkMeta::inlineData.
//
// The public interface is blob/directory granular: callers address blobs by
// (dir inode id, directory layout, name) and never see chunk ids or chains — chain routing
// (name/uuid hash × routing info from the storage client's mgmtd client) happens inside.
// The directory layout is the index layout. A generation's data uses the index layout
// unless its record names its own data layout (BlobAttr::dataLayout); the
// directory's current data layout for new puts is putDataLayout(). Under the index layout,
// data chunk 0 is placed by the name hash, so it shares the index chunk's chain and a put's
// commit can write both in one atomic same-chain batch (see dataChain / the put path); data
// chunks i >= 1, and every chunk of a recorded data layout, spread over the stripe from the
// put uuid.
// Blobs are put-only: a put session assembles a whole blob (writes at arbitrary offsets
// are fine before the commit) and commits it atomically; a committed blob is never
// overwritten in place, while readBlob supports arbitrary ranges. Directory GC uses
// removeDirChunks to cover every object under an id prefix regardless of name.
//
// There is a single implementation over the abstract StorageClient; both backends are
// supported. Data chunks are DataChunk-form logical ids and go through the wired client
// as-is — under the blob backend (StorageClientBlobImpl) they get its full treatment
// (CR/EC transitions, logical deletion), which is also why they must never bypass it.
// Index chunks cannot: index writes carry UpdateFlags::InlineChunk, which the blob
// backend's public write path cannot express, and their 0x04 id prefix is outside its
// logical id space. So every index-namespace operation routes to a CR-protocol
// client — the wired client itself, or the blob backend's underlying raw CR client
// (getRawClient) when the blob backend is wired; see storageFor().
//
// Chunk id encoding (big endian; both namespaces share the isomorphic header
// [1B namespace][1B 0x01][8B dirInode]):
//   index : [0x04][0x01][8B dirInode][1B nameLen][name]      11 + nameLen, variable
//   data i: [0x00][0x01][8B dirInode][16B putUuid][2B i]     28, fixed
// Data chunk i covers blob bytes [i·chunkSize, (i+1)·chunkSize), i in [0, 65536).
// The fixed-length data ids are trivially prefix free; the nameLen byte makes the
// variable-length index namespace prefix free as well: no valid id is a prefix
// of another, and no valid id is a proper prefix or extension of an
// incrementedAsBigEndian() range endpoint either (all-0xff names are rejected, so an
// endpoint's carry stays inside the name field and never rewrites the id structure).
// This keeps range scans complete and point ranges [id, id+1) limited to the requested
// id even when the engine stores metadata keys with inverted bytes.
//
// The implementation is split by purpose: BlobDirectory.cc holds construction and the
// addressing layer (id encoding/parsing, chain routing), Read.cc the read side
// (stat/read/list), Write.cc the write side (the put path), Remove.cc the deletion side
// (removeBlob and the GC sweeps). PutSession.h declares the put session; Internal.h
// carries the internals the files share (the BlobIndex record codec, layout checks).
// 以目录号、布局和名称为入口，在客户端协调版本索引与分块数据。
class BlobDirectory {
 public:
  // 两类数据后端通过同一存储接口接收请求。
  using StorageClient = storage::client::StorageClient;

  // 名称按字节计长，索引键只留一个字节记录长度。
  static constexpr size_t kMaxNameLength = 255;  // POSIX NAME_MAX

  // id byte counts per the encoding above: an index id is 11 header bytes
  // ([type][ns][8B dirInode][nameLen]) plus the name; a data id is always 28.
  // 索引键的前 11 字节包含目录前缀和名称长度，名称从偏移 11 开始。
  static constexpr size_t kIndexIdOverhead = 11;
  // 数据键固定包含目录前缀、十六字节 UUID 和两字节块号。
  static constexpr size_t kDataIdLength = 28;
  // 块号从零开始，末块编号最大为六万五千五百三十五。
  static constexpr uint32_t kMaxDataChunks = 65536;  // 16-bit chunk index, 0-based
  // chunkSize of index chunk writes (an engine size-class hint only — inline chunks live
  // in the meta KV; same value StorageClientBlobImpl uses for its inline MetaChunks) and
  // the engine's inline cap: the only size bound of a serialized BlobIndex record (a few
  // bytes, plus the data layout when recorded), on both sides. Readers always read and
  // decode up to this cap and the serde table's length prefix skips unknown trailing
  // fields, so a larger record from a newer writer still reads whole and decodes on an
  // older client.
  // 内联索引读容量与写入大小提示共用此上限，独立于数据块大小。
  static constexpr uint32_t kIndexChunkSize = 4096;

  // Format versions, bumped only for incompatible changes; a client supports
  // every version up to its current one. The directory format (meta::BlobDirInfo) covers
  // addressing; the blob format (BlobIndex::formatVersion, written with every commit and
  // checked by decodeIndex) covers one generation's interpretation.
  // Ordinary puts publish format 0 or 1. Format 2 is read-only for this client. Every
  // format >= kBlobFormatVersionedETag uses the 24-byte (UUID, seq) etag.
  // 基础记录沿用目录的索引布局，仅以 UUID 标识版本。
  static constexpr uint8_t kBlobFormatBase = 0;           // data uses the index layout
  // 需要在记录里保存独立数据布局时使用格式一。
  static constexpr uint8_t kBlobFormatDataLayout = 1;     // the record carries its data layout
  // 格式二在标签中增加修订序号，本客户端允许读取但拒绝按名删除。
  static constexpr uint8_t kBlobFormatVersionedETag = 2;  // UUID + sequence, with optional data layout
  // 高于该版本的记录即使能反序列化也不能据此寻址。
  static constexpr uint8_t kMaxBlobFormatVersion = kBlobFormatVersionedETag;

  // Must pass before any operation addressing objects of `dir`: kNotSupported for a newer
  // directory format, kInvalidArg if `dir` is not a blob directory.
  // 调用方取得 inode 后先验证目录类型和寻址版本，再使用下面的布局接口。
  static Result<Void> checkDirFormat(const meta::Inode &dir);

  // The data layout new puts into `dir` pass to beginPut: the last of BlobDirInfo::dataLayouts,
  // nullopt when there is none.
  // 只为新写入选择历史列表末项，空值表示沿用目录布局。
  static std::optional<meta::Layout> putDataLayout(const meta::Directory &dir);

  // `storage` may be either backend: a CR-protocol client (StorageClientImpl) serves
  // both namespaces directly; the blob backend (StorageClientBlobImpl) serves the data
  // namespace while its raw CR client serves the index namespace (class comment). The
  // raw CR client must be a StorageClientImpl, supporting etags and batchMultiUpdate.
  // `stagingPool` funds the put path's per-commit staging lease (FUSE passes its
  // d.bufPool; tests create a small one — pool buffers work without RDMA devices). Its
  // buffer size does not bound the directory chunkSize: a chunk 0 larger than one buffer
  // is written through the lease in pieces. Reads, listing and removal never touch
  // it, so read/GC-only users (e.g. the meta GC sweep) may leave it null — beginPut then
  // fails with kInvalidArg.
  // 构造时持有数据客户端和可选暂存池，纯读或回收可省略池，两个批量参数分别限制清理和列举。
  explicit BlobDirectory(std::shared_ptr<StorageClient> storage,
                         std::shared_ptr<net::RDMABufPool> stagingPool = nullptr,
                         uint32_t removeBatchSize = kRemoveBatchSize,
                         uint32_t listBatchSize = kListBatchSize);

  // Thread-safe updates: cleanup snapshots its cap; listing reads it for each page.
  // 热更新两个上限，单代清理按次取值，列举按轮取值。
  void setBatchSizes(uint32_t removeBatchSize, uint32_t listBatchSize);

  /* Chunk id construction (pure functions; the encoding is a protocol constant).
     Blob-granular callers never need these; they exist for GC/audit tooling and tests. */

  // A valid blob name is 1..255 bytes without '/' or NUL, not "." / "..", not under the
  // ".hf3fs_" prefix (reserved for future internal objects), and not all 0xff bytes
  // (the one input whose range-endpoint carry would escape the name field).
  // 验证单个名称分量能否无歧义地编码为用户索引键。
  static Result<Void> validateName(std::string_view name);

  // 同一目录同名对象跨代共用一个索引键，非法名称返回参数错误。
  static Result<storage::ChunkId> indexChunkId(meta::InodeId dirId, std::string_view name);
  // 同一代按零起始块号生成数据键，超出十六位范围时拒绝编码。
  static Result<storage::ChunkId> dataChunkId(meta::InodeId dirId, const Uuid &putUuid, uint32_t index);

  // Chain of a chunk. `layout` is the index layout; `dataLayout` is the
  // generation's recorded data layout (BlobAttr::dataLayout, nullopt = the index layout).
  // The hashes only balance load, but they are protocol constants: readers recompute them
  // to locate chunks. Without a recorded data layout, data chunk 0 uses the name hash and
  // so shares the index chunk's chain — the same-chain prerequisite of the put commit's
  // atomic [data chunk 0, index] batch; every other data chunk i walks the data
  // stripe from the put uuid's low 64 bits + i.
  // 用原始名称字节在索引布局上选择逻辑链引用。
  static Result<flat::ChainRef> indexChain(const meta::Layout &layout, std::string_view name);
  // 按当代布局和块号选链，只有沿用目录布局的零号块按名称放置。
  static Result<flat::ChainRef> dataChain(const meta::Layout &layout,
                                          const std::optional<meta::Layout> &dataLayout,
                                          std::string_view name,
                                          const Uuid &putUuid,
                                          uint32_t index);

  // [begin, end) id ranges. indexRange covers names AND receipts for directory GC;
  // indexNameRange excludes nameLen = 0 receipts for readdir/emptiness probes.
  // generationRange covers one put generation's data chunks; dirRanges is the two
  // whole namespaces together — the GC sweep unit.
  // 整目录回收的索引范围同时包括名称和提交回执。
  static std::pair<storage::ChunkId, storage::ChunkId> indexRange(meta::InodeId dirId);
  // 名称扫描跳过长度零的回执，供列举和判空共用。
  static std::pair<storage::ChunkId, storage::ChunkId> indexNameRange(meta::InodeId dirId);
  // 数据范围跨越目录下所有写入代，包含已经失去索引的块。
  static std::pair<storage::ChunkId, storage::ChunkId> dataRange(meta::InodeId dirId);
  // Durable commit receipts: raw CR, co-located with the name's index chain. Kept
  // in the index namespace with reserved nameLen = 0, outside name/data scans.
  // 回执键由目录和写入 UUID 确定，提交方将它放到名称所在链。
  static storage::ChunkId commitMarkerChunkId(meta::InodeId dirId, const Uuid &putUuid);
  // 以 UUID 为前缀限定单代数据，独立清理不会移除提交回执。
  static std::pair<storage::ChunkId, storage::ChunkId> generationRange(meta::InodeId dirId, const Uuid &putUuid);
  // 按索引在前、数据在后的次序返回两个范围，与清理链集合逐项对应。
  static std::array<std::pair<storage::ChunkId, storage::ChunkId>, 2> dirRanges(meta::InodeId dirId);

  /* Backend status code normalization. The storage client converts server codes into
     client codes (StatusCodeConversion), but raw server codes have leaked through per-IO
     result paths before (cf. isReadNotFound in storage/blob/CRRead.cc) — accept both. */

  // 识别条件创建的冲突，提交路径还据此判断回执是否已存在。
  static bool isAlreadyExists(status_code_t code) {
    // 同时接受两种客户端对象冲突码和未转换的服务端块冲突码。
    return code == StorageClientCode::kChunkAlreadyExists || code == StorageClientCode::kBlobAlreadyExists ||
           code == StorageCode::kChunkAlreadyExists;
  }

  // 索引缺失表示名称不存在，数据缺失则需要复查索引。
  static bool isNotFound(status_code_t code) {
    // 兼容已转换的客户端缺块状态和原始元数据缺失状态。
    return code == StorageClientCode::kChunkNotFound || code == StorageCode::kChunkMetadataNotFound;
  }

  // 区分条件更新竞争与其他失败，只有前者允许按名删除重新读取。
  static bool isETagMismatch(status_code_t code) {
    // 两层返回的标签不匹配都表示预期版本未命中。
    return code == StorageClientCode::kChunkETagMismatch || code == StorageCode::kChunkETagMismatch;
  }

  /* Blob-granular operations. `layout` is the directory's immutable layout assigned at
     mkdir; `dirId` the directory inode id — both come from the directory inode. */

  // 写会话在发布索引时按此模式处理名称竞争。
  enum class PutMode : uint8_t {
    // 独占创建遇到已有名称时失败，不替换现存代。
    kFailIfExists,            // the commit fails with an isAlreadyExists() code when the name exists (O_EXCL)
    // 整体替换以观察到的标签提交，确认期间已发生并发变更时可按被覆盖收尾。
    kReplace,                 // unconditional whole-blob replacement (O_TRUNC): publish by CAS,
                              // or succeed as superseded after witnessing a concurrent mutation
                              // of an existing generation during commit
    // 只允许替换指定代或在名称缺失时创建，遇到其他代不重试。
    kReplaceIfMatchOrCreate,  // replace existingGeneration or create if absent; no conflict retry
  };

  // Snapshot of one index record. putUuid addresses its data chunks. (putUuid, seq) is
  // the complete etag identity: seq 0 is a format 0/1 UUID-only etag, seq >= 1 a
  // versioned etag (format 2+; an encoded zero is corruption). Readers pin the version,
  // length and data layout together.
  // timestamp is the content version's persisted mtime, or the index replica's
  // storage timestamp for older records (zero when unavailable).
  // A missing dataLayout selects the index layout.
  // 把一次索引观察的长度、数据位置、版本和时间一起交给读者。
  struct BlobAttr {
    // 逻辑字节数限定可读范围，零长对象仍有名称索引。
    uint64_t length{0};
    // 写入代决定数据键和条带起点，同一 UUID 可对应多个修订。
    Uuid putUuid = Uuid::zero();
    // 优先使用持久化修改时间，旧记录回退到副本时间，未知时为零。
    UtcTime timestamp{};
    // 只保存本代独立布局，空值让读者使用目录索引布局。
    std::optional<meta::Layout> dataLayout;
    // 零表示旧格式标签，非零序号参与完整版本比较。
    uint64_t seq = 0;
    // 挂载端依据此标志决定同版本缓存能否沿用已有时间。
    bool hasPersistedMtime = false;

    // 组合两个身份字段，供读状态登记和异常复查比较。
    BlobVersion version() const { return {putUuid, seq}; }
    // 序号非零时普通替换和删除不能仅用 UUID 作条件。
    bool versionedETag() const { return seq != 0; }
    // 借用当前代的实际数据布局，返回引用依赖属性或传入布局存活。
    const meta::Layout &dataLayoutOr(const meta::Layout &indexLayout) const {
      // 记录自带布局优先，缺省时按目录布局解释块大小与条带。
      return dataLayout ? *dataLayout : indexLayout;
    }
  };

  // 列举条目独立保存名称及整套属性，扫描页释放后仍能绑定到挂载端。
  struct BlobEntry {
    // 从索引键复制的名称，不含目录前缀和长度字节。
    std::string name;
    // 内联记录给出的对象字节数，无需另读数据求长度。
    uint64_t length{0};
    // 列举得到的数据代，与同一条目中的序号共同标识版本。
    Uuid putUuid = Uuid::zero();
    // 与点查相同的修改时间或副本回退值。
    UtcTime timestamp{};
    // 保留历史数据布局，避免列举后误用新写布局读取。
    std::optional<meta::Layout> dataLayout;
    // 即使数据代相同也要保存修订号，供后续失效检查。
    uint64_t seq = 0;
    // 将修改时间的来源带入名称缓存。
    bool hasPersistedMtime = false;

    // 将解码属性转换为目录条目，按值接收以便转移名称和布局。
    static BlobEntry fromAttr(std::string name, BlobAttr attr) {
      // 移交名称所有权，其他属性均来自同一条索引响应。
      return {std::move(name),
              attr.length,
              attr.putUuid,
              attr.timestamp,
              // 转移可选布局，避免逐项复制链列表。
              std::move(attr.dataLayout),
              attr.seq,
              attr.hasPersistedMtime};
    }
    // 挂载端绑定名称时还原完整属性，保留原条目供目录句柄继续使用。
    BlobAttr attr() const { return {length, putUuid, timestamp, dataLayout, seq, hasPersistedMtime}; }
  };

  // Returns std::nullopt when the blob does not exist. One exact-id read of the inline
  // index uses only the metadata KV, avoiding data-disk IO and range ordering constraints.
  // 点查返回当前属性，成功的空值表示没有名称，零长对象仍有属性。
  CoTryTask<std::optional<BlobAttr>> statBlob(const flat::UserInfo &userInfo,
                                              meta::InodeId dirId,
                                              const meta::Layout &layout,
                                              std::string_view name);

  // Optional first-read index query, e.g. to refresh the caller's inode attributes.
  // ReadSession awaits it under the initialization lock. Speculative reads, retries
  // and pinned reads diagnose errors with statBlob directly, without this callback.
  // Empty uses statBlob directly.
  // FUSE 回调返回本次索引查询结果，即使名称缓存因并发更新而未采纳它。
  using ReadStat = std::function<CoTryTask<std::optional<BlobAttr>>()>;

  // 本地提示把缓存值和是否必须重查的判断一起交给会话。
  struct ReadHint {
    // 空提示不能直接判定对象不存在，需向存储查询。
    std::optional<BlobAttr> attr;
    // 即使已有属性，此标志为真时也要先查索引再读数据。
    bool needsRefresh = false;
  };
  // 延迟到首次非空读才获取提示，以吸收打开后发生的缓存更新。
  using ReadHintProvider = std::function<ReadHint()>;

  // First nonempty read takes the current local hint under the initialization
  // lock. Selection is fixed before a recovery read, including failed recovery.
  // Policy is captured at open; hints and shared stale state remain live.
  // 每个只读句柄独立固定一次版本，同一名称的句柄可共享失效通知。
  class ReadSession {
   public:
    // 直接传入属性时会话独享版本表，固定的是候选提示，首读仍可改选版本。
    explicit ReadSession(BlobAttr hint, bool revalidateOnFirstRead = false)
        // 按值捕获提示，使会话不依赖构造参数的生命周期。
        : ReadSession([hint] { return ReadHint{hint}; }, std::make_shared<ReadVersions>(), revalidateOnFirstRead) {}
    // 挂载端传入实时提示提供者、名称级版本表和打开时的复查策略。
    ReadSession(ReadHintProvider hint, std::shared_ptr<ReadVersions> versions, bool revalidateOnFirstRead = false)
        // 会话持有回调，选版前失败的请求可在下次读取时重新取得提示。
        : hint_(std::move(hint)),
          // 持有共享表以接收其他句柄诊断出的失效状态。
          versions_(std::move(versions)),
          // 复查策略随句柄固定，不在后续读中重新取配置。
          revalidateOnFirstRead_(revalidateOnFirstRead) {}
    // 首次非空读可恢复到新版本，固定后按字节范围读入调用方缓冲或报告失效。
    CoTryTask<uint64_t> read(BlobDirectory &dir,
                             const flat::UserInfo &userInfo,
                             meta::InodeId dirId,
                             const meta::Layout &layout,
                             std::string_view name,
                             uint64_t offset,
                             uint8_t *data,
                             uint64_t length,
                             storage::client::IOBuffer *buffer,
                             ReadStat stat = {});

   private:
    // 只在尚未选版时调用，提供本地属性及刷新要求。
    const ReadHintProvider hint_;
    // 名称级共享状态独立于下方每个句柄自己的初始化锁。
    const std::shared_ptr<ReadVersions> versions_;
    // 为真时可用提示的试读也必须等待并行索引查询。
    const bool revalidateOnFirstRead_;
    // 保护首次选择和固定状态的读取，已有选择时复制后立即解锁。
    folly::coro::Mutex mutex_;
    // 空值表示仍可选版，恢复读开始前写入后即使恢复失败也保留。
    std::optional<std::pair<BlobAttr, std::shared_ptr<ReadVersion>>> pinned_;
  };

  // Read [offset, offset + length) of the blob into `data`, transparently crossing data
  // chunks. Returns bytes read — short only at blob end (0 when offset ≥ blob length).
  //
  // `attr` is the caller's generation pin, including its data layout; `layout` (the
  // index layout) is used only for the recheck. Successful reads access data directly.
  // Missing data or a length mismatch triggers one index recheck: a changed or deleted
  // version returns StaleVersion (ESTALE), the same version returns FoundBug (EIO).
  // Recheck errors propagate; this path never switches to another generation.
  // `data` must point into `buffer`'s registered memory (storage client convention): the
  // caller owns IO memory (FUSE leases from its own pool) and data chunks are read
  // straight into it, no internal staging or copy.
  // 按属性长度裁剪请求并读入注册缓冲，未记录独立布局时还用目录布局定位数据块。
  CoTryTask<uint64_t> readBlob(const flat::UserInfo &userInfo,
                               meta::InodeId dirId,
                               const meta::Layout &layout,
                               std::string_view name,
                               const BlobAttr &attr,
                               uint64_t offset,
                               uint8_t *data,
                               uint64_t length,
                               storage::client::IOBuffer *buffer,
                               ReadStat stat = {},
                               std::shared_ptr<ReadVersion> version = {});

  // The streaming put session — defined in client/blobdir/PutSession.h,
  // which callers of beginPut include alongside this header.
  // 流式写入会话在发布前维护私有数据视图，读写句柄可读回已写部分。
  class PutSession;

  // Open a streaming put session. Costs no IO. commit()'s one transient staging lease
  // comes from the directory's stagingPool (constructor); data reads and writes run on
  // caller-provided IOBuffers and never touch the pool. Fails with kInvalidArg when the
  // directory was constructed without a pool.
  //
  // `existingGeneration` is a kReplace hint: the generation the caller last observed
  // under this name, including its immutable length (FUSE passes the open-pinned attr),
  // nullopt when the name was last seen absent or nothing is known. A legacy hint seeds
  // the first CAS and the predecessor's cleanup bound; a format-2 hint is ignored. After a conflict,
  // read the index to obtain the next predecessor's UUID and length together.
  // A stale hint only costs extra round trips, never correctness. A hint is not
  // evidence of a concurrent change: only observations made during commit qualify.
  // For kReplaceIfMatchOrCreate, existingGeneration is required (nonzero UUID) and
  // fixed: replace that generation or create if absent; a different generation fails.
  // Replacements that encounter a format-2 generation return kNotSupported.
  // `enableCommitMarker` is snapshotted for this session (default off). It adds a
  // FailIfExists receipt to the atomic index batch, preventing a committed generation
  // from being republished after response loss and concurrent replacement/deletion.
  // The writer best-effort removes its receipt after confirmed success. Orphan
  // receipts survive generation cleanup and are reclaimed by directory GC.
  // `dataLayout` places this generation's data (putDataLayout(); nullopt or equal to
  // `layout` = the index layout). It must be listed in the directory's dataLayouts, or
  // directory GC cannot reclaim the data; any other layout is recorded in the index.
  // 校验名称、布局、替换提示和暂存池后建立写会话，回执开关和数据布局随会话固定。
  CoTryTask<PutSession> beginPut(const flat::UserInfo &userInfo,
                                 meta::InodeId dirId,
                                 const meta::Layout &layout,
                                 std::string_view name,
                                 PutMode mode,
                                 std::optional<BlobAttr> existingGeneration = std::nullopt,
                                 bool enableCommitMarker = false,
                                 std::optional<meta::Layout> dataLayout = std::nullopt);

  // Delete a blob: the guarded removal of the index chunk (conditional on the
  // read generation's etag) is the linearization point — whichever generation the remove
  // hits is exactly the one whose data chunks are then cleaned, best-effort. A format-2
  // record returns kNotSupported before removal. A concurrent
  // rebind of the name (replace or delete+create) re-runs the read → guarded-remove round
  // (kMaxCasAttempts). Returns the generation actually removed, or nullopt if no
  // index was removed. Callers updating a name cache must match this generation:
  // a newer generation may have been published while cleanup was in flight.
  // 确认删除后返回该代 UUID，FUSE 结合删除前的缓存修订号保留期间新绑定的其他版本。
  CoTryTask<std::optional<Uuid>> removeBlob(const flat::UserInfo &userInfo,
                                            meta::InodeId dirId,
                                            const meta::Layout &layout,
                                            std::string_view name);

  // Enumerate all blobs of the directory (readdir): index-namespace scans over
  // all layout chains, batched into one listChunks call per paging round so the chains
  // proceed concurrently, names from the ids, lengths from the inline records the list
  // carries and versions from the listed etags — no per-entry IO. Index
  // chunks are always engine-inline, so a listed entry without inlineData is a
  // broken invariant: it is skipped with a DFATAL, never point-read (a malformed etag
  // fails the enumeration). Complete enumeration of stable blobs,
  // no order guarantee. v1 returns the full snapshot — the caller owns pagination to the
  // kernel.
  // 扫描所有索引链并一次性交付条目，跨链没有全局顺序或原子快照保证。
  CoTryTask<std::vector<BlobEntry>> listBlobs(const flat::UserInfo &userInfo,
                                              meta::InodeId dirId,
                                              const meta::Layout &layout);

  // Whether the directory holds at least one blob — the rmdir emptiness probe:
  // one batched listChunks call carrying a limit-1 index-namespace list per chain.
  // 每链最多取一个名称，非递归删目录据此拒绝非空目录，探测不阻止并发提交。
  CoTryTask<bool> containsAnyBlob(const flat::UserInfo &userInfo, meta::InodeId dirId, const meta::Layout &layout);

  /* Prefix sweeps — every logical object under the range, regardless of name. */

  // Remove everything stored under the directory (index/data/receipts). This is the meta
  // GC tombstone sweep; a return of 0 means the directory held no logical
  // objects during this sweep. The index namespace is swept on the index layout's chains,
  // the data namespace on those plus every chain of `dataLayouts` (BlobDirInfo).
  // Runs the backend's logical deletion state machine per object — never a physical prefix
  // drop. `removeBatchSize` is the per-op removal/listing cap; GC passes its
  // remove_chunks_batch_size config.
  // 目录墓碑回收需传全历史数据布局，返回两类范围成功移除的逻辑对象总数。
  CoTryTask<uint64_t> removeDirChunks(const flat::UserInfo &userInfo,
                                      meta::InodeId dirId,
                                      const meta::Layout &layout,
                                      uint32_t removeBatchSize = kRemoveBatchSize,
                                      std::span<const meta::Layout> dataLayouts = {});

  // Remove the data of one generation of `name` under `dirId`. `layout` is the
  // index layout and `dataLayout` the generation's recorded one (BlobAttr::dataLayout).
  // The name locates chunk 0 under the index layout; length must be this UUID's exact
  // length or a safe upper bound.
  // Visit only chains that can hold those chunks. Never call while this generation's
  // index commit is still in flight. The index and commit receipts are not removed.
  // 只清已确认可回收代的数据，长度须为真实值或安全上界，否则可能漏扫承载链。
  CoTryTask<uint64_t> removeGeneration(const flat::UserInfo &userInfo,
                                       meta::InodeId dirId,
                                       const meta::Layout &layout,
                                       const std::optional<meta::Layout> &dataLayout,
                                       std::string_view name,
                                       const Uuid &putUuid,
                                       uint64_t length,
                                       uint32_t removeBatchSize = kRemoveBatchSize);

 private:
  friend struct MutationGuardTestAccess;

  // Constructor defaults; FUSE supplies configured cleanup and listing batch sizes.
  // GC sweeps take the removal batch size explicitly from their caller's config.
  // 默认每条链的范围请求传入 4，对象后端分别用它限制数据键和元数据键的列举量。
  static constexpr uint32_t kRemoveBatchSize = 4;
  // 完整列举默认每链每页最多返回一千零二十四条。
  static constexpr uint32_t kListBatchSize = 1024;
  // Bound on guarded-delete rounds and a defensive bound on commit retries.
  // Normal replace commits need at most two attempts, independent of contention.
  // 为条件删除和提交设定尝试上限，耗尽后不能绕开标签约束。
  static constexpr uint32_t kMaxCasAttempts = 8;

  // Operation bodies: public entry points record the final Result, including early
  // errors from these helpers, before sampling success-only size distributions.
  // 按固定长度裁剪并批量读取切片，缺块或长度异常才触发索引诊断。
  CoTryTask<uint64_t> readBlobImpl(const flat::UserInfo &userInfo,
                                   meta::InodeId dirId,
                                   const meta::Layout &layout,
                                   std::string_view name,
                                   const BlobAttr &attr,
                                   uint64_t offset,
                                   uint8_t *data,
                                   uint64_t length,
                                   storage::client::IOBuffer *buffer,
                                   ReadStat stat,
                                   const std::shared_ptr<ReadVersion> &version);
  // 维护每条链独立的降序游标，任一页失败都不交付部分目录。
  CoTryTask<std::vector<BlobEntry>> listBlobsImpl(const flat::UserInfo &userInfo,
                                                  meta::InodeId dirId,
                                                  const meta::Layout &layout);
  // 按名称区间探测各链，回执和孤立数据均不影响判空。
  CoTryTask<bool> containsAnyBlobImpl(const flat::UserInfo &userInfo, meta::InodeId dirId, const meta::Layout &layout);
  // 重读并条件删除同一索引，仅在确认删除后按该轮属性回收数据。
  CoTryTask<std::optional<Uuid>> removeBlobImpl(const flat::UserInfo &userInfo,
                                                meta::InodeId dirId,
                                                const meta::Layout &layout,
                                                std::string_view name);

  /* Chunk-granular primitives over the storage client (ids/ranges from the static
     helpers above). */

  // Flush data chunk 0 through the blob backend when it requires direct EC.
  // Index writes exclusively use putIndexRecord / batchMultiUpdate.
  // 首块不能与索引合并时，从调用方提供的缓冲向数据后端写入指定字节。
  CoTryTask<void> putDataChunk(const flat::UserInfo &userInfo,
                               meta::InodeId dirId,
                               flat::ChainId chainId,
                               const storage::ChunkId &id,
                               uint32_t chunkSize,
                               uint8_t *data,
                               uint32_t length,
                               storage::client::IOBuffer *buffer);

  // Zero-extend data chunks to their exact slice lengths (creating missing ones) —
  // materializes put holes. One truncateChunks call per span: the storage client batches
  // per node and runs them concurrently, so a sparse put costs batch round trips instead
  // of one per chunk. All ops must use data-namespace ids and go through storage_;
  // every op's per-op result is checked.
  // 批量补齐未写块或短尾，所有数据项成功后才可继续发布。
  CoTryTask<void> extendChunks(const flat::UserInfo &userInfo,
                               meta::InodeId dirId,
                               std::span<storage::client::TruncateChunkOp> ops);

  // One exact-id inline read of the index chunk, decoded; std::nullopt when the blob
  // does not exist.
  // 在指定链精确读取内联索引，缺失为空值，截断或非法标签返回错误。
  CoTryTask<std::optional<BlobAttr>> readIndexRecord(const flat::UserInfo &userInfo,
                                                     flat::ChainId chainId,
                                                     const storage::ChunkId &indexId);

  // 首块可参与同链提交时，跨索引重试保存其键、几何信息和数据来源。
  struct Chunk0Commit {
    // 本次写入代的零号数据键，不能用名称索引键替代。
    storage::ChunkId id;
    // 数据布局规定的整块容量，作为写入时的块大小参数。
    uint32_t chunkSize;
    // 实际发送的有效字节数，小对象可能不足整块。
    uint32_t length;
    // 持有暂存租约或借用整对象提交的调用方内存，重试期间负载必须有效。
    storage::client::IOBuffer buffer;  // chunk 0's payload across index retries: the staging
                                       // lease, or a view of the caller's memory (commitWhole)
  };

  // Encode and write the inline index record (makeIndex) — the caller's commit point (write
  // side of readIndexRecord), always with desiredTag = putUuid. `expectedTag` selects the
  // conditional arm: empty = FailIfExists, non-empty = CAS on that generation.
  // Both replacement modes permit creation after a concurrent delete (TagMatchOrCreate).
  // The record is op-inline. [optional receipt, optional data 0, index] commits
  // atomically. Failed conditions retain their errors; successful siblings become
  // AbortedByBatch. nullopt = committed, including receipt AlreadyExists even if
  // the index also rejected. A present ETag = pure index rejection and must be nonempty.
  // Independent errors use the outer Result and must not trigger another index attempt.
  // 原子提交可选回执、可选首块和索引，空值表示确认发布，有标签表示索引条件冲突。
  CoTryTask<std::optional<storage::ETag>> putIndexRecord(const flat::UserInfo &userInfo,
                                                         meta::InodeId dirId,
                                                         flat::ChainId chainId,
                                                         const storage::ChunkId &indexId,
                                                         const Uuid &putUuid,
                                                         uint64_t blobLength,
                                                         uint64_t mtimeUs,
                                                         const std::optional<meta::Layout> &dataLayout,
                                                         const storage::ETag &expectedTag,
                                                         Chunk0Commit *chunk0,
                                                         std::optional<storage::ChunkId> commitMarker);

  // Best-effort removal of one named generation's data chunks: failures are swallowed —
  // logged with dirId/name/putUuid, counted (blob_dir.cleanup_failed) and left to the scrub
  // set-diff. Callers own the safety rules, as with removeGeneration.
  // 等待单代清理并记录失败，不让残块改变上层已经确定的提交或删除结果。
  CoTask<void> cleanupGeneration(const flat::UserInfo &userInfo,
                                 meta::InodeId dirId,
                                 const meta::Layout &layout,
                                 const std::optional<meta::Layout> &dataLayout,
                                 std::string_view name,
                                 const Uuid &putUuid,
                                 uint64_t length);

  // Point removal of an index chunk through the raw CR update interface; the
  // required `expectedTag` makes it conditional — the
  // guarded delete of the index (fails with isETagMismatch() when the object was rebound
  // to another generation in between). Returns whether an object was removed (false =
  // it no longer existed, which remove treats as success).
  // 带预期标签点删时，索引缺失返回错误，更新成功但校验和类型为 NONE 才返回假。
  CoTryTask<bool> removeIndexRecord(const flat::UserInfo &userInfo,
                                    meta::InodeId dirId,
                                    flat::ChainId chainId,
                                    const storage::ChunkId &id,
                                    const storage::ETag &expectedTag);

  // Same id range removed on every given chain (ranges are chain independent): one
  // batched removeChunks call per round covering every chain that still reports more
  // objects, until all chains drain. With the blob backend, raw index ranges use
  // listChunks + batchMultiUpdate to share the update concurrency budget.
  // Optional counter enables whole-directory round metrics; generation cleanup omits it.
  // 按给定每链上限多轮清空范围，可选计数指针仅用于整目录统计。
  CoTryTask<uint64_t> removeRangeOnChains(const flat::UserInfo &userInfo,
                                          meta::InodeId dirId,
                                          std::vector<flat::ChainId> chains,
                                          std::pair<storage::ChunkId, storage::ChunkId> range,
                                          uint32_t batchSize,
                                          uint64_t *dirRounds = nullptr);

  // 用管理客户端当前路由解析带版本的链引用，不可解析时报告路由不匹配。
  Result<flat::ChainId> resolveChain(const flat::ChainRef &ref) const;
  // Distinct physical chains of `layout` and every layout in `more`.
  // 合并主布局与可选附加布局，只对扫描使用的物理链号去重。
  Result<std::vector<flat::ChainId>> allChains(const meta::Layout &layout,
                                               std::span<const meta::Layout> more = {}) const;
  // 按长度上界推导一代数据可能落到的链，兼顾首块按名称选链的情况。
  Result<std::vector<flat::ChainId>> generationChains(const meta::Layout &layout,
                                                      const std::optional<meta::Layout> &dataLayout,
                                                      std::string_view name,
                                                      const Uuid &putUuid,
                                                      uint64_t length) const;

  // The one entry point per namespace's addressing: chunk id + chain (indexChain /
  // dataChain), the chain ref resolved via the current routing info.
  // 将目录与名称转换为索引点操作需要的物理链号和二进制键。
  Result<std::pair<flat::ChainId, storage::ChunkId>> resolveIndex(meta::InodeId dirId,
                                                                  const meta::Layout &layout,
                                                                  std::string_view name) const;
  // 用该代 UUID、布局和块号生成数据地址，默认布局的首块还要用到名称。
  Result<std::pair<flat::ChainId, storage::ChunkId>> resolveData(meta::InodeId dirId,
                                                                 const meta::Layout &layout,
                                                                 const std::optional<meta::Layout> &dataLayout,
                                                                 std::string_view name,
                                                                 const Uuid &putUuid,
                                                                 uint32_t index) const;

  // Whether chunk 0 may join the index batch. A full chunk destined for direct EC
  // must first go through the blob backend; its index then commits alone.
  // 在已确认同链后判断首块是否需要保留对象后端的直接纠删码写入路径。
  bool combinedCommitEligible(uint32_t chunk0Length, uint32_t chunkSize) const;

  // The client serving an id or range: the index namespace (0x04 first byte) goes to
  // indexStorage_, everything else to storage_ (class comment). Reads and range
  // sweeps route through this; data writes and extensions use storage_ directly.
  // 依据键首字节选择存储接口，范围操作传入其包含式下界。
  StorageClient &storageFor(const storage::ChunkId &id) const;

  // Raw updates bypass the blob client's flag injection, including fused data writes.
  // 直接调用链复制更新时补上通常由对象后端注入的来源信息。
  storage::UpdateFlags rawUpdateFlags() const {
    // 只有实际接入对象后端时才声明请求来自对象客户端。
    return blobStorage_ ? storage::UpdateFlags::FromBlobClient : storage::UpdateFlags{};
  }

  // Default batch size for deletion, replacement and abort generation cleanup.
  // 单代清理开始时原子读取一次，后续轮次沿用该上限。
  std::atomic<uint32_t> removeBatchSize_;
  // 列举每轮重新读取，在线更新可影响尚未开始的页。
  std::atomic<uint32_t> listBatchSize_;
  // 拥有数据后端，同时保证下面借用的具体客户端指针有效。
  std::shared_ptr<StorageClient> storage_;
  // Funds the put path's per-commit staging lease (constructor comment); may be null for
  // read/GC-only users.
  // 提交时为暂存首块提供缓冲，缺失时无法创建写会话。
  std::shared_ptr<net::RDMABufPool> stagingPool_;
  // Raw CR client for index reads, atomic updates and range sweeps. Owned by storage_.
  // 借用链复制实现处理内联索引和回执，生命周期由数据后端覆盖。
  storage::client::StorageClientImpl *indexStorage_;
  // storage_ downcast to the blob backend when that is what was wired; drives the
  // index-namespace rerouting and combinedCommitEligible's direct-EC carve-out.
  // 仅接入对象后端时非空，用来选择直写策略与索引回收批量上限。
  storage::client::blob::StorageClientBlobImpl *blobStorage_{nullptr};
};

}  // namespace hf3fs::blobdir
