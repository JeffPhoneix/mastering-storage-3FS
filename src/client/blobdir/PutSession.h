#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <variant>
#include <vector>

#include "client/blobdir/BlobDirectory.h"

namespace hf3fs::blobdir {

// Streaming put: writes may arrive at arbitrary offsets and in any order.
// Data is placed by the session's data layout (beginPut; the index layout by default).
// Chunks >= 1 are merge-written straight from the caller's registered buffer as data
// arrives (each call's chunk segments in one concurrent batch) — the session holds no
// RDMA staging. Chunk 0 never leaves write(): it coalesces in a plain-memory session
// buffer (≤ chunkSize) and is written by commit() together with the index record — in
// one atomic same-chain batch when chunk 0 shares the index chain (the index layout,
// dataChain) and the client supports it (the single-RTT put path for single-chunk blobs),
// as a separate data write before the index write otherwise. Unwritten
// holes read back as zeros (POSIX sparse semantics): the chunk 0 buffer is zero-initialized
// and commit() zero-extends every other data chunk to its exact slice length (also
// materializing hole-only chunks), so a reader can never see a chunk shorter than the
// index promises. commitWhole (a whole blob in one registered buffer) skips the session
// buffer: chunk 0 joins the index batch as a view of the caller's buffer, or, when it
// cannot, is written with the other chunks. The commit point is the
// index write, ordered after (or batched with) all data chunks.
//
// Failure rules: a definite failure (data write error, index rejected)
// cleans up this generation's data chunks; an uncertain index outcome leaves the scene
// untouched for the scrub set-diff — abort() after such a commit is a no-op. The session
// must not outlive the BlobDirectory. Sessions are opened by BlobDirectory::beginPut.
//
// Thread safety: NONE — the session keeps unguarded state, and calls (read/write,
// and especially read/write against commit/abort) must be externally serialized with
// at most one call in flight at any moment. "Writes at arbitrary offsets and in any
// order" above is about offsets, not concurrency. FUSE provides the serialization with
// its per-open mutex plus the finalizing latch (fuse BlobDir.h).
// 一次写入会话只构造一个新代，调用方须串行执行读写、提交和放弃，并让目录对象活到最后一次调用结束。
class BlobDirectory::PutSession : public folly::MoveOnly {
 public:
  // 已确认本代发布过，即便名称随后被替换，调用方仍可按成功处理。
  struct Published {
    // CAS predecessor; it may already be deleted when TagMatchOrCreate creates.
    // nullopt when the successful attempt used the pure creation arm.
    // 保存成功条件写采用的前代属性供回收使用，纯创建时为空，允许缺失时创建的前代可能早已删除。
    std::optional<BlobAttr> displaced;
  };
  // 无条件覆盖期间观察到已有代发生变化，可将本次写排在该变化之前并省去再次发布。
  struct Superseded {
    // 首次冲突确认存在的代供 FUSE 更新缓存，不能用打开时的提示替代。
    Uuid observedBefore;  // observed present during this commit, then gone
    // 后一次冲突返回的不同代只证明发生过变更，不保证返回时仍然有效。
    Uuid observedAfter;   // later existing generation, not necessarily still current
  };
  // 两种结果都算提交成功，只有 Published 允许上层按本会话属性更新名称。
  using CommitResult = std::variant<Published, Superseded>;

  // Write [offset, offset + size) of the blob; any offset, any order, rewrites of
  // not-yet-committed bytes included. Segments of one call always target distinct
  // chunks and go out as one concurrent batch. `data` must point into `buffer`'s
  // registered memory (storage client convention).
  // 从注册缓冲区中的 data 写入指定字节区间，返回成功仅代表本次分段已缓存或写完。
  CoTryTask<void> write(uint64_t offset, uint8_t *data, size_t size, storage::client::IOBuffer *buffer);

  // Read this uncommitted generation, including buffered chunk 0 and sparse holes.
  // Does not publish or seal the session. Closed sessions reject reads; after a
  // successful publication use readBlob with this session's UUID and size instead.
  // 在当前长度内把首块缓存和已写区间读到目标缓冲区，空洞补零，返回实际读取字节数。
  CoTryTask<uint64_t> read(uint64_t offset, uint8_t *data, uint64_t length, storage::client::IOBuffer *buffer);

  // Runs after the data phase completes (holes materialized, chunk 0 staged/flushed),
  // immediately before the first index write attempt. An error refuses the commit as a
  // definite pre-index failure: the index was never attempted, this generation's data is
  // cleaned up and the error surfaces to the caller (layer 1). FUSE re-verifies
  // directory liveness and the put deadline here — the data phase can stall long enough
  // (hole materialization, staging-pool wait) for a directory checked alive at commit
  // entry to be rmdir'd and GC'd meanwhile, and an index must never land in a reclaimed
  // directory's namespace.
  // 数据准备完毕后由提交协程等待此回调，拒绝时尚未发出索引写，可清理本代。
  using PreIndexCheck = std::function<CoTryTask<void>()>;

  // The commit point: at most one commit per session; not retryable through the
  // session — on error the put failed (uncertain outcomes are reported as such by their
  // status code and the scene is preserved). Published carries the physical CAS's
  // predecessor (nullopt for a pure creation attempt). kReplace may instead complete as
  // Superseded after observing an existing generation change DURING this commit:
  // our put can be ordered immediately before that concurrent replacement/deletion.
  // This seals and cleans our generation without publishing it again. Callers must
  // not publish our UUID or invent a displaced-generation tombstone in that case.
  // With markers enabled, receipt AlreadyExists also returns Published: success
  // confirms publication, not that the name still refers to this generation.
  // 提交流式写入，可选检查仅在首次尝试索引写前运行，结果不明时禁止再次提交或删除数据。
  CoTryTask<CommitResult> commit(PreIndexCheck preIndexCheck = {});

  // write(0, data, size, buffer) + commit() on a fresh session, without any copy: chunk 0
  // joins the commit straight from `buffer` instead of the session buffer and a staging
  // lease, or, when it cannot join the index batch (another chain, or the blob backend's
  // direct-EC carve-out), is written with the other chunks. The caller keeps
  // [data, data + size) valid and unchanged until this returns.
  // 新会话可直接借用注册区内的整段数据，调用方须保持内容不变直至条件写及其重试结束。
  CoTryTask<CommitResult> commitWhole(uint8_t *data,
                                      size_t size,
                                      storage::client::IOBuffer *buffer,
                                      PreIndexCheck preIndexCheck = {});

  // Abandon an uncommitted session: best-effort removal of this generation's data
  // chunks, and free the local chunk-0 buffer. Terminal sessions have already
  // freed it; data is never removed (especially after an uncertain commit).
  // 放弃仍开放的会话，已封闭时重复调用也不会触发远端删除。
  CoTryTask<void> abort();

  // Max end offset written so far == the blob length at commit.
  // 返回逻辑字节长度，跨过的空洞计入长度，覆盖较低偏移不会缩短它。
  uint64_t size() const { return length_; }
  // 供 FUSE 在发布空代后按原创建语义选择下一次写入的条件。
  PutMode mode() const { return mode_; }

  // Allocated generation identity; Superseded success need never publish this UUID.
  // 该标识从会话创建起就存在，不能据此判断索引是否发布成功。
  const Uuid &putUuid() const { return putUuid_; }

  // This generation's attributes, including the persisted mtime once published.
  // 汇总本代属性，调用方须先根据提交结果判断能否把它放入名称缓存。
  BlobAttr attr() const {
    // 普通写入的修订序号为零，只有确认发布并记录时间后才标记为已持久化。
    return BlobAttr{length_, putUuid_, publishedMtime_, dataLayout_, 0, publishedMtime_ != UtcTime{}};
  }

 private:
  // 由目录在名称、布局及写入条件通过检查后构造会话。
  friend class BlobDirectory;
  friend struct PutSessionTestAccess;

  // 固定目录、用户、名称、写入模式、前代提示和布局，后续调用不再借用原名称视图。
  PutSession(BlobDirectory &dir,
             flat::UserInfo userInfo,
             meta::InodeId dirId,
             meta::Layout layout,
             std::string name,
             PutMode mode,
             std::optional<BlobAttr> existingGeneration,
             bool enableCommitMarker,
             std::optional<meta::Layout> dataLayout);

  // Public entry points record the final Result; these helpers own the write/commit
  // control flow, including cleanup before returning an error.
  // deferChunk0 = false writes chunk 0 like any other chunk (commitWhole only).
  // 按数据块边界拆分请求，默认暂存首块，关闭延迟时首块也从注册区直接写出。
  CoTryTask<void> writeImpl(uint64_t offset,
                            uint8_t *data,
                            size_t size,
                            storage::client::IOBuffer *buffer,
                            bool deferChunk0 = true);
  // chunk0View: commitWhole's chunk 0, in the caller's registered memory.
  // 合并两种提交入口，依次准备数据、复核提交条件、发布索引并按结果选择回收对象。
  CoTryTask<CommitResult> commitImpl(PreIndexCheck preIndexCheck, std::optional<storage::client::IOBuffer> chunk0View);
  // 整块提交先决定是否保留首块视图，再将其余字节交给同一分段写路径。
  CoTryTask<CommitResult> commitWholeImpl(uint8_t *data,
                                          size_t size,
                                          storage::client::IOBuffer *buffer,
                                          PreIndexCheck preIndexCheck);
  // Records a commit or commitWhole.
  // 等待传入的提交任务结束并记录最终状态，只有实际发布才采样对象长度。
  CoTryTask<CommitResult> recordCommit(CoTryTask<CommitResult> commit);

  // 未单独记录数据布局时沿用索引布局的分块大小。
  const meta::Layout &dataLayout() const { return dataLayout_ ? *dataLayout_ : layout_; }

  // 用从零开始的块号求出本代数据所在链和块键，供写入、补洞和未提交读取共用。
  Result<std::pair<flat::ChainId, storage::ChunkId>> resolveData(uint32_t index) const {
    // 传入名称和 UUID，让目录按默认布局或独立数据布局选择对应的放置规则。
    return dir_->resolveData(dirId_, layout_, dataLayout_, name_, putUuid_, index);
  }

  // Pre-commit data phase: zero-extend every data chunk >= 1 to its exact slice length.
  // Chunk 0 is not touched — it commits with the index. Any failure here is definite —
  // cleanup is safe.
  // 对首块以外的空洞和短尾批量做只增不减的扩展，全部成功后才可发布长度。
  CoTryTask<void> completeDataChunks();

  /* commit() is split by phase; the pieces run in this order, each sealing the session
     in the right terminal state before returning an error. */

  // The data phase: complete chunks >= 1 (completeDataChunks), lease a staging buffer
  // from the pool and stage chunk 0 in it, and — when the commit cannot fuse it with the
  // index (the blob backend's direct-EC carve-out for a full chunk 0, or a non-fusable
  // client) — write it out here, exactly once: the index retry loop then never touches
  // data again, so a replace losing the CAS never re-puts chunk 0 (which on the blob
  // backend would demote the direct-EC write to a CR overwrite), and the lease is
  // already back in the pool while the loop runs. Failures are definite (the index was
  // never attempted): the session is closed and cleaned before the error returns.
  // A chunk 0 larger than one staging buffer is written here too, in buffer-sized merge
  // writes through the lease, so the pool's buffer size never bounds the chunkSize.
  // `chunk0View` replaces the staging lease (commitWhole). Returns the staged chunk only
  // when it must join the index batch; nullopt means an empty blob or a chunk 0 already
  // written (here, or by commitWhole's data batch).
  // 返回需要随索引提交的首块及其缓冲区，空对象或首块已写完时返回空值。
  CoTryTask<std::optional<Chunk0Commit>> commitDataPhase(std::optional<storage::client::IOBuffer> chunk0View);

  // The commit point: the conditional index write (fused with chunk 0 when
  // present) and its conflict handling. Success seals the session; commit() then
  // cleans the physically displaced generation or our own superseded generation.
  // On error the session is sealed in the right terminal state: definite
  // rejections are cleaned, an uncertain outcome leaves the scene untouched.
  // 统一结束索引阶段，只对仍开放且明确失败的会话执行回收。
  CoTryTask<CommitResult> commitIndex(std::optional<Chunk0Commit> &chunk0);

  // Run the index CAS loop; seal uncertain outcomes to prevent caller cleanup.
  // 借用可选首块跨多轮条件写复用，无法判定是否发布时先封闭会话以阻止误删。
  CoTryTask<CommitResult> commitIndexWithRetry(std::optional<Chunk0Commit> &chunk0);

  // Best-effort marker removal after confirmed success; failures are only logged.
  // 在索引链上尽力删除本代回执，删除失败不改变已经确认的提交结果。
  CoTask<void> cleanupCommitMarker(flat::ChainId chainId, const storage::ChunkId &markerId);

  // Terminal sessions cannot read/write the head buffer. Release its allocation
  // immediately, independently of storage cleanup or the open handle's lifetime.
  // 阻止后续读写并释放首块普通内存，远端数据是否删除由调用路径决定。
  void seal();

  // The definite-failure path: close the session and best-effort remove this
  // generation's data chunks (skipped when nothing was ever written). Only legal while
  // the index definitely did not land — never after an uncertain commit.
  // 确知索引未发布时先封闭再按本代范围尽力回收，回收错误不替换原错误。
  CoTask<void> closeAndCleanup();

  // 借用打开会话的目录对象，通过它访问路由、存储客户端和注册缓冲池。
  BlobDirectory *dir_;
  // 保存发起人的身份，使跨协程的数据写、条件写和清理沿用同一凭据。
  flat::UserInfo userInfo_;
  // 目录 inode 既参与构造块键，也作为变更前独立核对的目标。
  meta::InodeId dirId_;
  // 名称索引始终按此布局选链，替换前后的数据布局可以不同。
  meta::Layout layout_;                     // the index layout
  // 仅在数据另有布局时随索引持久化，供后续读取和代际清理定位数据。
  std::optional<meta::Layout> dataLayout_;  // recorded in the index; nullopt = layout_
  // 持有名称副本，避免异步提交或会话移动后原视图悬空。
  std::string name_;                        // owned across writes/commit/abort, including after session moves
  // 决定冲突时拒绝写入、坚持指定前代或重新读取并尝试覆盖。
  PutMode mode_;
  // 每个会话只分配一次 UUID，数据键、目标标签和可选回执在重试中共用它。
  Uuid putUuid_ = Uuid::random();
  // 确认发布前保持零值，成功后保存该次索引写采用的微秒时间。
  UtcTime publishedMtime_{};
  // The caller's kReplace hint (beginPut): the generation last observed under this name,
  // nullopt = last seen absent / unknown. Seeds only the first commit attempt's CAS arm;
  // conflicted attempts re-read the index to bind the next CAS token to its length.
  // For kReplaceIfMatchOrCreate this is required and fixed; conflicts never retry.
  // 无条件覆盖可在冲突后重新选前代，指定前代的条件覆盖则不能改换目标。
  std::optional<BlobAttr> existingGeneration_;
  // 开启后把仅可创建一次的回执加入原子批，以便丢失应答后识别已提交的请求。
  bool enableCommitMarker_;

  // closed_ covers every terminal outcome (committed, failed, aborted, uncertain
  // commit): they differ only in what already happened, never in what the session
  // still allows — nothing.
  // 所有终态共用此标志，尤其防止结果不明时由 abort 再次发起清理。
  bool closed_ = false;
  // Max end offset written so far == the blob length at commit (what size() reports).
  // 记录非空写请求的最大排他结束偏移，批量写中途失败也能据此确定回收范围。
  uint64_t length_ = 0;
  // Chunk 0 coalescing buffer, plain (unregistered) memory grown to the written extent
  // (≤ chunkSize; value-initialized growth keeps unwritten holes zero). Every write()
  // to chunk 0 lands here (commitWhole bypasses it); commit() resizes it to the final
  // slice length (zero-filling any tail hole) and writes it as one whole-chunk put
  // alongside the index.
  // 流式写首块使用普通内存合并乱序片段，提交时才借用注册缓冲区。
  std::vector<uint8_t> chunk0Buf_;
  // 按块号记录成功直写的块内排他结束偏移，读路径据此识别空洞，提交时据此判断是否补长。
  std::map<uint32_t, uint32_t> dataEnds_;  // directly written chunk index → max written end
};

}  // namespace hf3fs::blobdir
