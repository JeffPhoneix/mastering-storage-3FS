#pragma once

#include <functional>
#include <optional>
#include <string_view>

#include "client/storage/StorageClient.h"
#include "client/storage/TargetSelection.h"
#include "common/monitor/Recorder.h"
#include "common/utils/Coroutine.h"
#include "fbs/meta/Schema.h"
#include "fbs/mgmtd/MgmtdTypes.h"

namespace hf3fs::meta {

// 把文件布局转换为存储操作，实例及借用对象都要活到协程完成。
class FileOperation {
 public:
  // 服务端和客户端可分别汇总同一套文件操作的开销。
  struct Recorder {
    // 用调用方指定的前缀区分指标来源。
    Recorder(std::string_view prefix)
        : removeChunksCount(fmt::format("{}.remove_chunks", prefix)),
          removeChunksSize(fmt::format("{}.remove_chunks_size", prefix)),
          queryChunksFailed(fmt::format("{}.query_chunks_failed", prefix)),
          removeChunksFailed(fmt::format("{}.remove_chunks_failed", prefix)),
          truncateChunkFailed(fmt::format("{}.truncate_chunk_failed", prefix)),
          queryLastChunkLatency(fmt::format("{}.query_last_chunk", prefix)),
          queryTotalChunkLatency(fmt::format("{}.query_total_chunks", prefix)),
          removeChunksLatency(fmt::format("{}.remove_chunks_latency", prefix)),
          truncateChunkLatency(fmt::format("{}.truncate_latency", prefix)) {}

    // 只累计成功范围报告的删除数，失败范围在报错前删掉的块不计入。
    monitor::CountRecorder removeChunksCount;
    // 按块容量折算删除字节数，尾块也按整块计。
    monitor::CountRecorder removeChunksSize;
    // 按错误码统计链查询失败及动态条带越界。
    monitor::CountRecorder queryChunksFailed;
    // 每批在检查到首条失败链时记一次。
    monitor::CountRecorder removeChunksFailed;
    // 单独记录尾块操作结果中的失败码。
    monitor::CountRecorder truncateChunkFailed;
    // 只取各链末块的查询耗时。
    monitor::LatencyRecorder queryLastChunkLatency;
    // 连同块数与长度总和一起查询的耗时。
    monitor::LatencyRecorder queryTotalChunkLatency;
    // 从批量删除发起前到本轮返回的耗时。
    monitor::LatencyRecorder removeChunksLatency;
    // 包含尾块路由解析与存储截断的耗时。
    monitor::LatencyRecorder truncateChunkLatency;
  };

  // 借用同一次操作的路由快照、请求身份和 inode，可省略统计器。
  FileOperation(storage::client::StorageClient &storage,
                const flat::RoutingInfo &routing,
                const flat::UserInfo &userInfo,
                const meta::Inode &inode,
                std::optional<std::reference_wrapper<Recorder>> recorder = {})
      : storage_(storage),
        routing_(routing),
        userInfo_(userInfo),
        inode_(inode),
        recorder_(recorder) {}

  // 既能表示单链观测，也能表示按最远文件位置合并后的结果。
  struct QueryResult {
    // 末块起点加块内长度所得的逻辑字节数，包含此前的空洞。
    uint64_t length = 0;
    // 从零起算的文件块号，零也可能表示命中了首块。
    uint64_t lastChunk = 0;
    // 与末块号配对的块内字节数。
    uint64_t lastChunkLen = 0;
    // 各命中块长度之和，只有全量查询才用于检查空洞。
    uint64_t totalChunkLen = 0;
    // 存储端本次统计的块数，单块模式每条链至多贡献一个。
    uint64_t totalNumChunks = 0;
  };

  // 按需统计全部块，可按动态授权宽度缩小查询范围，空结果返回全零。
  CoTryTask<QueryResult> queryChunks(bool queryTotalChunk, bool dynStripe);

  // Locate the tail from the inode length and return its observed chunkTotalLen
  // using one zero-length point read with the normal StorageClient read policy.
  // No tail (including an empty file) returns nullopt; an existing empty chunk
  // returns 0. Interpreting a missing chunk and calculating EOF belong to callers.
  // 副布局状态必须为 INVALID，返回的是块内已提交字节数，调用方再加上块起点。
  CoTryTask<std::optional<uint64_t>> queryTailChunkLength();

  // 只返回命中块的链，键为解析后的链 ID，任一不可忽略的错误终止汇总。
  CoTryTask<std::map<flat::ChainId, QueryResult>> queryChunksByChain(bool queryTotalChunk, bool dynStripe);

  // 每个选中槽位提交一次整块后缀删除，只有主布局可按 dynStripe 开关缩小范围。
  CoTryTask<std::pair<uint32_t, bool>> removeChunks(size_t targetLength,
                                                    size_t removeChunksBatchSize,
                                                    bool dynStripe,
                                                    storage::client::RetryOptions retry,
                                                    LayoutType layoutType = LayoutType::PRIMARY);

  // Remove from one layout directly; GC no longer has a filesystem inode. A zero dynStripe
  // uses every stripe in the layout.
  // 单批成功返回删除数和剩余标志，调用方据此续删同一区间，失败不会回滚已删块。
  static CoTryTask<std::pair<uint32_t, bool>> removeChunks(
      storage::client::StorageClient &storage,
      const flat::RoutingInfo &routing,
      const flat::UserInfo &userInfo,
      InodeId id,
      const Layout &layout,
      uint32_t dynStripe,
      size_t targetLength,
      size_t removeChunksBatchSize,
      storage::client::RetryOptions retry,
      std::optional<std::reference_wrapper<Recorder>> recorder = {});

  // 按目标文件字节数调整或补建尾块，截到零时只需此前的范围删除。
  CoTryTask<void> truncateChunk(size_t targetLength);

  // 逐块查询半开区间内的字节长度，缺块不入表，非空区间的排他上界也须能编码为 32 位块号。
  CoTryTask<std::map<uint32_t, uint32_t>> queryAllChunks(uint64_t begin, uint64_t end);

 private:
  // 负责选取存储目标、发起请求和回填各操作结果。
  storage::client::StorageClient &storage_;
  // 把布局中的链表引用解析为本次操作使用的链 ID。
  const flat::RoutingInfo &routing_;
  // 随读写请求传递的身份，GC 可使用元数据服务身份。
  const flat::UserInfo &userInfo_;
  // 提供文件号、主副布局、长度锚点及当前动态宽度。
  const meta::Inode &inode_;
  // 可选引用不延长统计器寿命，未提供时跳过采样。
  std::optional<std::reference_wrapper<Recorder>> recorder_;
};

}  // namespace hf3fs::meta