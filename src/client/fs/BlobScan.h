#pragma once

#include <atomic>
#include <deque>
#include <functional>
#include <memory>

#include "client/blobdir/BlobDirectory.h"

namespace hf3fs::client::fs {

// Incremental, unordered index enumeration with memory bounded by chain count
// and batch size. Stable entries are returned once; concurrent changes are not a
// snapshot. The shared storage owner stays alive for the scan. Client::scan_blobs
// also installs a directory permission/liveness check before every next(), even EOF.
// Keep the scan alive and do not move it until next() completes. Releasing the
// last runtime owner may block; do so outside client executors.
// 按物理链独立续扫目录索引，链间轮转不提供全局排序或并发修改的快照。
class BlobScan {
 public:
  // 回调在参数检查通过后、列块前执行，失败不改变任何游标。
  using Check = std::function<CoTryTask<void>()>;

  // 禁止复制同一份进度，需要独立遍历时另建扫描器。
  BlobScan(const BlobScan &) = delete;
  // 只在没有取页任务时转移游标，原对象随后拒绝取页。
  BlobScan(BlobScan &&other) noexcept;

  // Selects the raw CR index client, unwrapping a Blob backend; other backends
  // return kNotSupported. Resolves the layout's physical chains once, without IO:
  // a layout pins an immutable chain table version (or names chain ids directly),
  // so routing updates cannot remap them.
  // 用目录号限定键范围，按布局解析链并持有存储客户端，直接调用可省略鉴权回调。
  static Result<BlobScan> create(std::shared_ptr<storage::client::StorageClient> storage,
                                 flat::UserInfo user,
                                 meta::InodeId directory,
                                 const meta::Layout &layout,
                                 Check check = {});

  // Up to limit entries (internally capped at 1024); an empty batch is EOF.
  // Concurrent calls and calls on a moved-from scan fail with kInvalidArg.
  // Errors/cancellation preserve undelivered entries. Retry transient failures;
  // corrupt indexes, including missing inline data, require repair before retry.
  // Unlike BlobDirectory::listBlobs(), missing inline data fails rather than
  // logging DFATAL and skipping that entry. Replies must have strictly descending
  // chunk ids per chain; invalid order fails without advancing any cursor.
  // 各链合计最多返回 min(limit, 1024) 项，非空短页仍须继续取，成功的空页才表示结束。
  CoTryTask<std::vector<blobdir::BlobDirectory::BlobEntry>> next(size_t limit = 1024);

 private:
  friend struct BlobScanTestAccess;

  // For an already resolved layout; storage must be the raw CR index client.
  // 接收已解析的链号和原始索引客户端，构造时合并重复链。
  BlobScan(std::shared_ptr<storage::client::StorageClient> storage,
           flat::UserInfo user,
           meta::InodeId directory,
           std::vector<flat::ChainId> chains,
           Check check = {});

  // 调用方持有独占权，一次取页可跨过多轮空结果，遇到首个非空批次即返回。
  CoTryTask<std::vector<blobdir::BlobDirectory::BlobEntry>> nextImpl(size_t limit);

  // 每条尚未扫完的链只保留一个反向查询边界。
  struct Cursor {
    // 保存实际链号，具体目标由存储客户端按请求路由。
    flat::ChainId chain;
    // 排除上次已交付的最后一个块，初值为目录索引范围的右端。
    storage::ChunkId end;
  };

  // 独占范围跨越鉴权和存储等待，重叠调用直接失败。
  std::atomic_flag busy_ = ATOMIC_FLAG_INIT;
  // 持有底层索引访问入口，别名指针可同时保活外层运行环境。
  std::shared_ptr<storage::client::StorageClient> storage_;
  // 固定列块请求的身份，使后续页沿用创建时的用户。
  flat::UserInfo user_;
  // 文件系统入口在这里捕获原布局，直接构造时可为空。
  Check check_;
  // 所有链共用的包含式下界跳过名称长度为零的回执。
  storage::ChunkId begin_;
  // 队首优先分配本轮额度，未完成的链带着新上界回到队尾。
  std::deque<Cursor> pending_;
};

}  // namespace hf3fs::client::fs
