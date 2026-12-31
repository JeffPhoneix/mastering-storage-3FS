#pragma once

#include <cstdint>
#include <optional>
#include <span>
#include <vector>

#include "meta_cache_directory/client/ControlView.h"
#include "meta_cache_directory/client/Directory.h"
#include "meta_cache_directory/common/ReadSessionLayout.h"

namespace hf3fs::meta_cache_directory::client {

// Routes read-session reports and queries to the directory instance that owns
// each inode's shard (ReadSessionLayout), as named by one control snapshot.
//
// Reports skip shards without a directory (BYPASS): nothing could answer for
// them, and queries for those shards fail anyway. Any other shard failure fails
// the report so the client can try again. Queries never guess: an inode whose
// shard is unavailable, still collecting, answered with another TTL or sent a
// malformed reply has no answer. Ids must not exceed ReadSessionLayout::kMaxId.
// 代表 Meta 按 inode 归属分发读会话，供续报和回收前检查使用。
class ReadSessionClient {
 public:
  // 借用目录发送批量请求，借用控制视图选择每个分片的实例。
  ReadSessionClient(Directory &directory, ControlView &view)
      : directory_(directory),
        view_(view) {}

  // 接收已校验的 inode 编号，旁路分片可跳过，其余失败允许发送方重报。
  CoTryTask<void> report(std::span<const uint64_t> inodes);

  // 同时保存逐项状态与首个错误，供不同调用方决定能否使用部分答案。
  struct Answers {
    // Aligned with the queried inodes; nullopt when the owner could not answer.
    // 与输入位置一一对应，空项不能作为无人持有的证据。
    std::vector<std::optional<ReadSessionState>> states;
    // The first failure, when some inode has no answer.
    // 对外查询遇错即失败，内部检查在全部无答案时才返回该错误。
    std::optional<Status> firstError;
  };
  // `ttlSeconds` is the caller's TTL; replies with another TTL are rejected.
  // 以 Meta 的整秒有效期核对目录答复，拒绝按不同过期规则得出的状态。
  CoTask<Answers> query(std::span<const uint64_t> inodes, uint32_t ttlSeconds);

 private:
  // 一个分片对应一组请求，重复 inode 也保留各自的位置。
  struct Group {
    // 复制控制快照中的目标实例和地址，供分组结束后发送。
    ShardDescriptor descriptor;
    // 按输入顺序排列此分片要上报或查询的编号。
    std::vector<uint64_t> inodes;
    // 第 i 项指向组内第 i 个编号在原始请求里的下标。
    std::vector<size_t> positions;
  };
  // Groups inodes by shard. Shards without a valid permit fail with `missing`;
  // BYPASS shards are collected in `bypassed`.
  // 返回可发送的分组，另将缺少许可和明确旁路的输入下标分别追加到两个输出数组。
  std::vector<Group> group(std::span<const uint64_t> inodes,
                           std::vector<size_t> &missing,
                           std::vector<size_t> &bypassed) const;

  // 通信对象负责把不同分片的请求再按服务端合批。
  Directory &directory_;
  // 每次分组从这里固定一代控制记录。
  ControlView &view_;
};

}  // namespace hf3fs::meta_cache_directory::client
