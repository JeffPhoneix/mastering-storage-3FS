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

  // 调用方先校验编号和采样时间，整批上报成功也可能包含未向目录续期的旁路分片。
  CoTryTask<void> report(std::span<const uint64_t> inodes);

  // 同时保存逐项状态与首个错误，供不同调用方决定能否使用部分答案。
  struct Answers {
    // Aligned with the queried inodes; nullopt when the owner could not answer.
    // 与输入位置一一对应，GC 只将有答复的 inode 放入本轮状态表，缺答的任务留在原队列。
    std::vector<std::optional<ReadSessionState>> states;
    // The first failure, when some inode has no answer.
    // 旧版查询无法编码未知状态，任一缺答就整批失败，供 GC 使用的 check 仅在全部缺答时返回此错误。
    std::optional<Status> firstError;
  };
  // `ttlSeconds` is the caller's TTL; replies with another TTL are rejected.
  // ReadSessionManager 将保护期向上取整到秒，目录返回的秒数必须与之相等。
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
