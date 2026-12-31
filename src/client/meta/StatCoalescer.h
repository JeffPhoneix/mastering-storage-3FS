#pragma once

#include <folly/Try.h>
#include <folly/experimental/coro/Baton.h>
#include <functional>
#include <memory>
#include <unordered_map>

#include "common/utils/Coroutine.h"
#include "common/utils/Shards.h"
#include "fbs/meta/Service.h"

namespace hf3fs::meta::client {

// Coalesce only reads whose callers arrived BEFORE the shared read starts.
// Joining an already-issued read is unsafe: another client could have completed
// a write after that read's snapshot, but before the new caller arrived.
// The owner must outlive all calls, just like MetaClient itself.
// 同键请求只能加入待执行批次，因为从前批取得快照到新请求到达之间，其他客户端可能已完成写入。
class StatCoalescer {
 public:
  // 每批只调用领读者的回调，回调可将请求移入 statUncoalesced 协程。
  using Read = std::function<CoTryTask<Inode>(StatReq &)>;
  // 每个调用者都等到所属批次完成，持有合并器的 MetaClient 必须存活到所有调用结束。
  CoTryTask<Inode> stat(StatReq request, Read read);

 private:
  // 先按原始请求分批，领读者接手后才从版本缓存选取本批要验证的副本。
  struct Key {
    // 除 uid、gid 和令牌外还逐项比较附加组，组的排列顺序不同也会分开查询。
    UserInfo user;
    // 无路径时 parent 就是目标 inode，有路径时它与路径共同指定查询位置。
    PathAt path;
    // 是否跟随末尾符号链接会改变目标，必须纳入分批条件。
    AtFlags flags;
    // 即使哈希相同，也只有用户、定位信息和查询标志全部相等才能共用队列。
    bool operator==(const Key &other) const { return user == other.user && path == other.path && flags == other.flags; }
  };
  // 分片选择与片内索引共用这套哈希，碰撞由完整键比较区分。
  struct Hash {
    // 只读取键中的固定身份字段、标志和定位信息，省去遍历附加组和令牌。
    size_t operator()(const Key &key) const;
  };
  // 一次共享读取对应一个批次，持有它的协程可在索引删除后继续取结果。
  struct Batch {
    // 本批跟随者等此信号取结果，下一批领读者只等此信号接手，两者没有先后要求。
    folly::coro::Baton done;
    // 外层 Try 保存回调异常，内层 Result 区分成功的 inode 和业务错误。
    folly::Try<Result<Inode>> result;
  };
  // 同键最多登记一个已封闭的批次和一个仍可加入的批次，均受所在分片的锁保护。
  struct State {
    // 登记为 active 即停止接收成员，有后继时即使已发出完成通知也保留到交接。
    std::shared_ptr<Batch> active;
    // 空指针表示尚无人排队，首个排队者负责等前批完成后发起新读。
    std::shared_ptr<Batch> pending;
  };
  // 索引只追踪仍有读取或交接工作的键，最后一批收尾时移除对应项。
  using Map = std::unordered_map<Key, State, Hash>;
  // 将索引分成 32 片，每片独立加锁，等待通知和执行读取均在锁外进行。
  Shards<Map, 32> shards_;

  // 在屏蔽调用者取消的范围内完成分批、读取和结果分发。
  CoTryTask<Inode> run(StatReq request, Read read);
};

}  // namespace hf3fs::meta::client
