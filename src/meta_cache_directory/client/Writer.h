#pragma once

#include <mutex>
#include <optional>
#include <vector>

#include "common/utils/ConfigBase.h"
#include "fdb/FDBTransaction.h"
#include "meta_cache_directory/client/ControlView.h"
#include "meta_cache_directory/client/Directory.h"

namespace hf3fs::meta_cache_directory {

// 复用键值引擎对已提交、无效果和结果未知的分类。
using kv::CommitOutcome;

namespace client {

// Registers each transaction before its business commit. Known outcomes send
// finish once in the foreground. Unknown outcomes and failed finishes are
// recovered by the server using the CommitFence fixed before begin.
// There is no background finish, retry queue or client-side fence recovery.
// Directory, ControlView and Config must outlive stop().
// 在业务提交前登记受影响的桶，在结果确定后通知目录结束登记。
class Writer {
 public:
  // 每次准备时读取屏障配置，已发出的登记沿用原选择。
  struct Config : ConfigBase<Config> {
    // Named after FDB MAX_WRITE_TRANSACTION_LIFE_VERSIONS: the version distance
    // from an attempt's fixed read version to its maximum possible commit
    // version, used as a Version commit fence. 0 uses a random Token fence.
    // Enable only when the deployed FDB implementation and knobs guarantee
    // this bound for every protected write; this is not a wall-clock timeout.
    // 非零值表示部署保证的最大提交版本跨度，零值改用随机令牌屏障。
    CONFIG_HOT_UPDATED_ITEM(max_write_transaction_life_versions, uint64_t{0});
    // DANGEROUS. Drops the read conflicts every write declares on the shards'
    // lifecycle fences and on the commit fence token, so BYPASS writes add
    // nothing to the business transaction. Those fences are what stop a later
    // activation from serving stale reads against unregistered writes still in
    // flight, so operators must guarantee no shard leaves BYPASS while any
    // writer may commit with this on. A write whose permit is not BYPASS is
    // fatal; holders of a ControlView should also install
    // ControlView::requireBypassWhen with this config, which catches a serving
    // shard at refresh time even when nothing writes to it.
    // 开启后省略控制键和令牌冲突，只允许所有相关分片持续旁路的部署使用。
    CONFIG_HOT_UPDATED_ITEM(unsafe_skip_bypass_write_fences, false);
    // Queue settings supported by the previous released Writer are ignored.
    // 保留旧配置名以兼容历史配置，当前完成通知不进后台队列。
    CONFIG_DEPRECATED(batch_size, interval, max_age, max_pending, stop_timeout);
  };
  // 未显式传配置的调用者使用这份长生命周期默认值。
  static const Config kDefaultConfig;

  // Owns this transaction's registrations and permits. An unfinished Attempt
  // is conservatively left to server recovery; destruction never sends RPCs.
  // 用可移动对象把写入许可、待完成登记和在途计数绑定到同一次准备。
  class Attempt {
   public:
    // 空对象尚未承担在途计数，准备受理后才绑定 Writer。
    Attempt() = default;
    // 移动构造沿用赋值操作转交唯一释放责任。
    Attempt(Attempt &&other) noexcept { *this = std::move(other); }
    // 覆盖时先释放原有计数，再接管源对象的登记与许可。
    Attempt &operator=(Attempt &&other) noexcept;
    // 析构只退回本地计数，遗漏的登记由目录恢复。
    ~Attempt();
    // 原生提交前逐一复查准备阶段取得的许可是否过期。
    bool permitsValid() const;
    // Every touched shard must register with an ACTIVE directory advertising
    // the equal-version finish rule. Legacy descriptors and BYPASS forbid direct
    // mutation-value caching even when the business commit succeeds. So does
    // WRITE_ONLY: an unregistered BYPASS writer may still commit at the version
    // of the activation that follows, the shard's floor, which validation
    // accepts. A permit that was ACTIVE at prepare puts this commit above it.
    // 按准备时的许可判断整笔写入，只要一片非 ACTIVE 或缺少同版本保护，就放弃全部提交值回填。
    bool allowsCommitValueCache() const;

   private:
    // 由发起登记的 Writer 维护计数及待通知列表。
    friend class Writer;
    // 非空表示仍占用该写入器的一份在途计数。
    Writer *writer_ = nullptr;
    // 每项保存一个可能生效的分片登记，确定提交后再补版本上界。
    std::vector<Completion> completions_;
    // 包含旁路分片的许可副本，控制视图刷新不会延长这些期限。
    std::vector<Permit> permits_;
  };

  // 借用目录、许可视图和配置，构造完成即可接受事务。
  Writer(Directory &directory, ControlView &view, const Config &config = kDefaultConfig);
  // 析构时检查是否还有引用本写入器的尝试。
  ~Writer();
  // Ready after construction. Refuses new attempts and waits for accepted
  // commits and their foreground finish before dependencies can be destroyed.
  // 关闭受理入口并等待已有尝试释放，调用方须等到返回再销毁依赖。
  CoTask<void> stop();

  // Whether prepare() currently needs the transaction's read version: only
  // while the fences are declared (see unsafe_skip_bypass_write_fences).
  // 跟踪事务借此决定首次 FDB 读取是否值得预取读版本。
  bool needsReadVersion() const { return !config_.unsafe_skip_bypass_write_fences(); }
  // 成功时交出仍占在途计数的尝试，调用方须在原生提交前复查取消和许可期限。
  CoTryTask<Attempt> prepare(kv::IReadWriteTransaction &transaction, std::span<const Dependency> dependencies);
  // Finish errors never replace the business commit's outcome.
  // 返回目录收尾使用的分类，调用方仍向业务层返回原生提交结果。
  CoTask<CommitOutcome> complete(Attempt attempt,
                                 kv::IReadWriteTransaction &transaction,
                                 const Result<Void> &committed);
  // 仅在原生提交前用空上界尝试关闭登记，是否取消底层事务由调用方决定。
  CoTask<void> abandon(Attempt attempt);

 private:
  // 将依赖转换为分片批次，逐步把回收所需的信息存进输出参数。
  CoTryTask<void> prepareImpl(kv::IReadWriteTransaction &transaction,
                              std::span<const Dependency> dependencies,
                              Attempt &attempt);
  // 仅解除本地在途占用，不在析构路径发起网络请求。
  void release(Attempt &attempt);
  // 对待完成登记执行一次前台批量通知，失败留给服务端恢复。
  CoTask<void> finish(Attempt &attempt);
  // 在不持锁挂起的轮询中等待最后一次释放。
  CoTask<void> stopImpl();

  // 承担登记和完成通知的按地址合批发送。
  Directory &directory_;
  // 为每个受影响的分片提供限时写许可。
  ControlView &view_;
  // 借用热更新配置，准备过程中固定本次使用的屏障规则。
  const Config &config_;
  // 每个写入器生成一个客户端标识，区分不同进程或实例的序列。
  const Uuid clientId_ = Uuid::random();
  // 在互斥锁内递增，零作为尚未分配序号的初始值。
  uint64_t nextAttempt_ = 0;
  // 串行化序号分配和停机受理、计数变更，不跨网络等待持有。
  std::mutex mutex_;
  // 从 prepare 受理计到 Attempt 释放，全旁路也计入，无依赖直接提交的事务不计入。
  size_t activeCommits_ = 0;
  // 停机时置假，此后 prepare 不再增加计数。
  bool accepting_ = true;
};

}  // namespace client
}  // namespace hf3fs::meta_cache_directory
