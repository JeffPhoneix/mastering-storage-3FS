#include "UpdateChannelAllocator.h"

#include <folly/experimental/coro/BlockingWait.h>
#include <set>

#include "common/monitor/Recorder.h"

namespace hf3fs::storage::client {

// 按领出和归还的编号数增减占用量，换序号不改变占用量。
static monitor::CountRecorder num_update_channels_inuse{"storage_client.num_update_channels.inuse", false /*reset*/};
// 建池时累计实际可用容量，采集后保留计数。
static monitor::CountRecorder num_update_channels_total{"storage_client.num_update_channels.total", false /*reset*/};

// 将配置容量限制在非零通道号范围内，再填充空闲池。
UpdateChannelAllocator::UpdateChannelAllocator(size_t numChannels)
    : numChannels_(std::min(kMaxNumChannels, numChannels)) {
  // 初始化时持有与后续批量取还相同的池锁。
  std::scoped_lock lock(availableChannelMutex_);
  // reserve up front so the pool never reallocates: the number of ids in circulation is fixed
  // 预留全部编号的空间，正常归还时无需在锁内扩容。
  availableChannelIds_.reserve(numChannels_);
  // 倒序入池并排除零号，单个申请从尾部先拿到一。
  for (uint32_t id = numChannels_; id > 0; id--) {
    // 容量已按协议位宽截断，可以写入通道号的底层整数。
    availableChannelIds_.push_back(ChannelId{uint16_t(id)});
  }
  // 按实际入池数上报，排除配置超限部分。
  num_update_channels_total.addSample(int64_t(numChannels_));
}

// 分配器销毁前，借用它的批次和持有编号的操作应已完成归还。
UpdateChannelAllocator::~UpdateChannelAllocator() {
  // 锁住空闲列表，使去重和两项核对使用同一份内容。
  std::scoped_lock lock(availableChannelMutex_);
  // 按编号去重，防止重复项恰好抵消漏还项。
  std::set<ChannelId> uniqueIds(availableChannelIds_.begin(), availableChannelIds_.end());

  // 列表比集合长说明同一编号被放回多次。
  XLOGF_IF(DFATAL,
           uniqueIds.size() != availableChannelIds_.size(),
           "Found duplicate channel ids: #channelIds {} != #uniqueIds {}",
           availableChannelIds_.size(),
           uniqueIds.size());

  // 不同编号数应等于建池容量，否则关闭时仍有编号缺失。
  XLOGF_IF(DFATAL,
           uniqueIds.size() != numChannels_,
           "Not all channels released during shutdown: #channelIds {} != numChannels_ {}",
           uniqueIds.size(),
           numChannels_);
}

// 离开作用域时只补做归还，不向未提交的申请者写入编号。
UpdateChannelAllocator::Batch::~Batch() {
  // 新申请必须显式提交，否则调用者无法得知是否成功。
  XLOGF_IF(DFATAL,
           !stagedAllocs_.empty(),
           "Batch destroyed with {} uncommitted channel allocations",
           stagedAllocs_.size());
  // 丢弃借用的指针，避免清理阶段访问可能失效的通道。
  stagedAllocs_.clear();
  // 此时只剩归还，无需处理容量不足。
  boost::ignore_unused(commit());
}

// 按是否已占用编号，分别执行即时换序号或延迟分配。
void UpdateChannelAllocator::Batch::allocate(UpdateChannel &channel, uint32_t slots) {
  // 非零编号仍由该操作持有，不必再从池中领取。
  if (channel.id != ChannelId{0}) {
    // 旧编号立即取得新区间起点，即使同批新申请失败也不会恢复原序号。
    channel.seqnum = ChannelSeqNum{allocator_.nextSeqNum_.fetch_add(slots)};
    XLOGF(DBG7, "Reallocated a channel {}#{}", channel, slots);
    // 已就地换发序号，不计入提交时所需的新编号数。
    return;
  }

  // 保存地址以便提交成功后直接写回原操作。
  stagedAllocs_.emplace_back(&channel, slots);
}

// 从操作摘下通道，把共享池的修改推迟到批次提交。
void UpdateChannelAllocator::Batch::release(UpdateChannel &channel) {
  // 零号没有对应的池资源，重复归还会污染空闲列表。
  if (channel.id == ChannelId{0}) {
    XLOGF(DFATAL, "Failed to release a channel with invalid id: {}", channel);
    // 拒绝把无效编号加入待归还集合。
    return;
  }

  XLOGF(DBG7, "Released a channel {}", channel);
  // 先保存旧编号，清零后无法再从操作找回。
  stagedReleases_.push_back(channel.id);
  // 同时清除编号和序号，后续重试将按未分配处理。
  channel = {ChannelId{0}, ChannelSeqNum{0}};
}

// 先归还再整批领取，锁外完成序号预留和操作回填。
bool UpdateChannelAllocator::Batch::commit() {
  // 每个待回填通道只需一个编号，与所需序号数无关。
  const size_t numAllocs = stagedAllocs_.size();
  // 统计本批已经从操作摘下的编号数。
  const size_t numReleases = stagedReleases_.size();
  // 空批次和只做了换序号的批次都无需进入临界区。
  if (numAllocs == 0 && numReleases == 0) return true;

  // reserve outside the lock so the critical section does no allocation
  // 用私有容器接收摘下的编号，解锁后仍可独占这些编号。
  std::vector<ChannelId> grabbedIds;
  // 按申请数提前分配空间，缩短其他批次等待池锁的时间。
  grabbedIds.reserve(numAllocs);

  // 将锁内的容量判定带到锁外处理。
  bool allocated;
  {
    // 把归还、容量检查和摘取放在同一把锁内，避免两个批次认领同一段。
    std::scoped_lock lock(allocator_.availableChannelMutex_);
    // 只在临界区内借用共享空闲列表。
    auto &pool = allocator_.availableChannelIds_;

    // return ids before taking so this batch can reuse its own released ids
    // 先放回本批释放的编号，即使接下来的申请失败也保留归还结果。
    pool.insert(pool.end(), stagedReleases_.begin(), stagedReleases_.end());

    // 仅当池能满足全部新申请时才允许取号。
    allocated = pool.size() >= numAllocs;
    // 纯归还或容量不足时都不删除编号。
    if (allocated && numAllocs > 0) {
      // 复制尾部一段编号，供锁外按申请顺序回填。
      grabbedIds.assign(pool.end() - numAllocs, pool.end());
      // 解锁前移除这段编号，其他提交只能看到剩余部分。
      pool.erase(pool.end() - numAllocs, pool.end());
    }
  }

  // 归还独立于申请成败，在检查分配结果前记账。
  if (numReleases > 0) {
    // 每个归还的编号抵消一次占用。
    num_update_channels_inuse.addSample(-int64_t(numReleases));
    // 清空已入池记录，防止析构时重复归还。
    stagedReleases_.clear();
  }

  // 空闲数不足时没有新申请被部分满足。
  if (!allocated) {
    XLOGF(WARN, "No available channel to allocate {} ids, numChannels: {}", numAllocs, allocator_.numChannels_);
    // 失败后丢弃待回填引用，再次尝试需要重新登记。
    stagedAllocs_.clear();
    // 只报告新申请失败，仍由调用方决定何时归还已有编号。
    return false;
  }

  // 只有领到新编号才需要为整批预留序号。
  if (numAllocs > 0) {
    // 用宽整数累计各通道需要的序号数。
    uint64_t totalSlots = 0;
    // 范围删除按块数上限预留，服务端每删一块或遇到已被并发删除的块都会推进序号。
    for (const auto &[channel, slots] : stagedAllocs_) totalSlots += slots;
    // 解锁后才原子预留整段，先从池中领到编号的批次未必先取得序号。
    uint64_t seqnum = allocator_.nextSeqNum_.fetch_add(totalSlots);

    // 按登记顺序为每个通道配对编号和序号区间。
    for (size_t i = 0; i < numAllocs; i++) {
      // 取出原通道地址和本项预留长度。
      const auto &[channel, slots] = stagedAllocs_[i];
      // 同一对象登记两次时第二次会看到已回填的非零编号。
      XLOGF_IF(DFATAL, channel->id != ChannelId{0}, "Channel {} staged twice in one batch", *channel);
      // 将锁内摘下的对应编号交给操作持有。
      channel->id = grabbedIds[i];
      // 通道只携带区间起点，后续操作的起点由下方累加的预留长度决定。
      channel->seqnum = ChannelSeqNum{seqnum};
      // 跨过本项的所有序号，下一项从区间末尾之后开始。
      seqnum += slots;
      XLOGF(DBG7, "Allocated a channel {}#{}", *channel, slots);
    }

    // 按新领编号数增加占用量，多个序号仍只占一个通道。
    num_update_channels_inuse.addSample(int64_t(numAllocs));
    // 回填完成后不再持有操作地址，析构也不会再次提交申请。
    stagedAllocs_.clear();
  }

  // 返回成功表示本批登记的取还均已完成。
  return true;
}

// 单通道申请复用批量路径，同步返回分配结果。
bool UpdateChannelAllocator::allocate(UpdateChannel &channel, uint32_t slots) {
  // 创建仅服务于本次申请的暂存区。
  auto chanBatch = batch();
  // 已持有编号时直接更新序号，否则先登记地址。
  chanBatch.allocate(channel, slots);
  // 返回前完成回填或报告池容量不足。
  return chanBatch.commit();
}

// 临时批次在表达式结束时析构，将刚清空的通道号放回共享池。
void UpdateChannelAllocator::release(UpdateChannel &channel) { batch().release(channel); }

}  // namespace hf3fs::storage::client
