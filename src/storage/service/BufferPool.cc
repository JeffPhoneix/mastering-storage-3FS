#include "storage/service/BufferPool.h"

#include <cmath>
#include <folly/CancellationToken.h>
#include <folly/ScopeGuard.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/Invoke.h>
#include <folly/experimental/coro/Task.h>
#include <sys/uio.h>

#include "common/monitor/Recorder.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/MagicEnum.hpp"
#include "fbs/storage/Common.h"

namespace hf3fs::storage {

// 把字节数向上取整到 4096 字节，预估容量和推进切片起点都用这一粒度。
static inline uint32_t alignedSize(uint32_t size) { return (size + kAIOAlignSize - 1) / kAIOAlignSize * kAIOAlignSize; }

// 组件启动时先取齐底层内存，再建立供请求借用的空闲编号表。
Result<Void> BufferPool::init(CPUExecutorGroup &executor) {
  // 两组配置只贡献字节预算，后续统一按整块管理。
  auto totalBufferSize =
      config_.rdmabuf_size() * config_.rdmabuf_count() + config_.big_rdmabuf_size() * config_.big_rdmabuf_count();
  // 每个底层缓冲可整块使用，也可拆成四个等大的分片。
  constexpr auto bufferSize = 64_MB;
  // 不足一整块的预算也按一块申请，实际容量可能略高于配置总和。
  auto bufferCount = (totalBufferSize + bufferSize - 1) / bufferSize;

  // 临时底层池负责取得内存，业务运行期由 buffers_ 保留各块引用。
  auto pool = net::RDMABufPool::create(bufferSize, bufferCount);
  // 先收集带执行器的任务，随后统一启动并等待结果。
  std::vector<folly::coro::TaskWithExecutor<net::RDMABuf>> tasks;
  tasks.reserve(bufferCount);
  // 每个全局整块对应一个分配任务。
  for (auto i = 0u; i < bufferCount; ++i) {
    // 轮流选择执行器，具体由各线程池调度分配任务。
    tasks.push_back(pool->allocate().scheduleOn(&executor.pickNext()));
  }
  XLOGF(INFO, "allocate {} * {} RDMA buffers started", bufferCount, Size{bufferSize});
  // 启动线程等全部任务返回后才检查结果，避免发布尚未就绪的分区。
  auto buffers = folly::coro::blockingWait(folly::coro::collectAllRange(std::move(tasks)));
  XLOGF(INFO, "allocate {} * {} RDMA buffers finished", bufferCount, Size{bufferSize});

  // 重建数组前放下旧引用，初始化期间不能并发使用旧编号。
  buffers_.clear();
  buffers_.reserve(bufferCount);
  // 按结果顺序建立稳定的全局编号到缓冲的映射。
  for (auto &buf : buffers) {
    // 任一空缓冲都会使后面的容量表失真，因此中止初始化。
    if (UNLIKELY(!buf)) {
      auto msg = fmt::format("storage init buffer pool failed");
      XLOG(ERR, msg);
      // 将失败传回组件启动流程，已放入成员数组的引用仍由池持有。
      return makeError(StorageCode::kStorageInitFailed, std::move(msg));
    }
    // 基址未按 4096 字节对齐会触发 FATAL，无法像空缓冲那样返回初始化错误。
    XLOGF_IF(FATAL, uintptr_t(buf.ptr()) % kAIOAlignSize != 0, "rdma buffer is not aligned: {}", fmt::ptr(buf.ptr()));
    // 保留底层缓冲的共享引用，使临时任务结果销毁后内存仍可访问。
    buffers_.push_back(buf);
  }

  // 默认全部共享，单块池也不会把唯一一块划给更新。
  uint32_t updateBufferCount = 0;
  // 至少有两块且预留比例为正时才分区，默认比例为八分之一。
  if (bufferCount > 1 && config_.update_reserve_ratio() > 0) {
    // 正比例向上取整，最多预留总数减一以留下共享空间。
    updateBufferCount = std::min<uint32_t>(std::ceil(static_cast<double>(bufferCount) * config_.update_reserve_ratio()),
                                           bufferCount - 1);
  }
  // 剩余整块全部归共享区，数量同时决定全局编号分界。
  auto sharedBufferCount = static_cast<uint32_t>(bufferCount) - updateBufferCount;
  // 持锁一起重建两区账目和队列，避免调度看到部分初始化的状态。
  auto state = state_.lock();
  // 清掉共享区旧的分片位图和空闲计数。
  state->shared_ = {};
  // 记下固定容量，运行时借出整块不会改变这个边界。
  state->shared_.bufferCount_ = sharedBufferCount;
  // 预留足以容纳共享区全部空闲编号的数组空间。
  state->shared_.freeIndices64MiB_.reserve(sharedBufferCount);
  // 更新区也从没有任何已拆分片的状态开始。
  state->update_ = {};
  // 记录更新可独占的整块总数，允许为零。
  state->update_.bufferCount_ = updateBufferCount;
  // 按实际预留数准备更新区的空闲栈。
  state->update_.freeIndices64MiB_.reserve(updateBufferCount);
  // 逐个登记全局编号，初始时所有内存都按整块可用。
  for (uint32_t index = 0; index < bufferCount; ++index) {
    // 低编号分给共享区，归还时也按这一边界还原所属分区。
    auto &arena = index < sharedBufferCount ? state->shared_ : state->update_;
    // 只把编号放入所属分区，避免同一块被两区同时发放。
    arena.freeIndices64MiB_.push_back(index);
  }
  // 初始化只摘除普通队列节点而不通知，不能用来取消在途申请。
  while (!state->normalQueue_.empty()) {
    state->normalQueue_.pop_front();
  }
  // 同样清空更新队列，调用前应已没有需要唤醒的等待者。
  while (!state->updateQueue_.empty()) {
    state->updateQueue_.pop_front();
  }
  // 两队均为空后，新一轮入队顺序从零开始。
  state->nextSequence_ = 0;
  XLOGF(INFO, "RDMA buffer pool has {} shared and {} update-reserved buffers", sharedBufferCount, updateBufferCount);

  return Void{};
}

// 预演一次顺序切片，尾部放不下时按新占一个分片或整块计费。
void BufferPool::PreAllocation::add(uint32_t size) {
  // 把本次数据和对齐填充一起计入空间，确保下次起点与实际切片一致。
  size = alignedSize(size);
  // 对齐后不超过 16 MiB 的需求只推进小分片游标。
  if (size <= 16_MB) {
    // 恰好填满仍可用当前分片，超出时才放弃原尾部。
    if (offset16MiB + size > 16_MB) {
      // 首次非空需求或换片都会多借一个分片。
      ++bufCount16MiB;
      // 新分片从首字节开始装入本次数据。
      offset16MiB = 0;
    }
    // 记录下次小请求的起点，零长度不会增加需求。
    offset16MiB += size;
  } else {
    // 大请求不能跨整块拼接，当前尾部不足就另计一块。
    if (offset64MiB + size > 64_MB) {
      // 这里仅累计块数，单次超过 64 MiB 由实际切片路径拒绝。
      ++bufCount64MiB;
      // 换块后不再使用上一整块的剩余空间。
      offset64MiB = 0;
    }
    // 大规格单独累计对齐后的已用字节。
    offset64MiB += size;
  }
}

// 移交两组编号供池重新调度，子视图本身不能阻止编号复用。
void BufferPool::Allocation::reset() {
  // 空句柄和已移出归还责任的句柄不再访问池。
  if (pool_) {
    // 一次交还整批空间，让等待者能同时利用两种规格。
    pool_->deallocate(std::move(indices16MiB_), std::move(indices64MiB_));
  } else {
    // 没有归还目标却仍握有编号意味着所有权转移异常。
    XLOGF_IF(DFATAL, !indices16MiB_.empty() || !indices64MiB_.empty(), "indices is not empty!");
  }
}

// 从本批持有的空间切出原长视图，仅游标推进量包含对齐填充。
Result<net::RDMABuf> BufferPool::Allocation::allocate(uint32_t size) {
  // 空请求无需有效池指针，也不消耗任何编号。
  if (size == 0) {
    return net::RDMABuf{};
  }
  // 单次不超过分片上限时只查本批的小分片列表。
  if (size <= 16_MB) {
    // 当前分片尾部容不下连续数据时切换到下一片。
    if (offset16MiB_.second + size > 16_MB) {
      // 推进的是批内位置，全局编号可能并不连续。
      offset16MiB_.first += 1;
      // 新分片的相对起点归零，稍后再加块内基址。
      offset16MiB_.second = 0;
    }
    // 批内编号耗尽或范围越界时停止，不能借用其他批次的空间。
    if (offset16MiB_.first >= indices16MiB_.size() || size + offset16MiB_.second > 16_MB) {
      auto msg = fmt::format("cannot allocate 16MiB buffer anymore: {} >= {} || {} + {} > 16MiB",
                             offset16MiB_.first,
                             indices16MiB_.size(),
                             size,
                             offset16MiB_.second);
      XLOG(DFATAL, msg);
      // 批读和批量更新把切片错误转成 kRDMANoBuf，可靠转发补读则保留原错误码。
      return makeError(StorageCode::kBufferSizeExceeded, std::move(msg));
    }
    // 通过批内游标取出池分配的全局分片编号。
    auto index = indices16MiB_[offset16MiB_.first];
    // 商定位底层整块，余数定位四分之一块，再叠加本片已用字节。
    auto ret = pool_->buffers_[index / 4].subrange((index % 4) * 16_MB + offset16MiB_.second, size);
    // 留出对齐填充，返回的视图仍只覆盖请求长度。
    offset16MiB_.second += alignedSize(size);
    return ret;
  // 超过分片上限但不超过整块时使用独立的大规格列表。
  } else if (size <= 64_MB) {
    // 整块尾部不足时也不能将单次请求拆成两个视图。
    if (offset64MiB_.second + size > 64_MB) {
      // 切到本批分得的下一整块，跳过无法利用的尾部。
      offset64MiB_.first += 1;
      // 从新整块基址开始计算后续切片。
      offset64MiB_.second = 0;
    }
    // 在访问底层数组前确认本批仍有整块且切片落在块内。
    if (offset64MiB_.first >= indices64MiB_.size() || size + offset64MiB_.second > 64_MB) {
      auto msg = fmt::format("cannot allocate 64MiB buffer anymore: {} >= {} || {} + {} > 64MiB",
                             offset64MiB_.first,
                             indices64MiB_.size(),
                             size,
                             offset64MiB_.second);
      XLOG(DFATAL, msg);
      // 预估与实际需求不符时向调用者报告整块空间不足。
      return makeError(StorageCode::kBufferSizeExceeded, std::move(msg));
    }
    // 这里的编号已是底层数组下标，无需再解码分片位置。
    auto index = indices64MiB_[offset64MiB_.first];
    // 子视图共享原内存，切片过程无需复制数据。
    auto ret = pool_->buffers_[index].subrange(offset64MiB_.second, size);
    // 按对齐长度推进下一次大请求的起点。
    offset64MiB_.second += alignedSize(size);
    return ret;
  } else {
    // 单个视图最多覆盖一个底层整块，即使批内还有多块也不能拼接。
    auto msg = fmt::format("invalid buffer allocation size: {}", size);
    XLOG(DFATAL, msg);
    // 将不支持的单次长度按缓冲大小超限返回。
    return makeError(StorageCode::kBufferSizeExceeded, std::move(msg));
  }
}

// 停机时分散释放池持有的引用，此处不负责清退等待队列。
void BufferPool::clear(CPUExecutorGroup &executor) {
  // 释放任务只需通知完成，无需返回被释放的内存。
  std::vector<folly::coro::TaskWithExecutor<void>> tasks;
  tasks.reserve(buffers_.size());
  // 逐槽移走引用，数组本身仍保留原来的槽位。
  for (auto &buffer : buffers_) {
    // 让协程闭包持有移出的缓冲，避免任务执行时再访问原槽位。
    tasks.push_back(folly::coro::co_invoke([&, buf = std::move(buffer)]() mutable -> CoTask<void> {
                      // 在执行器线程上放下该引用，底层内存的寿命还取决于其他共享引用。
                      buf = {};
                      co_return;
                    }).scheduleOn(&executor.pickNext()));
  }
  XLOGF(INFO, "deallocate {} RDMA buffers started", buffers_.size());
  // 等待所有释放任务结束，调用方随后才可关闭相应执行器。
  folly::coro::blockingWait(folly::coro::collectAllRange(std::move(tasks)));
  XLOGF(INFO, "deallocate {} RDMA buffers finished", buffers_.size());
}

// 先区分永久超限与暂时不足，再决定立即交付还是挂起申请协程。
CoTryTask<BufferPool::Allocation> BufferPool::allocate(uint32_t bufCount16MiB,
                                                       uint32_t bufCount64MiB,
                                                       AllocationType type) {
  // 两种需求都为零时直接返回，例如批量更新的写数据已全部内联。
  if (bufCount16MiB == 0 && bufCount64MiB == 0) {
    co_return Allocation(*this, 0, 0);
  }

  // 节点随协程帧存活，成功时移出其中的分配结果。
  Waiter waiter(*this, bufCount16MiB, bufCount64MiB, type);
  do {
    // 将容量判断、排队或扣减放在同一锁内，退出此作用域后才等待。
    auto state = state_.lock();
    // 每四个分片折算一整块，先扩宽整数再向上取整。
    auto requiredBuffers = (uint64_t{bufCount16MiB} + 3) / 4 + bufCount64MiB;
    // 普通请求的上限仅含共享区，更新的上限还包含预留区。
    auto availableBuffers = type == AllocationType::Normal ? state->shared_.bufferCount_
                                                           : state->shared_.bufferCount_ + state->update_.bufferCount_;
    // 即使所有借出空间归还也装不下的批次不能入队等待。
    if (requiredBuffers > availableBuffers) {
      auto msg = fmt::format("cannot allocate {} 16MiB + {} 64MiB {} buffers",
                             bufCount16MiB,
                             bufCount64MiB,
                             magic_enum::enum_name(type));
      XLOG(DFATAL, msg);
      // 整批申请超限时批读直接上报池错误，尚未进入会改写错误码的逐项切片阶段。
      co_return makeError(StorageCode::kBufferSizeExceeded, std::move(msg));
    }

    // 任一队列非空时新请求都交给统一调度，避免绕过已有候选者。
    auto mustQueue = !state->normalQueue_.empty() || !state->updateQueue_.empty();
    // 已有人等待或当前空间不足时走排队路径。
    if (mustQueue || !state->allocatable(waiter.allocation, type)) {
      // 先给节点分配顺序号，再由调度规则比较两队请求。
      state->enqueue(waiter);
      // 立即调度让能放入预留区的更新有机会在普通队首之前获配。
      state->drain();
      // 离开持锁区后再注册取消回调，即使已收到通知也走同一等待路径。
      break;
    }

    // 无排队竞争且容量足够，直接在锁内占用所需编号。
    state->allocate(waiter.allocation, type);
    // 将归还责任交给调用方，局部等待节点不再持有池指针。
    co_return std::move(waiter.allocation);
  } while (false);

  // 协程离开等待路径时兜底摘链，避免队列保留指向已销毁帧的引用。
  auto unlinkGuard = folly::makeGuard([&] {
    // 与正常调度和取消共用状态锁，重新确认节点是否仍在队列中。
    auto state = state_.lock();
    // 已被分配或取消的节点不再重复删除。
    if (waiter.hook.is_linked()) {
      // 从所属队列移除尚未交付的申请。
      state->erase(waiter);
      // 队首离开后后继请求可能已能满足，不能只等下次归还。
      state->drain();
    }
  });
  // 取当前申请协程的取消令牌，把外层取消传到排队节点。
  const auto &token = co_await folly::coro::co_current_cancellation_token;
  // 回调借用局部节点，回调对象的析构顺序先于摘链守卫和节点。
  folly::CancellationCallback cancellationCallback(token, [&] {
    {
      // 与分配方争用同一把锁，以谁先摘链决定完成原因。
      auto state = state_.lock();
      // 调度已摘链时保留分配结果，取消方不再重复通知。
      if (!waiter.hook.is_linked()) {
        return;
      }
      // 先从队列删除，防止后续调度为已取消的申请扣减容量。
      state->erase(waiter);
      // 在发出通知前记录取消结果，供恢复后的协程辨别。
      waiter.cancelled = true;
      // 移除阻塞者后立即检查能否服务其他批次。
      state->drain();
    }
    // 取消路径解锁后再唤醒本节点，其他等待者可能已在调度中获配。
    waiter.baton.post();
  });
  // 等待所属节点的通知，入队时已经发出的通知也能被观察到。
  co_await waiter.baton;
  // 只有取消方成功摘链才按协程取消结束。
  if (waiter.cancelled) {
    // 向外层传播取消，不把未填入编号的句柄当作成功结果。
    co_yield folly::coro::co_cancelled;
  }
  // 正常唤醒时编号已由调度方填好，无需再次竞争空闲空间。
  co_return std::move(waiter.allocation);
}

// 将整块和分片归还原分区，再用合并后的空闲量推进队列。
void BufferPool::deallocate(std::vector<uint32_t> indices16MiB, std::vector<uint32_t> indices64MiB) {
  {
    // 整批归还与调度持同一把锁，其他申请看不到中间的位图状态。
    auto state = state_.lock();
    // 逐个回收无需合并的整块编号。
    for (auto index : indices64MiB) {
      // 更新可跨区取块，因此按编号归属而非请求类型归还。
      auto &arena = index < state->shared_.bufferCount_ ? state->shared_ : state->update_;
      // 整块直接放回空闲栈，下一次可整借或拆分。
      arena.freeIndices64MiB_.push_back(index);
    }
    // 分片须先还原父块，再更新对应的空闲位。
    for (auto index : indices16MiB) {
      // 用全局分片编号除以四后才能和共享区边界比较。
      auto &arena = index / 4 < state->shared_.bufferCount_ ? state->shared_ : state->update_;
      // 设置归还位，凑齐四片时恢复整块供应。
      arena.deallocate16MiB(index);
    }
    // 在解锁前用本批释放的容量尽可能唤醒等待者。
    state->drain();
  }
}

// 检查一个分区能否独立接下整批请求，不实际拆块。
bool BufferPool::State::Arena::allocatable(const Allocation &allocation) const {
  // 先确保整块足够，再把剩余整块按每块四片与现有散片相加。
  return freeIndices64MiB_.size() >= allocation.bufCount64MiB_ &&
         freeCount16MiB_ + (freeIndices64MiB_.size() - allocation.bufCount64MiB_) * 4 >= allocation.bufCount16MiB_;
}

// 根据请求可使用的分区计算当前能否一次发齐编号。
bool BufferPool::State::allocatable(const Allocation &allocation, AllocationType type) const {
  // 普通请求即使在预留区空闲时也只能使用共享区。
  if (type == AllocationType::Normal) {
    // 复用单区判断，保持与实际共享区分配次序一致。
    return shared_.allocatable(allocation);
  }
  // 更新可跨区凑齐整块，先汇总两区未拆的数量。
  auto free64MiB = shared_.freeIndices64MiB_.size() + update_.freeIndices64MiB_.size();
  // 已拆出的空闲分片另算，不能拼成任意整块。
  auto free16MiB = shared_.freeCount16MiB_ + update_.freeCount16MiB_;
  // 满足大规格后才把剩余整块折成分片，避免重复计算容量。
  return free64MiB >= allocation.bufCount64MiB_ &&
         free16MiB + (free64MiB - allocation.bufCount64MiB_) * 4 >= allocation.bufCount16MiB_;
}

// 从单区空闲栈向批次转移已确认足够的整块。
void BufferPool::State::Arena::allocate64MiB(Allocation &allocation, uint32_t count) {
  // 调度预检应保证本区能交付指定数量，下面不会等待补充。
  XLOGF_IF(DFATAL,
           freeIndices64MiB_.size() < count,
           "64MiB buffer is not enough: {} < {}",
           freeIndices64MiB_.size(),
           count);
  // 每轮转移一个编号，直到满足本区承担的份额。
  for (auto i = 0u; i < count; ++i) {
    // 先将尾部编号记入批次，供切片和最终归还使用。
    allocation.indices64MiB_.push_back(freeIndices64MiB_.back());
    // 从空闲栈删除已借出的编号，防止再次发放。
    freeIndices64MiB_.pop_back();
  }
}

// 优先复用已拆块的空闲位，只有位图为空时才消耗整块。
void BufferPool::State::Arena::allocate16MiB(Allocation &allocation, uint32_t count) {
  // 每轮必须交付一个分片，末尾再统一扣减发放数。
  for (auto i = 0u; i < count; ++i) {
    // 没有剩余散片时需要新拆一个整块。
    if (freeIndices16MiB_.empty()) {
      // 此路径依赖上层预检还留有可拆的整块。
      XLOGF_IF(DFATAL, freeIndices64MiB_.empty(), "64MiB buffer is not enough");
      // 取空闲栈尾的全局父块编号。
      auto index = freeIndices64MiB_.back();
      // 拆开后不能再把该块作为连续的整块发放。
      freeIndices64MiB_.pop_back();
      // 低四位初始为二进制 1110，第零片马上交给本批。
      freeIndices16MiB_[index] = 15 - 1;
      // 第零片的全局编号等于父块编号乘四。
      allocation.indices16MiB_.push_back(index * 4);
      // 先记入新拆出的全部四片，本轮领走的一片在循环后扣除。
      freeCount16MiB_ += 4;
    } else {
      // 选择全局编号最小且仍有空位的已拆块。
      auto it = freeIndices16MiB_.begin();
      // 父块编号用于编码本次交付的分片。
      auto index = it->first;
      // 直接引用表内位图，让下一轮能看到刚占用的位置。
      auto &flags = it->second;
      // 从低位到高位检查四个分片，找到首个空闲位就停止。
      for (auto j = 0; j < 4; ++j) {
        // 只有置位的分片还可借出。
        if (flags & (1 << j)) {
          // 将父块编号和块内位置编码成可反解的全局分片编号。
          allocation.indices16MiB_.push_back(index * 4 + j);
          // 已确认该位为一，异或后清零表示占用。
          flags ^= (1 << j);
          // 本轮只需一片，其余空位留给后续申请。
          break;
        }
      }
      // 位图归零意味着此块已没有可供选择的分片。
      if (flags == 0) {
        // 从空闲表移除此块，首次归还分片时再建表项。
        freeIndices16MiB_.erase(it);
      }
    }
  }
  // 统一扣除实际发放数，包含新拆整块时直接交出的第零片。
  freeCount16MiB_ -= count;
}

// 单区分配沿用容量预检的顺序，避免先拆掉必须整借的块。
void BufferPool::State::Arena::allocate(Allocation &allocation) {
  // 先为大请求逐个取出整块，各整块之间无需地址连续。
  allocate64MiB(allocation, allocation.bufCount64MiB_);
  // 再从散片和剩余整块中补齐小规格需求。
  allocate16MiB(allocation, allocation.bufCount16MiB_);
}

// 按全局分片编号恢复空闲位，四片归齐时将父块转回整块栈。
void BufferPool::State::Arena::deallocate16MiB(uint32_t index) {
  // 先把本次归还记入散片数，合并成功时再转出四片。
  freeCount16MiB_ += 1;
  // 父块原先全满时会新建值为零的位图。
  auto &flag = freeIndices16MiB_[index / 4];
  // 余数给出块内序号，将它转换为单个空闲位掩码。
  auto mark = (1 << (index % 4));
  // 对应位已经空闲意味着同一分片被重复归还。
  XLOGF_IF(DFATAL, flag & mark, "flag is already set: flag {}, index {}", flag, index);
  // 将本片标为空闲，同时保留其他三片的状态。
  flag |= mark;
  // 低四位全为一时才有完整的连续空间可重新整借。
  if (flag == 15) {
    // 将父块编号交还本区的整块栈。
    freeIndices64MiB_.push_back(index / 4);
    // 移除已合并的位图，防止以后从两处重复借出。
    freeIndices16MiB_.erase(index / 4);
    // 四片容量已计入整块，散片计数必须同步扣回。
    freeCount16MiB_ -= 4;
  }
}

// 普通申请固定走共享区，更新先试独占预留区再按规格跨区补足。
void BufferPool::State::allocate(Allocation &allocation, AllocationType type) {
  // 普通申请不参与后续预留区分配。
  if (type == AllocationType::Normal) {
    // 将全部需求交给已通过预检的共享区。
    shared_.allocate(allocation);
    return;
  }
  // 预留区能独自满足时不消耗共享空间。
  if (update_.allocatable(allocation)) {
    // 在更新区内先取整块再取分片，本批无需跨区。
    update_.allocate(allocation);
    return;
  }

  // 跨区时先确定预留区能承担多少整块，最多取到本批所需数量。
  auto update64MiB = std::min<uint32_t>(allocation.bufCount64MiB_, update_.freeIndices64MiB_.size());
  // 优先用预留整块满足大规格需求。
  update_.allocate64MiB(allocation, update64MiB);
  // 只向共享区索取剩余的整块差额。
  shared_.allocate64MiB(allocation, allocation.bufCount64MiB_ - update64MiB);

  // 每发出一片都重新检查两区位图，新拆出的空位可供下一轮使用。
  for (uint32_t i = 0; i < allocation.bufCount16MiB_; ++i) {
    // 已拆的更新区分片优先级最高。
    if (!update_.freeIndices16MiB_.empty()) {
      // 直接消费一个预留空位，不动共享区。
      update_.allocate16MiB(allocation, 1);
    // 共享区有散片时先用它，保留尚未拆开的更新整块。
    } else if (!shared_.freeIndices16MiB_.empty()) {
      // 借一个现成的共享分片，避免为此拆块。
      shared_.allocate16MiB(allocation, 1);
    // 两区都没有散片时优先拆更新区的整块。
    } else if (!update_.freeIndices64MiB_.empty()) {
      // 拆分后其余三片留在更新区供后续使用。
      update_.allocate16MiB(allocation, 1);
    } else {
      // 预留区也没有整块时，由预检保证共享区尚可拆块。
      shared_.allocate16MiB(allocation, 1);
    }
  }
}

// 入队时保存跨队列可比较的到达顺序。
void BufferPool::State::enqueue(Waiter &waiter) {
  // 两类申请共用计数器，便于竞争共享区时比较先后。
  waiter.sequence = nextSequence_++;
  // 节点只挂入其类型对应的队列。
  auto &queue = waiter.type == AllocationType::Normal ? normalQueue_ : updateQueue_;
  // 追加到队尾，保持同类申请的遍历顺序。
  queue.push_back(waiter);
}

// 取消或作用域退出时按节点地址摘链，无需搜索整个队列。
void BufferPool::State::erase(Waiter &waiter) {
  // 使用入队时保存的类别定位持有钩子的队列。
  auto &queue = waiter.type == AllocationType::Normal ? normalQueue_ : updateQueue_;
  // 只解除链接，节点仍在原申请协程中等待收尾。
  queue.erase(queue.iterator_to(waiter));
}

// 按预留区优先和共享区到达次序选择一个可立即交付的批次。
bool BufferPool::State::allocateNext() {
  // Updates that fit entirely in the reserved arena never wait behind shared-capacity users.
  // 从最早的更新开始查找能完全放入预留区的请求。
  for (auto it = updateQueue_.begin(); it != updateQueue_.end(); ++it) {
    // 当前更新需要共享容量时继续看后面的更新，避免闲置预留区。
    if (!update_.allocatable(it->allocation)) {
      continue;
    }
    // 先保留协程帧中节点的引用，摘链只会使队列迭代器失效。
    auto &waiter = *it;
    // 锁内摘链后取消回调不能再认领这个节点。
    updateQueue_.erase(it);
    // 仅扣减预留区容量，不影响排队的普通申请。
    update_.allocate(waiter.allocation);
    // 编号就绪后才通知申请方，此处仍持有池状态锁。
    waiter.baton.post();
    // 一次只唤醒一个获配者，下一轮重新计算可用量。
    return true;
  }

  // 用队尾哨兵表示暂时没有能跨区分配的更新。
  auto updateIt = updateQueue_.end();
  // 再按到达顺序寻找首个两区合计装得下的更新。
  for (auto it = updateQueue_.begin(); it != updateQueue_.end(); ++it) {
    // 跳过当前总空闲量仍不足的更新，允许较小的更新先行。
    if (allocatable(it->allocation, it->type)) {
      // 保存第一个合格候选，稍后与普通队首比较。
      updateIt = it;
      break;
    }
  }

  // 普通队列只检查队首，队首过大时后面的普通请求也要等。
  auto normalAllocatable =
      !normalQueue_.empty() && allocatable(normalQueue_.front().allocation, AllocationType::Normal);
  // 两类都没有可交付者时停止本轮调度，等待容量或队列变化。
  if (updateIt == updateQueue_.end() && !normalAllocatable) {
    return false;
  }

  // 被选节点的寿命由等待协程维持，摘链后仍可填入结果。
  Waiter *selected;
  // 普通队首先要能满足，并且没有更新候选或比候选更早到达。
  if (normalAllocatable && (updateIt == updateQueue_.end() || normalQueue_.front().sequence < updateIt->sequence)) {
    // 保存队首地址，供出队后统一分配。
    selected = &normalQueue_.front();
    // 普通队列仅从头部交付，维持先入先出。
    normalQueue_.pop_front();
  } else {
    // 普通队首不可用或更新更早时，选中此前找到的更新。
    selected = &*updateIt;
    // 更新候选可能位于队中，须按迭代器精确摘除。
    updateQueue_.erase(updateIt);
  }
  // 后续只通过已摘链的节点交付，不再访问队列迭代器。
  auto &waiter = *selected;
  // 按类别扣减容量并写入全部编号，避免唤醒后再抢占空间。
  allocate(waiter.allocation, waiter.type);
  // 发出成功通知后不再访问节点，等待协程可以移走结果。
  waiter.baton.post();
  // 返回本轮取得进展，让调用方继续尝试下一批。
  return true;
}

// 在调用方持有状态锁期间尽量发放当前可用容量。
void BufferPool::State::drain() {
  // 每次成功都减少一个等待节点，直到没有合格候选为止。
  while (allocateNext()) {
  }
}

}  // namespace hf3fs::storage
