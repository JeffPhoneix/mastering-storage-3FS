#include "RDMABuf.h"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <folly/Likely.h>
#include <folly/experimental/coro/Mutex.h>
#include <folly/experimental/coro/Timeout.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <mutex>
#include <unistd.h>
#include <utility>
#include <vector>

#include "common/monitor/Recorder.h"
#include "common/net/ib/IBDevice.h"
#include "memory/common/GlobalMemoryAllocator.h"

namespace hf3fs::net {

namespace {
// 按自分配的字节数记账，空闲块留在池中时仍占用这部分内存。
monitor::CountRecorder rdmaBufMem("common.ib.rdma_buf_mem", {}, false);
}

/** RDMABuf */
#ifndef NDEBUG
bool RDMABuf::injectFailure = false;
#endif

// 最后一个本地视图释放时，由共享指针的删除器决定整块内存的去向。
void RDMABuf::Inner::deallocate(Inner *ptr) {
  // 只有实际的注册对象才带有可查询的归属池。
  if (ptr) {
    // 尝试取得强引用，让池在本次归还结束前保持存活。
    auto pool = ptr->pool_.lock();
    // 能取得池引用才可归还，此时只知道本地引用已释放，无法判断对端是否读完。
    if (pool) {
      // 归还整块注册区，切片的起点和长度不参与回收。
      pool->deallocate(ptr);
      // 池已接管指针，不能再从这里触发析构。
      return;
    }
  }
  // 独立块或原池已失效的块直接析构，例如存储层在 BufferPool::init 返回后仍持有的整块。
  delete ptr;
}

// 池内新块和默认权限的独立块共用这条初始化路径。
RDMABuf RDMABuf::allocate(size_t size, std::weak_ptr<RDMABufPool> pool) {
  // 先让栈对象持有池的弱引用和所需字节数，便于中途失败时清理。
  RDMABuf::Inner inner(std::move(pool), size);
  // 分配或任一设备注册失败都不能把该块交给请求。
  if (inner.init() != 0) {
    // 返回无效视图，已取得的资源由栈对象析构回收。
    return RDMABuf();
  }
  // 成功后才转移所有注册句柄，并让最后一个视图负责调用归还逻辑。
  return RDMABuf(std::shared_ptr<RDMABuf::Inner>(new RDMABuf::Inner(std::move(inner)), RDMABuf::Inner::deallocate));
}

// 按调用方指定的设备访问权限创建不回池的注册区。
RDMABuf RDMABuf::allocate(size_t size, int accessFlags) {
  // 将权限保留到逐设备注册时使用，例如目录分片只允许对端读取。
  RDMABuf::Inner inner(size, accessFlags);
  // 即使本地内存已就绪，也要等全部设备注册成功。
  if (inner.init() != 0) {
    // 用空句柄通知调用方停止发布远端地址。
    return RDMABuf();
  }
  // 移交给共享对象后，原栈对象不再拥有内存或设备句柄。
  return RDMABuf(std::shared_ptr<RDMABuf::Inner>(new RDMABuf::Inner(std::move(inner)), RDMABuf::Inner::deallocate));
}

// 在调用方提供的地址上直接注册，避免为已有数据另分配一份内存。
RDMABuf RDMABuf::createFromUserBuffer(uint8_t *buf, size_t len) {
  // 标记这段连续的 len 字节由外部持有，析构只负责注销。
  RDMABuf::Inner inner(buf, len);
  // 跳过内部内存分配，直接用原地址向各设备申请注册。
  if (inner.registerMemory() != 0) {
    // 临时对象清理已有注册，StorageClient::registerIOBuffer 将空句柄转为 kMemoryError。
    return RDMABuf();
  }
  // 共享引用只延长注册的寿命，调用方仍需维持原始内存有效。
  return RDMABuf(std::shared_ptr<RDMABuf::Inner>(new RDMABuf::Inner(std::move(inner)), RDMABuf::Inner::deallocate));
}

// 先逐设备撤销注册，再按内存归属决定是否交还分配器。
RDMABuf::Inner::~Inner() {
  XLOGF(DBG, "RDMABuf free and deregister, ptr {}", (void *)ptr_);
  // 按析构时的设备列表查槽，清理全部 MR 依赖注册时的设备仍在原编号上。
  for (auto &dev : IBDevice::all()) {
    // 设备编号越过固定槽位上限属于致命错误。
    XLOGF_IF(FATAL, UNLIKELY(dev->id() >= IBDevice::kMaxDeviceCnt), "{} > {}", dev->id(), IBDevice::kMaxDeviceCnt);
    // 部分初始化和移动后的对象都可能留下空槽。
    auto mr = mrs_.at(dev->id());
    // 只注销实际取得且尚未移走的句柄。
    if (mr) {
      // 通过原设备调用 ibv_dereg_mr，返回非零表示注销失败。
      auto ret = dev->deregMemory(mr);
      // 注销失败只报 DFATAL，不重试，若进程继续执行仍会走下方的自有内存释放路径。
      XLOGF_IF(DFATAL, UNLIKELY(ret != 0), "RDMABuf failed to dereg buffer {} ({} bytes)", (void *)ptr_, capacity_);
    }
  }
  // 排除外部内存以及尚未分配或已经移交的地址。
  if (ptr_ && !userBuffer_) {
    // 仅在真正销毁自有块时扣回整块容量。
    rdmaBufMem.addSample(-capacity_);
    // 与下方按页对齐的分配使用同一套全局分配器。
    hf3fs::memory::deallocate(ptr_);
  }
}

// 为本地工作请求提供指定设备上的内存注册句柄。
RDMABufMR RDMABuf::Inner::getMR(int dev) const {
  // 转成无符号值后，负编号也会触发越界检查。
  XLOGF_IF(FATAL, UNLIKELY((size_t)dev >= IBDevice::kMaxDeviceCnt), "{} >= {}", dev, IBDevice::kMaxDeviceCnt);
  // 有效槽位仍可能为空，IBSocket 组装散布聚集项时会检查它。
  return mrs_.at(dev);
}

// 为远端描述符复制设备键表，缺少必要的注册时报告失败。
bool RDMABuf::Inner::getRkeys(std::array<RDMARemoteBuf::Rkey, IBDevice::kMaxDeviceCnt> &rkeys) const {
  // 注册流程已完整走完时，无需再访问各设备的 MR。
  if (LIKELY(rkeysValid_)) {
    // 连同未使用槽位的结束标记一起复制给调用方。
    rkeys = cachedRkeys_;
    // 命中缓存后直接结束，避免逐次遍历设备。
    return true;
  }
  // Fallback: compute from MRs (should not happen after registerMemory succeeds).
  // 回退路径单独统计遍历数量，和设备编号分别校验。
  size_t devs = 0;
  // 逐设备重建输出数组，不在只读路径上改写共享缓存。
  for (auto &dev : IBDevice::all()) {
    // 设备编号和遍历数量都必须落在固定表的容量内。
    XLOGF_IF(FATAL,
             UNLIKELY(dev->id() >= IBDevice::kMaxDeviceCnt || (devs++) >= IBDevice::kMaxDeviceCnt),
             "{} >= {} || {} >= {}, {}",
             dev->id(),
             IBDevice::kMaxDeviceCnt,
             devs,
             IBDevice::kMaxDeviceCnt,
             IBDevice::all().size());
    // 从对应保护域的注册句柄提取远端访问键。
    auto mr = mrs_.at(dev->id());
    // 只要有一台设备缺少注册句柄，就无法生成完整的键表。
    if (!mr) {
      // 通知 toRemoteBuf 触发致命检查，避免发布残缺描述符。
      return false;
    }
    // 按设备编号填槽，让对端可以按连接协商的设备查键。
    rkeys[dev->id()] = RDMARemoteBuf::Rkey{
        // 远端工作请求需要 rkey，本地散布聚集项另用 lkey。
        .rkey = mr->rkey,
        // 将所属设备编号和键一同传递给对端。
        .devId = dev->id(),
    };
  }
  // 所有枚举到的设备都有对应项，输出数组可供构造描述符。
  return true;
}

// 为整块注册区申请页对齐的本地存储。
int RDMABuf::Inner::allocateMemory() {
  // 首次分配时读取系统页大小，后续块沿用该对齐值。
  static size_t kPageSize = sysconf(_SC_PAGESIZE);

  // 对齐约束作用于块首地址，申请大小仍取整块字节容量。
  ptr_ = (uint8_t *)hf3fs::memory::memalign(kPageSize, capacity_);
  // 没有可用地址时不能继续向设备注册。
  if (!ptr_) {
    XLOGF(CRITICAL, "RDMABuf failed to allocate memory, len {}.", capacity_);
    // 以负错误码让 init 停在本地分配阶段。
    return -ENOMEM;
  }
  // 每块内存只计一次，后续多设备注册不重复累加。
  rdmaBufMem.addSample(capacity_);

  XLOGF(DBG, "RDMABuf allocated, ptr {}, capacity {}", (void *)ptr_, capacity_);
  // 此时只完成本地分配，尚无可供传输的设备键。
  return 0;
}

// 把同一地址区间注册到各设备的保护域，并准备可随请求传输的键表。
int RDMABuf::Inner::registerMemory() {
  // 统计本轮注册涉及的设备数，独立于各设备的编号。
  size_t devs = 0;
  // 每个设备都需要自己的 MR，不能跨保护域复用另一张卡的键。
  for (auto &dev : IBDevice::all()) {
    // 写固定数组前同时约束编号和设备总数，超限会终止进程。
    XLOGF_IF(FATAL,
             UNLIKELY(dev->id() >= IBDevice::kMaxDeviceCnt || (devs++) >= IBDevice::kMaxDeviceCnt),
             "{} >= {} || {} >= {}, {}",
             dev->id(),
             IBDevice::kMaxDeviceCnt,
             devs,
             IBDevice::kMaxDeviceCnt,
             IBDevice::all().size());
    // 以整块容量和创建时选定的权限调用设备的 ibv_reg_mr 封装。
    auto mr = dev->regMemory(ptr_, capacity_, accessFlags_);
    // 当前设备注册失败时停止遍历，后面的设备不再尝试。
    if (!mr) {
      // 保留前面成功的槽位供析构逐一注销，缓存仍未标为有效。
      return -1;
    }
    // 立即保存句柄，供本地取 lkey 和最终注销共用。
    mrs_[dev->id()] = mr;
    // Eagerly cache the rkey for this device.
    // 设备按加入顺序编号，序列化会在首个未填槽处停止。
    cachedRkeys_[dev->id()] = RDMARemoteBuf::Rkey{
        // 缓存设备返回的远端键，切片仍共用这份注册。
        .rkey = mr->rkey,
        // 保留键所属的设备号供对端按连接选择。
        .devId = dev->id(),
    };
  }
  // 设备列表为空也会标记缓存就绪，此时导出的描述符没有可供 RDMAReqBatch::add 匹配的有效设备键。
  rkeysValid_ = true;

  XLOGF(DBG, "RDMABuf registered, ptr {}, capacity {}", (void *)ptr_, capacity_);
  // 向创建方报告注册流程完成，可以移交对象所有权。
  return 0;
}

// 自有块依次完成本地分配和设备注册，首个失败码直接传回。
int RDMABuf::Inner::init() {
  int ret = 0;
#ifndef NDEBUG
  if (injectFailure) return -1;
#endif
  // 没有分配到地址时直接退出，避免对空地址发起注册。
  if ((ret = allocateMemory())) return ret;
  // 注册失败由创建方的临时对象统一回收内存和已有句柄。
  if ((ret = registerMemory())) return ret;
  // 两个阶段都成功后才能构造供外部共享的视图。
  return 0;
}

/** RDMABufPool */
// 销毁池时只处理空闲块，仍被视图持有的块会在最后释放时自行销毁。
RDMABufPool::~RDMABufPool() {
  // 与借出和归还共用队列锁，整个清空过程都在锁内。
  std::lock_guard<std::mutex> lock(mutex_);
  // 逐个移除池持有的裸指针，直到不再有缓存块。
  while (!freeList_.empty()) {
    // 先保存队首指针，移除队列元素本身不会析构注册区。
    auto *buf = freeList_.front();
    // 从池中摘除该块后再释放其资源。
    freeList_.pop_front();
    // 直接触发注销和内存释放，无需再走回池删除器。
    delete buf;
  }
}

// 协程先取得一个借用名额，再复用空闲注册区或按需创建。
CoTask<RDMABuf> RDMABufPool::allocate(std::optional<folly::Duration> timeout) {
  // wait available RDMA buf
  // 立即取得令牌时跳过挂起路径，等待期间不持有队列锁。
  if (UNLIKELY(!sem_.try_wait())) {
    // 仅在名额不足且调用方给出时限时启动计时。
    if (timeout.has_value()) {
      // timeoutNoDiscard is required: plain folly::coro::timeout discards the result when the
      // timer fired, even if co_wait() was handed a token concurrently, leaking a pool slot.
      // 保留与超时同时到达的成功结果，防止已交付的令牌无人归还。
      auto result = co_await folly::coro::co_awaitTry(folly::coro::timeoutNoDiscard(sem_.co_wait(), timeout.value()));
      // 限时等待以异常结束时，本次没有进入借出记账阶段。
      if (result.hasException()) {
        // RDMAPullSender::send 将此处和新建失败返回的无效视图都转为 kRDMANoBuf。
        co_return RDMABuf();
      }
    } else {
      // 未指定时限时直接等信号量，等待异常由协程向上传递。
      co_await sem_.co_wait();
    }
  }

  {
    // 取得令牌后再锁住队列和计数，归还与缩容也会修改这些状态。
    std::lock_guard<std::mutex> lock(mutex_);
    // 新块注册期间也占用活动名额，失败时再冲销。
    activeCnt_ += 1;
    // 记录本轮回收周期内的最高需求，分配失败也不会回退峰值。
    peakActive_ = std::max(activeCnt_, peakActive_);
    // 有缓存块时无需在每张设备上重复注册。
    if (!freeList_.empty()) {
      // 优先取最近归还到队尾的整块内存。
      auto *buf = freeList_.back();
      // 在锁内摘下指针，避免其他借用者或清理线程再次取到它。
      freeList_.pop_back();
      // 重新包装为全容量视图，原内容未清零，借用方需自行限定有效数据范围。
      co_return RDMABuf(buf);
    }
    // 先计入正在创建的块，让并发缩容能看到这次预留。
    createdCnt_ += 1;
  }

  // 锁外执行分配和注册，块内只保存池的弱引用。
  auto buf = RDMABuf::allocate(bufSize(), shared_from_this());
  // 创建失败没有视图能触发归还，必须在这里补偿。
  if (UNLIKELY(!buf)) {
    // 重新加锁，与注册期间可能发生的归还和调容串行修改计数。
    std::lock_guard<std::mutex> lock(mutex_);
    // 两项预留都应存在，任一为零都不能继续做无符号减法。
    XLOGF_IF(FATAL, activeCnt_ == 0 || createdCnt_ == 0, "BUG");
    // 撤销本次未能交给调用方的活动名额。
    activeCnt_ -= 1;
    // 删除创建预留，空闲队列中没有对应块可放回。
    createdCnt_--;
    // 即使锁外注册期间发生缩容，失败路径也直接补回令牌，不走正常归还的超额判断。
    sem_.signal();
  }
  // 成功时交付新块，失败时把无效视图传给上层。
  co_return buf;
}

// 尝试立即取得借用名额，拿到名额后仍可能同步分配和注册内存。
std::optional<RDMABuf> RDMABufPool::tryAllocate() {
  // WritePayload::copy 允许等待时可改用 allocate，若设了等待人数上限还须先取得等待名额。
  if (!sem_.try_wait()) {
    // Blob KV 分轮补取时遇到空值就用本轮已取得的块执行。
    return std::nullopt;
  }

  {
    // 与协程分配共用这把锁，防止两条路径借出同一缓存块。
    std::lock_guard<std::mutex> lock(mutex_);
    // 令牌已取得，先把本次申请计入正在使用的块数。
    activeCnt_ += 1;
    // 即时申请也参与决定下一次清理应保留多少块。
    peakActive_ = std::max(activeCnt_, peakActive_);
    // 命中缓存可绕过锁外的新建流程。
    if (!freeList_.empty()) {
      // 取队尾最近归还的注册区，沿用已有设备键。
      auto *buf = freeList_.back();
      // 移除空闲记录后，该块只能由本次借用的视图归还。
      freeList_.pop_back();
      // 用新共享指针包装整块，创建总数保持不变。
      return RDMABuf(buf);
    }
    // 队列为空时预记一个新块，随后释放互斥锁。
    createdCnt_ += 1;
  }

  // 允许其他线程在设备注册期间继续借还已有块。
  auto buf = RDMABuf::allocate(bufSize(), shared_from_this());
  // 无效视图表示本地分配或设备注册未完成。
  if (UNLIKELY(!buf)) {
    // 锁住与协程路径共享的计数再撤销预留。
    std::lock_guard<std::mutex> lock(mutex_);
    // 检查回滚前两项计数均非零，避免重复冲销。
    XLOGF_IF(FATAL, activeCnt_ == 0 || createdCnt_ == 0, "BUG");
    // 失败的申请不再占用活动块。
    activeCnt_ -= 1;
    // 实际没有新增注册区，同步撤销创建计数。
    createdCnt_--;
    // 令牌可交给下一个等待者，当前调用不再重试。
    sem_.signal();
    // 将无效句柄转换为空可选值，避免上层误判为借用成功。
    return std::nullopt;
  }
  // 返回的整块与协程路径共用删除器，最后一个视图释放时才结算这次借用。
  return buf;
}

// 最后一个视图消失后，按归还时的容量决定该块能否留在池内。
void RDMABufPool::deallocate(RDMABuf::Inner *buf) {
  {
    // 将活动计数更新和去向选择放在同一临界区，避免与调容交错。
    std::lock_guard<std::mutex> lock(mutex_);
    // 归还必须对应一次已记账的借用，否则活动计数会下溢。
    XLOGF_IF(FATAL, activeCnt_ == 0, "BUG");
    // 无论复用还是销毁，该块都已退出活动集合。
    activeCnt_ -= 1;
    // 总数未超过目标时保留注册，避免下次申请重复注册。
    if (createdCnt_ <= bufCnt_) {
      // 先入队再发令牌，已取得令牌但在等锁的申请也可能先取走这块。
      freeList_.push_back(buf);
      // 释放一个借用名额，可唤醒正在等待的分配协程。
      sem_.signal();
      // 缓存已经接管该块，不能继续执行锁外删除。
      return;
    }
    // 缩容后仍超额时消去一块且不补令牌，随归还逐步收缩。
    createdCnt_--;
  }
  // 解锁后再逐设备注销，避免其他借用者等待设备调用。
  delete buf;
}

// RDMAPullReceiver 随配置增减块数，发送端只扩容，避免注销超时后对端可能仍在读取的源区。
void RDMABufPool::setBufCnt(size_t newCnt) {
  // 暂存已摘除的空闲块，留到锁外统一注销。
  std::vector<RDMABuf::Inner *> vec;
  {
    // 持锁计算容量差并同步更新空闲队列，避免归还按旧目标作决定。
    std::lock_guard<std::mutex> lock(mutex_);
    // 保存调整前的目标值，差额按目标变化计算。
    size_t oldCnt = bufCnt_;
    // 先发布新目标，之后归还的在用块会按该值判断是否超额。
    bufCnt_ = newCnt;
    // 扩容只增加可借名额，实际注册推迟到申请时。
    if (newCnt > oldCnt) {
      // 每增加一个名额就向信号量发出一次通知。
      for (size_t i = 0; i < newCnt - oldCnt; i++) {
        // 等待者取得令牌后仍需等这里解锁才能访问队列。
        sem_.signal();
      }
    } else {
      // 缩容最多尝试收回新旧目标之差，相等时循环不执行。
      size_t diff = oldCnt - newCnt;
      // 每轮先尝试收回一个名额，再查找可立即销毁的空闲块。
      for (size_t i = 0; i < diff; ++i) {
        // 若已取到令牌但队列为空，该令牌仍被扣除，本轮调容也会停止。
        if (!sem_.try_wait() || freeList_.empty()) {
          // 例如尚未借用的池从 4 块缩到 1 块，首轮扣掉一个令牌就退出，仍有 3 个令牌可借。
          break;
        }
        // 保存待销毁块的地址，释放期间无需再访问队列。
        vec.push_back(freeList_.back());
        // 摘除后并发申请无法再借到这块内存。
        freeList_.pop_back();
        // 已决定淘汰的块不再计入池持有的总数。
        createdCnt_--;
      }
    }
  }
  // 锁外逐个处理本次成功摘下的块。
  for (auto ptr : vec) {
    // 析构负责撤销设备注册并释放自有存储。
    delete ptr;
  }
}

// 按两次调用之间的活动峰值淘汰多余空闲块，不调整目标块数或信号量。
size_t RDMABufPool::releaseUnused(size_t extraCnt) {
  // 临时接管待释放的指针，使注销操作可以移到锁外。
  std::vector<RDMABuf::Inner *> vec;
  // 保存清理后的块数快照，避免锁外再读共享计数。
  size_t res = 0;
  {
    // 取峰值、摘除空闲块和开启新周期必须与借还记账互斥。
    std::lock_guard<std::mutex> lock(mutex_);
    // 创建失败也可能抬高峰值，本轮只按这个阈值裁减已有块。
    size_t targetCnt = peakActive_ + extraCnt;
    // 达到保留目标或不再有空闲块就停止，不能回收仍在使用的块。
    while (createdCnt_ > targetCnt && !freeList_.empty()) {
      // 把本轮选中的队尾块移交给锁外清理流程。
      vec.push_back(freeList_.back());
      // 从可复用队列中移除，信号量仍允许将来按需重建。
      freeList_.pop_back();
      // 每摘下一块就更新总数，供下一轮判断是否达到目标。
      createdCnt_--;
    }
    // 用当前活动数作为新周期起点，跨周期借用仍计入需求。
    peakActive_ = activeCnt_;
    // 返回值统计保留下来的块，包含已预留但还在注册的块。
    res = createdCnt_;
  }
  // 解锁后遍历待销毁列表，新的申请可同时进入池中。
  for (auto ptr : vec) {
    // 删除实际注册区，无需再执行归还或通知等待者。
    delete ptr;
  }
  // 返回锁内取得的剩余总数，并非本轮删除数量。
  return res;
}

}  // namespace hf3fs::net