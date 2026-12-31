#pragma once

#include <algorithm>
#include <array>
#include <asm-generic/errno-base.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <folly/Likely.h>
#include <folly/Range.h>
#include <folly/Utility.h>
#include <folly/experimental/coro/Mutex.h>
#include <folly/fibers/Semaphore.h>
#include <folly/futures/detail/Types.h>
#include <folly/io/IOBufQueue.h>
#include <folly/logging/xlog.h>
#include <gtest/gtest_prod.h>
#include <infiniband/verbs.h>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <sys/socket.h>
#include <utility>

#include "common/net/ib/IBDevice.h"
#include "common/serde/Serde.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"

namespace hf3fs::net {

// 每个句柄对应一张本地设备对整块内存的注册，由 Inner 统一注销。
using RDMABufMR = ibv_mr *;

// 随 RPC 传递远端地址范围和设备键，描述符本身不持有原内存。
class RDMARemoteBuf {
  // 将访问键绑定到注册方的设备编号，供连接按对端设备选取。
  struct Rkey {
    // 设备注册返回的远端访问键，是否占用此槽由设备号判断。
    uint32_t rkey = 0;
    // 未填槽以负一标记，序列化遇到它就停止枚举。
    int devId = -1;

    // 键值与设备号都相同才代表同一个表项。
    bool operator==(const Rkey &) const = default;
  };

 public:
  // 用零地址和零长度表示没有可发布的远端区间。
  RDMARemoteBuf()
      : addr_(0),
        length_(0),
        rkeys_() {}

  // 从注册方给出的字节地址、长度和整张键表构造独立描述符。
  RDMARemoteBuf(uint64_t addr, size_t length, std::array<Rkey, IBDevice::kMaxDeviceCnt> rkeys)
      : addr_(addr),
        length_(length),
        rkeys_(rkeys) {}

  // 释放描述符不通知注册方，也不会注销设备内存。
  ~RDMARemoteBuf() = default;

  // IBSocket 用当前起点填写工作请求的远端地址。
  uint64_t addr() const { return addr_; }
  // 批量请求据此检查本地各段的总字节数是否放得下。
  size_t size() const { return length_; }

  // 按连接记录的对端设备号取键，调用者应传入有效设备编号。
  std::optional<uint32_t> getRkey(int devId) const {
    // 查找会遍历整张表，传入 -1 也可能匹配到未使用的槽。
    for (auto &rkey : rkeys_) {
      // 只有注册方设备与连接对端一致时才使用该项。
      if (rkey.devId == devId) {
        // 返回可选值，即使键值为零也与未命中有别。
        return rkey.rkey;
      }
    }
    // IBSocket 组批时会把缺少对端键判为参数错误。
    return std::nullopt;
  }

  // 批量传输为一组本地片段分配远端前缀后，把游标移到下一组。
  bool advance(size_t len) {
    // 需要的字节数超过剩余范围时不能推进。
    if (UNLIKELY(length_ < len)) {
      // RDMAReqBatch::add 据此拒绝当前组，之前追加的组仍留在批次中。
      return false;
    }
    // 跳过已划给当前组的字节，设备注册键保持不变。
    addr_ += len;
    // 同步扣减剩余长度，使原区间的末端不变。
    length_ -= len;
    // 推进恰好耗尽区间时也算成功。
    return true;
  }
  // 从远端区间尾部裁去 n 字节，保留原起点。
  bool subtract(size_t n) {
    // 先检查可裁长度，避免无符号减法下溢。
    if (UNLIKELY(n > size())) {
      // 裁剪失败时原范围仍可继续使用。
      return false;
    }
    // 缩短描述符不改变设备实际注册的内存范围。
    length_ -= n;
    // 即使裁至零长度也保留原地址。
    return true;
  }

  // 相对当前远端起点取子区间，原描述符可继续用于其他分段。
  RDMARemoteBuf subrange(size_t offset, size_t len) const {
    // 按字节检查相对终点，调用方需保证加法不溢出。
    if (UNLIKELY(offset + len > length_)) {
      // 终点超界时返回零地址描述符。
      return RDMARemoteBuf();
    }
    // 复制原键表，子区间仍属于同一组设备注册。
    RDMARemoteBuf remote = *this;
    // 将相对偏移换算成对端工作请求可用的地址。
    remote.addr_ = addr_ + offset;
    // 限定这次描述的字节数，避免沿用整个剩余区间。
    remote.length_ = len;
    // 返回独立副本，后续推进不会改动原对象。
    return remote;
  }

  // 查看远端前缀，不消耗当前范围。
  RDMARemoteBuf first(size_t len) const { return subrange(0, len); }
  // 取出前缀并让当前描述符指向其后的剩余字节。
  RDMARemoteBuf takeFirst(size_t len) {
    // 先按旧起点截取，超长时得到无效描述符。
    auto buf = first(len);
    // 推进使用相同的长度检查，超长时不会改变原范围。
    advance(len);
    // 交给调用方的是推进前划出的那一段。
    return buf;
  }

  // 查看远端尾部的连续字节，保留当前游标。
  RDMARemoteBuf last(size_t len) const {
    // 先比较长度再计算起点，避免尾部偏移回绕。
    if (UNLIKELY(len > length_)) {
      // 请求的尾段放不下时用零地址表示失败。
      return RDMARemoteBuf();
    }
    // 从剩余长度扣除所需字节数即为尾段的相对起点。
    return subrange(length_ - len, len);
  }
  // 取出尾段并在原对象中保留前缀。
  RDMARemoteBuf takeLast(size_t len) {
    // 先按尚未缩短的范围定位尾段。
    auto buf = last(len);
    // 超长时裁剪也会失败，原长度得以保留。
    subtract(len);
    // 只有截取成功的尾段才携带原键表。
    return buf;
  }

  // 只以地址非零判定有效，零长度或缺少设备键需另行判断。
  bool valid() const { return addr_ != 0; }
  // 条件判断沿用地址约定，不检查远端注册是否仍然存活。
  explicit operator bool() const { return valid(); }

  // 默认比较涵盖地址、长度和全部键槽，包括未使用的槽位。
  bool operator==(const RDMARemoteBuf &o) const = default;

  // 允许按引用访问键表，反序列化会先复制再填充。
  auto &rkeys() { return rkeys_; }
  // 编码时直接遍历已有键表，避免为读取再复制一份。
  const auto &rkeys() const { return rkeys_; }

 private:
  // 允许本地视图使用私有键类型构造远端描述符。
  friend class RDMABuf;
  FRIEND_TEST(TestRDMARemoteBuf, Basic);
  FRIEND_TEST(TestIBSocket, RDMAFailure);

  // 注册方虚拟地址空间中的当前起点，接收方不能在本地解引用。
  uint64_t addr_;
  // 当前可描述的字节数，推进或裁尾后随之减少。
  uint64_t length_;
  // 固定表容纳各设备的键，编码只发送连续的已用前缀。
  std::array<Rkey, IBDevice::kMaxDeviceCnt> rkeys_;
};

// 本地注册区通过弱引用记住可选的归还目标。
class RDMABufPool;

// 本地视图共享底层注册区，各副本独立维护可用的字节范围。
class RDMABuf {
 public:
#ifndef NDEBUG
  static bool injectFailure;
#endif
  // 空视图不持有注册区，用于传递分配和切片失败。
  RDMABuf()
      : RDMABuf(nullptr, nullptr, 0) {}

  // RDMAReqBatch 保存本地视图，post 借用批次数组，等待结束后才能清空批次。
  RDMABuf(const RDMABuf &) = default;
  // 移动后源视图失去共享引用，但仍保留原地址和长度，须用 valid 判断。
  RDMABuf(RDMABuf &&) = default;

  // 覆盖旧视图可能释放旧块的最后一个引用并触发归还。
  RDMABuf &operator=(const RDMABuf &) = default;
  // 接管源视图的引用和范围，同时放弃原有注册区。
  RDMABuf &operator=(RDMABuf &&) = default;

  // Registration for peers that may only read the buffer.
  // 目录分片用该组合允许本地写和远端读，不授予远端写权限。
  static constexpr int kRemoteReadFlags = IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ;

  // 按字节独立申请默认权限的块，最后释放时直接注销。
  static RDMABuf allocate(size_t size) { return allocate(size, std::weak_ptr<RDMABufPool>()); }
  // 由调用方明确指定传给每张设备的访问标志。
  static RDMABuf allocate(size_t size, int accessFlags);

  // 仅检查是否持有 Inner，零长度切片或未枚举到设备的块也可通过。
  bool valid() const { return buf_ != nullptr; }
  // 让分配调用方可以直接检查是否取得注册区。
  explicit operator bool() const { return valid(); }
  // 暴露底层对象标识，裸指针不会延长借用时间。
  auto raw() const { return buf_.get(); }

  // 只读访问从当前切片起点开始，可能已经偏离注册基址。
  const uint8_t *ptr() const { return begin_; }
  // 写入方按这个地址填充数据，需自行遵守当前切片边界。
  uint8_t *ptr() { return begin_; }

  // 返回整块注册容量，即使当前视图只占其中一段。
  size_t capacity() const { return buf_ ? buf_->capacity() : 0; }
  // 传输请求使用当前窗口的字节数填写本地散布聚集项。
  size_t size() const { return length_; }
  // 有效视图也可能在取尽前缀后变为空区间。
  bool empty() const { return size() == 0; }

  // IOBuffer 按整块容量校验请求时应从基址算起，偏移后的 ptr() 加整块容量可能越过块尾。
  bool contains(const uint8_t *data, uint32_t len) const { return ptr() <= data && data + len <= ptr() + capacity(); }

  // 放弃当前切片限制，重新暴露整个共享注册区。
  void resetRange() {
    // 无底层对象时跳过恢复，避免解引用空句柄。
    if (LIKELY(buf_ != nullptr)) {
      // 回到分配时的基址，撤销之前所有前移。
      begin_ = buf_->ptr();
      // 恢复整块字节数，其他共享视图保持各自范围。
      length_ = buf_->capacity();
    }
  }

  // 消耗当前窗口前 n 字节，保留对整块内存的引用。
  bool advance(size_t n) {
    // 先检查剩余长度，避免把指针推进到窗口以外。
    if (UNLIKELY(n > size())) {
      // 失败不改游标，调用方仍持有原区间。
      return false;
    }
    // 后续访问从尚未消费的第一个字节开始。
    begin_ += n;
    // 起点和长度同步调整，窗口末端保持不动。
    length_ -= n;
    // 允许恰好耗尽窗口，返回值表示本次推进成功。
    return true;
  }
  // 保持本地起点不变，从窗口末端扣除 n 字节。
  bool subtract(size_t n) {
    // 仅允许裁掉当前窗口内的字节。
    if (UNLIKELY(n > size())) {
      // 拒绝超长裁剪，防止剩余长度回绕。
      return false;
    }
    // 调整本视图的长度，不释放底层内存。
    length_ -= n;
    // 返回值只表示裁剪成功，空句柄裁去零字节也会成功。
    return true;
  }

  // 存储端按分配到的偏移从大块中切出请求所需的本地视图。
  RDMABuf subrange(size_t offset, size_t length) const {
    // 相对终点按当前窗口检查，偏移与长度之和需能由 size_t 表示。
    if (UNLIKELY(offset + length > size())) {
      // 超出当前视图时不把底层引用交给调用方。
      return RDMABuf();
    }
    // 切片延长整块注册的寿命，存储层分片编号仍由 BufferPool::Allocation 单独归还。
    return RDMABuf(buf_, begin_ + offset, length);
  }

  // 借用本地前缀，原视图的可用范围不变。
  RDMABuf first(size_t length) const { return subrange(0, length); }
  // 分段消费时取出本地前缀并推进当前视图。
  RDMABuf takeFirst(size_t length) {
    // 用旧起点创建共享切片，超长时返回空句柄。
    auto buf = first(length);
    // 只有前缀放得下才会改变剩余窗口。
    advance(length);
    // 前缀可独立于推进后的视图继续持有注册区。
    return buf;
  }

  // 从当前窗口末端向前选取指定长度的本地切片。
  RDMABuf last(size_t length) const {
    // 在做减法前排除比整个窗口还长的请求。
    if (UNLIKELY(length > size())) {
      // 失败返回不持有任何注册区的视图。
      return RDMABuf();
    }
    // 以当前长度计算尾段起点，偏移基准仍是当前窗口。
    return subrange(size() - length, length);
  }
  // 取走末尾切片，当前视图只保留前面的字节。
  RDMABuf takeLast(size_t length) {
    // 必须在裁短之前定位原窗口的尾部。
    auto buf = last(length);
    // 超长时保持原窗口，和 last 的失败结果一致。
    subtract(length);
    // 返回的尾段与剩余前缀共用同一注册对象。
    return buf;
  }

  // StorageOperator 组装批读源列表时用它合并相邻的本地数据段。
  bool tryExtend(const RDMABuf &next) {
    // 仅允许有效、共享同一注册对象且地址首尾相接的两段合并。
    if (UNLIKELY(!buf_ || buf_ != next.buf_ || begin_ + length_ != next.begin_)) {
      // 无法扩展时保留旧段，批读方会另加一项源描述。
      return false;
    }
    // 只扩大当前窗口，无需搬移数据或重新注册。
    length_ += next.length_;
    // 调用方可省去一项单独的源切片。
    return true;
  }

  // 按本地端口所属设备查询注册句柄，供 IBSocket 提取 lkey。
  RDMABufMR getMR(int dev) const {
    // 空视图没有设备注册表可查。
    if (UNLIKELY(buf_ == nullptr)) {
      // 返回空指针让工作请求组装方中止提交。
      return RDMABufMR();
    }
    // 所有切片共用整块对应设备的 MR。
    return buf_->getMR(dev);
  }

  // 为当前切片导出可随 RPC 传递的描述，调用方需另行持有本地视图。
  RDMARemoteBuf toRemoteBuf() const {
    // 为注册方的各设备预留键槽，未使用项保留负一编号。
    std::array<RDMARemoteBuf::Rkey, IBDevice::kMaxDeviceCnt> rkeys;
    // 未取得本地注册区时不能发布地址。
    if (UNLIKELY(!buf_)) {
      // 用零地址让接收描述符的一方识别无效视图。
      return RDMARemoteBuf();
    }
    // 已持有底层对象却无法凑齐设备键时触发致命检查。
    XLOGF_IF(FATAL, !buf_->getRkeys(rkeys), "Failed to get rkeys");
    // 按当前起点和长度导出，避免把整块容量误作传输长度。
    return RDMARemoteBuf((uint64_t)begin_, length_, rkeys);
  }

  // Compute a remote buffer for a subrange without creating an intermediate RDMABuf
  // (avoids shared_ptr atomic refcount increment/decrement).
  // RDMAPullSender::send 只发布本段有效前缀，由局部 source 持有整块直至 sendSegment 返回。
  RDMARemoteBuf toRemoteBuf(size_t offset, size_t length) const {
    // 偏移相对于当前视图起点，调用方须保证两个字节数相加不溢出。
    if (UNLIKELY(!buf_) || UNLIKELY(offset + length > size())) {
      // 无引用或终点超界时不导出任何设备键。
      return RDMARemoteBuf();
    }
    // 准备随子区间传输的整张设备键表。
    std::array<RDMARemoteBuf::Rkey, IBDevice::kMaxDeviceCnt> rkeys;
    // 子区间沿用整块注册的键，缺失时同样视为致命错误。
    XLOGF_IF(FATAL, !buf_->getRkeys(rkeys), "Failed to get rkeys");
    // 只调整对端看到的地址和长度，不缩小设备注册权限。
    return RDMARemoteBuf((uint64_t)(begin_ + offset), length, rkeys);
  }

  // 隐式转换也只复制描述信息，不转移本地所有权。
  operator RDMARemoteBuf() { return toRemoteBuf(); }

  // 只读跨度借用当前窗口，使用期间须保持注册区存活。
  operator std::span<const uint8_t>() const { return {ptr(), size()}; }
  // 可写跨度直接修改共享内存，长度限定在当前视图。
  operator std::span<uint8_t>() { return {ptr(), size()}; }

  // 向 Folly 写入接口提供同一段可变字节，不复制数据。
  operator folly::MutableByteRange() { return {ptr(), size()}; }
  // 向 Folly 读取接口提供不持有引用的只读范围。
  operator folly::ByteRange() const { return {ptr(), size()}; }

  // 比较底层对象和窗口位置、长度，不逐字节比较数据。
  bool operator==(const RDMABuf &o) const = default;

 private:
  // 池需要直接保存空闲 Inner 并在再次借出时包装它。
  friend class RDMABufPool;

  // 每个 Inner 管理一整块内存的注册资源，所有本地切片共用这一份。
  class Inner : folly::MoveOnly {
   public:
    // 默认允许本地写和远端读写，并请求设备放宽访问顺序。
    static constexpr int kAccessFlags =
        IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_REMOTE_READ | IBV_ACCESS_RELAXED_ORDERING;

    // 独立分配不指定归还池，可覆盖默认访问权限。
    Inner(size_t capacity, int accessFlags = kAccessFlags)
        : Inner(std::weak_ptr<RDMABufPool>(), capacity, accessFlags) {}

    // 为尚未分配内存的块记录归属、容量和设备权限。
    Inner(std::weak_ptr<RDMABufPool> pool, size_t capacity, int accessFlags = kAccessFlags)
        // 仅保留弱引用，使借出的块能够比池本身活得更久。
        : pool_(std::move(pool)),
          // 分配成功前没有可交还给分配器的地址。
          ptr_(nullptr),
          // 后续分配与各设备注册都使用这一字节数。
          capacity_(capacity),
          // 所有设备槽先置空，部分失败时只需注销非空项。
          mrs_(),
          // 每张设备注册同一块时使用一致的访问标志。
          accessFlags_(accessFlags),
          // 内部分配的地址最终由析构函数释放。
          userBuffer_(false) {}

    // 包装调用方已有的连续内存，只接管注册资源。
    Inner(uint8_t *buf, size_t len)
        // 外部地址不能进入池的空闲队列。
        : pool_(std::weak_ptr<RDMABufPool>()),
          // 直接使用提供的首地址，不分配副本。
          ptr_(buf),
          // 调用方声明的长度决定整段注册范围。
          capacity_(len),
          // 尚未向任何设备注册，失败清理可据此识别空槽。
          mrs_(),
          // 外部内存也按默认读写权限申请注册。
          accessFlags_(kAccessFlags),
          // 即使注册失败也不得释放调用方的原始内存。
          userBuffer_(true) {}

    // 将初始化完成的临时对象移入共享存储，原对象随后会析构。
    Inner(Inner &&o)
        // 一并移交最后释放时需要查找的池。
        : pool_(std::move(o.pool_)),
          // 清空源地址，避免源对象销毁时重复释放这块内存。
          ptr_(std::exchange(o.ptr_, nullptr)),
          // 移交原始容量，源对象不再描述可用字节。
          capacity_(std::exchange(o.capacity_, 0)),
          // 整表转移后清空源句柄，确保各设备只被注销一次。
          mrs_(std::exchange(o.mrs_, std::array<RDMABufMR, IBDevice::kMaxDeviceCnt>())),
          // 保留建立这些注册时采用的权限。
          accessFlags_(o.accessFlags_),
          // 内存归属随地址转移，外部地址仍由原调用方负责释放。
          userBuffer_(std::exchange(o.userBuffer_, false)),
          // 复制与已移交 MR 对应的键表，免去再遍历设备。
          cachedRkeys_(o.cachedRkeys_),
          // 只有目标对象可以继续把这份键表当作有效缓存。
          rkeysValid_(std::exchange(o.rkeysValid_, false)) {}

    // 注销已取得的设备句柄，并仅释放自己分配的地址。
    ~Inner();

    // 共享指针删除器在最后一次释放时决定回池或直接析构。
    static void deallocate(Inner *ptr);

    // 自有内存依次分配和注册，非零值表示创建失败。
    int init();
    // 按系统页大小对齐分配整块内存，失败返回负的内存不足错误码。
    int allocateMemory();
    // 向所有设备注册现有地址，任一失败就停止并交由析构清理。
    int registerMemory();

    // 以本地设备编号查询对应保护域中的句柄。
    RDMABufMR getMR(int dev) const;
    // 将整张远端键表写入输出参数，回退查表遇到空句柄时返回假。
    bool getRkeys(std::array<RDMARemoteBuf::Rkey, IBDevice::kMaxDeviceCnt> &rkeys) const;

    // 读取注册基址时不受任一切片游标影响。
    const uint8_t *ptr() const { return ptr_; }
    // 创建整块可写视图或重置窗口时从这里取得基址。
    uint8_t *ptr() { return ptr_; }
    // 返回注册区的总字节数，用于恢复完整范围。
    size_t capacity() const { return capacity_; }

   private:
    // 可选的归还目标，弱引用失效后由删除器直接销毁注册区。
    std::weak_ptr<RDMABufPool> pool_;
    // 整块内存的起点，移动后源对象的地址清零。
    uint8_t *ptr_;
    // 所有设备共享的注册长度，单位为字节。
    size_t capacity_;
    // 按本地设备编号索引，空槽表示没有需要注销的句柄。
    std::array<RDMABufMR, IBDevice::kMaxDeviceCnt> mrs_;
    // 原样传给设备注册接口的 verbs 权限位。
    int accessFlags_;
    // 为真时仅借用地址，注销后仍由调用方管理存储。
    bool userBuffer_;
    // Cached rkeys computed eagerly in registerMemory() to avoid per-IO recomputation.
    // 导出远端描述符时直接复制这些与注册同寿命的设备键。
    std::array<RDMARemoteBuf::Rkey, IBDevice::kMaxDeviceCnt> cachedRkeys_{};
    // 设备遍历全部结束后才置真，移动时连同键表转交。
    bool rkeysValid_ = false;
  };

  // 池创建新块时传入自身弱引用，默认独立分配则传空引用。
  static RDMABuf allocate(size_t size, std::weak_ptr<RDMABufPool> pool);

 public:
  // 从空闲队列重新借出时为裸指针建立新的共享控制块。
  RDMABuf(Inner *buf)
      // 最后一个视图消失才触发删除器，普通副本释放不归还名额。
      : RDMABuf(std::shared_ptr<Inner>(buf, Inner::deallocate)) {}

  // 用已初始化的非空注册对象构造覆盖整块的视图。
  RDMABuf(std::shared_ptr<Inner> buf)
      : buf_(std::move(buf)) {
    // 新借用者从基址开始，不继承上一位借用者的游标。
    begin_ = buf_->ptr();
    // 将完整容量作为初始可用长度，不代表已写入的数据量。
    length_ = buf_->capacity();
  }

  // 用给定起点和字节数构造共享切片，范围检查由调用方完成。
  RDMABuf(std::shared_ptr<Inner> buf, uint8_t *begin, size_t length)
      // 保留整块的共享引用，即使原视图销毁也能继续使用切片。
      : buf_(std::move(buf)),
        // 起点可以位于注册区内部，空视图则传空指针。
        begin_(begin),
        // 记录本次可用长度，不修改底层容量。
        length_(length) {}

  // 注册调用方提供的 len 字节，外部存储须保持有效直至注销结束。
  static RDMABuf createFromUserBuffer(uint8_t *buf, size_t len);

 private:
  // 决定底层注册区何时归还的共享所有权，远端描述符不参与计数。
  std::shared_ptr<Inner> buf_;
  // 本视图当前的首字节地址，推进时只改本副本。
  uint8_t *begin_;
  // 当前窗口剩余字节数，与共享对象中的总容量分开维护。
  size_t length_;
};

// 固定块大小的按需注册池，用信号量控制借用名额并缓存归还的块。
class RDMABufPool : public std::enable_shared_from_this<RDMABufPool>, folly::MoveOnly {
  // 私有标记限制外部直接构造，让工厂建立 shared_from_this 所需的所有权。
  struct PrivateTag {};

 public:
  // 以 bufSize 字节为一块，初始允许借出 bufCnt 块但不预先注册。
  RDMABufPool(PrivateTag, size_t bufSize, size_t bufCnt)
      // 固定单块大小，调容只改变块数。
      : bufSize_(bufSize),
        // 初始令牌代表可用名额，此时空闲队列还没有实体块。
        sem_(bufCnt),
        // 借还、调容和清理共用同一把互斥锁。
        mutex_(),
        // 队列只保存已经归还且仍注册的整块。
        freeList_(),
        // 记录初始目标，供后续按差额增减名额。
        bufCnt_(bufCnt),
        // 首次需要新块时才会预留创建计数。
        createdCnt_(0),
        // 初始化时没有借用者或正在创建的块。
        activeCnt_(0),
        // 第一次借用开始累计本轮并发峰值。
        peakActive_(0) {}

  // 销毁队列里的空闲块，已借出的块通过失效弱引用识别池已退出。
  ~RDMABufPool();

  // 调用方须保持池存活到分配结束，借出的块只弱引用池，可以晚于池释放。
  static std::shared_ptr<RDMABufPool> create(size_t bufSize, size_t bufCnt) {
    // 通过私有标记构造共享对象，后续新块可以弱引用该池。
    return std::make_shared<RDMABufPool>(PrivateTag(), bufSize, bufCnt);
  }

  // 可选时限只约束等待令牌，限时等待异常或新建失败都返回无效视图。
  CoTask<RDMABuf> allocate(std::optional<folly::Duration> timeout = std::nullopt);
  // 无名额时立即返回空值，新块分配或注册失败也返回空值。
  std::optional<RDMABuf> tryAllocate();
  // 供最后一个本地引用的删除器归还整块，不能按切片重复归还。
  void deallocate(RDMABuf::Inner *buf);

  // 上层据此限制单次写入或单个传输分段的最大字节数。
  size_t bufSize() const { return bufSize_; }
  // 可用令牌也包括尚未建块的名额，不能据此判断有多少块可直接复用。
  size_t freeCnt() const { return sem_.getAvailableTokens(); }
  // 查询最近一次配置的目标块数，缩容期间可能小于已创建数。
  size_t bufCnt() const {
    // 与 setBufCnt 对目标值的写入互斥。
    std::lock_guard<std::mutex> guard(mutex_);
    // 返回锁内快照，不为调用方预留名额。
    return bufCnt_;
  }
  // 查询池内块总数，包含锁外分配注册中的预留。
  size_t createdCnt() const {
    // 与新建预留、失败回滚和清理时的计数修改互斥。
    std::lock_guard<std::mutex> guard(mutex_);
    // 空闲块也计入总数，单纯借出缓存块不会改变该值。
    return createdCnt_;
  }

  // 更新目标并尝试收回差额，缩容后可用令牌数仍可能超过新目标。
  void setBufCnt(size_t newCnt);

  // 只清理超过峰值加 extraCnt 的空闲块，不补建缺额，返回剩余创建计数。
  size_t releaseUnused(size_t extraCnt);

 private:
  // 每个新注册区的容量，创建池后不再变化。
  size_t bufSize_;
  // 协程和即时申请共用的令牌来源，等待时不占队列锁。
  folly::fibers::Semaphore sem_;
  // 保护空闲队列、目标数和三个动态计数，允许只读查询加锁。
  mutable std::mutex mutex_;
  // 持有尚未注销的空闲对象，借出时从队尾移交给共享指针。
  std::deque<RDMABuf::Inner *> freeList_;
  // 配置期望的块数，归还时据此判断是否仍需缩容。
  size_t bufCnt_;
  // 活动块与空闲块的合计，含创建中的预留，失败时回滚。
  size_t createdCnt_;
  // 取得令牌后在锁内计入活动数，含正在创建的块，同一块的切片不另计。
  size_t activeCnt_;
  // 自上次清理以来记录的最大活动数，清理后重置为当时活动数。
  size_t peakActive_;
};

}  // namespace hf3fs::net

// 为远端描述符定制传输格式，只编码寻址信息，不传输内存内容。
template <>
struct ::hf3fs::serde::SerdeMethod<::hf3fs::net::RDMARemoteBuf> {
  // DownwardBytes 从后往前填充，线上依次为地址、字节数、键对数量和各组键值与设备号。
  static constexpr auto serialize(const net::RDMARemoteBuf &buf, auto &out) {
    // 用一个字节记录实际发送的设备键数量。
    uint8_t len = 0;
    // 从头统计连续的有效槽位，避免传输未使用的固定数组尾部。
    for (auto &rkey : buf.rkeys()) {
      // 负一设备号标记有效前缀已结束。
      if (rkey.devId == -1) {
        // 即使后面还有其他槽位也不再计入本次编码。
        break;
      } else {
        // 每个有效槽位对应一对键值和设备号。
        ++len;
      }
    }

    // 逆序写设备项，使接收方能按原顺序从第一个槽位开始恢复。
    for (int8_t i = len - 1; i >= 0; --i) {
      // 先写设备号，让它在最终字节流中紧跟对应的键。
      serde::serialize(buf.rkeys()[i].devId, out);
      // 接收方将先读到此远端键，再读到其设备号。
      serde::serialize(buf.rkeys()[i].rkey, out);
    }
    // 将实际项数放到所有键对之前，空表也会写入零。
    serde::serialize(len, out);

    // 写入当前可传输长度，不包含底层注册区的其他字节。
    serde::serialize(buf.size(), out);
    // 最后写起点，使地址成为接收方首先读取的字段。
    serde::serialize(buf.addr(), out);
  }

  // 先解码到临时字段，读取失败时保留调用方原有描述符。
  static Result<Void> deserialize(net::RDMARemoteBuf &buf, auto &&in) {
    // 用固定宽度接收注册方的虚拟地址。
    uint64_t addr;
    // 按协议中的整数宽度接收区间字节数。
    uint64_t size;
    // 地址字段不足时记录并返回解码错误。
    RETURN_AND_LOG_ON_ERROR(serde::deserialize(addr, in));
    // 继续读取长度，失败时不再尝试解析设备表。
    RETURN_AND_LOG_ON_ERROR(serde::deserialize(size, in));

    // 编码写 uint8_t，解码按 int8_t 递减，正常键数最多为 kMaxDeviceCnt。
    int8_t len;
    // 先取得声明的项数，读取失败不更新输出对象。
    RETURN_AND_LOG_ON_ERROR(serde::deserialize(len, in));

    // 复制目标键表作临时存储，避免部分解码结果提前可见。
    auto rkeys = buf.rkeys();
    // 正数计数超过槽数时只读满本表，多出的键对留在输入中，可能影响后续字段解码。
    for (auto &rkey : rkeys) {
      // 每轮用递减前的计数决定本槽是否从输入读取。
      if (len-- > 0) {
        // 先读远端键，截断时直接向上传递错误。
        RETURN_AND_LOG_ON_ERROR(serde::deserialize(rkey.rkey, in));
        // 再读配对的设备号，供 IBSocket 根据对端设备查键。
        RETURN_AND_LOG_ON_ERROR(serde::deserialize(rkey.devId, in));
      } else {
        // 未用槽只重置设备号，复用目标时旧键值仍参与默认相等比较。
        rkey.devId = -1;
      }
    }
    // 字段读取完成后一次替换目标，描述符不接管对端内存。
    buf = net::RDMARemoteBuf(addr, size, rkeys);
    // 成功仅表示解码完成，组批时仍要校验设备键和长度。
    return Void{};
  }

  // 可读格式将地址、长度和有效设备键展开为具名字段。
  static auto serializeReadable(const net::RDMARemoteBuf &buf, auto &out) {
    // 记录外层对象起点，结束时交给输出器收尾。
    auto start = out.tableBegin(false);
    {
      // 地址字段使用当前子区间的起点。
      out.key("addr");
      serde::serialize(buf.addr(), out);
      // 长度字段使用描述符剩余的字节数。
      out.key("size");
      serde::serialize(buf.size(), out);

      // 用数组保留设备键的配对关系和遍历顺序。
      out.key("rkeys");
      // 空键表也输出数组结构。
      out.arrayBegin();
      {
        // 按表中顺序输出已登记的设备项。
        for (auto &rkey : buf.rkeys()) {
          // 与二进制路径一样以首个未使用槽为终点。
          if (rkey.devId == -1) {
            // 跳过剩余的未注册设备槽。
            break;
          }

          // 每个键对单独成表，避免不同设备的字段混在一起。
          auto start = out.tableBegin(false);
          out.key("rkey");
          // 输出对端提交工作请求时使用的键值。
          serde::serialize(rkey.rkey, out);
          out.key("devId");
          // 同时输出注册方设备号，便于定位连接所用的键。
          serde::serialize(rkey.devId, out);
          // 闭合当前设备项后再处理下一项。
          out.tableEnd(start);
        }
      }
      // 收束键数组，未使用的槽位不产生占位项。
      out.arrayEnd(0);
    }
    // 完成整个远端描述对象的可读输出。
    out.tableEnd(start);
  };

  // 为需要字符串表示的调用方提供描述符的 JSON 文本。
  static std::string serdeToReadable(const net::RDMARemoteBuf &rdmabuf) { return serde::toJsonString(rdmabuf); }

  // 从可读字符串尝试解析远端描述，并沿用通用 JSON 解析器的错误类型。
  static Result<net::RDMARemoteBuf> serdeFromReadable(const std::string &str) {
    // 先以无效描述符接收解析结果。
    net::RDMARemoteBuf rdmabuf;
    // 由通用反序列化入口解释输入字符串。
    auto result = serde::fromJsonString(rdmabuf, str);
    // 仅在解析成功时交付临时对象。
    if (result) return rdmabuf;
    // 保留原解析错误，避免把格式错误混同于空地址。
    return makeError(result.error());
  }
};
