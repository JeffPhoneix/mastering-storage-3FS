#pragma once

#include <boost/core/ignore_unused.hpp>
#include <mutex>
#include <utility>
#include <vector>

#include "fbs/storage/Common.h"

namespace hf3fs::storage::client {

/*
  Allocate a channel id, which is used to de-duplicate updates at storage service,
  for example, write, truncate, remove etc.
*/
// 启用去重时，服务端按客户端、链和通道号查记录，再比较更新序号。
class UpdateChannelAllocator {
 public:
  // 从协议整数类型推导通道编号位宽。
  static constexpr size_t kChannelIdNumBits = sizeof(ChannelId::UnderlyingType) * 8ULL;
  // 零号表示未分配，可用编号从一开始。
  static constexpr size_t kMaxNumChannels = (1ULL << kChannelIdNumBits) - 1ULL;

  /*
    Stages a group of allocate/release calls and applies them to the shared id
    pool in one short critical section. allocate() only records the request:
    channel ids are assigned when commit() grabs all needed ids under a single
    mutex acquisition, all-or-nothing. release() clears the channel right away
    but returns its id to the pool at commit() or destruction. No lock is held
    between calls; staged channels must stay alive until commit().
  */
  // 批次暂存新申请和归还，已有通道换序号时立即生效。
  class Batch {
   public:
    // 禁止复制待回填指针，避免重复提交。
    Batch(const Batch &) = delete;
    // 待归还编号始终由登记它们的批次负责提交。
    Batch(Batch &&) = delete;
    // 禁止覆盖尚未处理的申请。
    Batch &operator=(const Batch &) = delete;
    // 禁止通过移动赋值转移未完成的归还责任。
    Batch &operator=(Batch &&) = delete;

    // 析构检查遗漏的申请并提交遗留的归还。
    ~Batch();

    // 同一未分配通道只登记一次，地址须稳定到提交完成，slots 指定连续序号数。
    void allocate(UpdateChannel &channel, uint32_t slots = 1);

    // 立即清空非零通道，编号在显式提交或析构时入池，可供同批申请复用。
    void release(UpdateChannel &channel);

    // 返回假表示新编号不足，已归还的编号和已换发的序号不会回滚。
    [[nodiscard]] bool commit();

   private:
    // 允许所属分配器调用私有构造函数。
    friend class UpdateChannelAllocator;

    // 绑定共享池，登记各项时不持有池锁。
    explicit Batch(UpdateChannelAllocator &allocator)
        : allocator_(allocator) {}

    // 借用分配器直到批次析构完成。
    UpdateChannelAllocator &allocator_;
    // 每项记录待回填的地址和序号区间长度。
    std::vector<std::pair<UpdateChannel *, uint32_t>> stagedAllocs_;
    // 只保留旧编号，归还时不再访问原通道对象。
    std::vector<ChannelId> stagedReleases_;
  };

 public:
  // 按请求容量建池，超出协议编号上限的部分会被截去。
  UpdateChannelAllocator(size_t numChannels);

  // 关闭时检查重复归还和未归还的编号。
  ~UpdateChannelAllocator();

  // 每批有独立的暂存区，提交时才访问共享池。
  Batch batch() { return Batch(*this); }

  // 单次申请在返回前提交，已有编号只更新序号。
  bool allocate(UpdateChannel &channel, uint32_t slots = 1);

  // 单次释放由临时批次在调用内完成归还。
  void release(UpdateChannel &channel);

 private:
  // 保存实际容量，供关闭时核对。
  size_t numChannels_;
  // 保护空闲编号的检查和摘取，不保护调用方的通道对象。
  std::mutex availableChannelMutex_;
  // 从尾部领取编号，已交给操作的编号不会留在池中。
  std::vector<ChannelId> availableChannelIds_;
  // 全池从一开始分配序号，归还通道号不会退回已预留的序号。
  std::atomic_uint64_t nextSeqNum_ = 1;
};

}  // namespace hf3fs::storage::client
