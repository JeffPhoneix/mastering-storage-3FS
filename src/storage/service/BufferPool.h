#pragma once

#include <folly/IntrusiveList.h>
#include <folly/Synchronized.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/experimental/coro/Baton.h>
#include <folly/fibers/Semaphore.h>
#include <limits>

#include "common/net/ib/RDMABuf.h"
#include "common/utils/CPUExecutorGroup.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/ConstructLog.h"
#include "common/utils/RobinHood.h"
#include "common/utils/Size.h"

namespace hf3fs::storage {

// 服务端按批借出注册内存，普通请求只用共享区，内部更新还可动用预留区。
class BufferPool {
 public:
  // 初始化时把两组容量配置折算成统一的 64 MiB 整块。
  class Config : public ConfigBase<Config> {
    // 普通规格的单块字节数只参与计算总预算。
    CONFIG_ITEM(rdmabuf_size, 4_MB);
    // 普通规格的块数与单块大小相乘得到第一部分预算。
    CONFIG_ITEM(rdmabuf_count, 1024u);
    // 大规格的单块字节数也不决定实际切片粒度。
    CONFIG_ITEM(big_rdmabuf_size, 64_MB);
    // 大规格的块数决定第二部分预算的倍数。
    CONFIG_ITEM(big_rdmabuf_count, 64u);
    // 预留比例允许为零且必须小于一，实际预留数还受整块数量限制。
    CONFIG_ITEM(update_reserve_ratio, 0.125, [](double value) { return value >= 0.0 && value < 1.0; });
  };
  // 这里只借用配置，组件启动时才调用 init 申请内存。
  BufferPool(const Config &config)
      : config_(config) {}

  // 在执行器组上并行取齐整块，任一结果无效就向组件启动路径报错。
  Result<Void> init(CPUExecutorGroup &executor);

  // 批读和批量更新按切片顺序预估用量，可靠转发则按每项补读的块容量直接计数。
  struct PreAllocation {
    // 记录需要借出的 16 MiB 分片数，同一分片可以容纳多个小请求。
    uint32_t bufCount16MiB = 0;
    // 记录本批大请求共需借出的整块数，同一整块内仍可顺序切片。
    uint32_t bufCount64MiB = 0;
    // 初值表示没有可用尾部，首个非空小请求会计入一个分片。
    uint32_t offset16MiB = 16_MB;
    // 大请求的字节游标同样从块尾起步，首次使用才计数。
    uint32_t offset64MiB = 64_MB;

    // 每次传入至多 64 MiB 的字节数，同规格内改变切片顺序可能使原先预留的空间不够用。
    void add(uint32_t size);
  };

  // 一个批次独占所获编号，调用者须在归还前结束对相应字节的访问。
  class Allocation {
   public:
    // 空句柄供批读在确定实际需求后移动接收分配结果。
    Allocation() = default;
    // 先登记所属池和两类需求，具体编号由池在满足整批需求后填入。
    explicit Allocation(BufferPool &pool, uint32_t bufCount16MiB, uint32_t bufCount64MiB)
        : pool_(&pool),
          bufCount16MiB_(bufCount16MiB),
          bufCount64MiB_(bufCount64MiB) {}
    // 禁止复制归还责任，避免多个句柄重复释放相同编号。
    Allocation(const Allocation &) = delete;
    // 移动构造沿用赋值路径接管已有切片进度。
    Allocation(Allocation &&other) { *this = std::move(other); }
    // 替换批次时先释放原持有的空间，再接收来源的全部状态。
    Allocation &operator=(Allocation &&other) {
      // 旧编号必须交回原池，不能用即将接管的池来归还。
      reset();
      // 清空来源的池指针，使其析构时不再执行归还。
      pool_ = std::exchange(other.pool_, nullptr);
      // 两个计数保留原申请量，实际可切片的范围由编号列表和游标决定。
      bufCount16MiB_ = other.bufCount16MiB_;
      bufCount64MiB_ = other.bufCount64MiB_;
      // 两组编号随池指针一起转移，由接收方统一归还。
      indices16MiB_ = std::move(other.indices16MiB_);
      indices64MiB_ = std::move(other.indices64MiB_);
      // 延续两种规格各自的切片进度，避免覆盖移动前已交付的数据。
      offset16MiB_ = std::move(other.offset16MiB_);
      offset64MiB_ = std::move(other.offset64MiB_);
      return *this;
    }

    // 业务早退和正常结束都通过析构交回仍持有的编号。
    ~Allocation() { reset(); }

    // 在已借空间内串行切出指定字节的视图，零长度返回空缓冲。
    Result<net::RDMABuf> allocate(uint32_t size);

    // 归还编号后等待者即可复用原空间，即使调用方仍持有指向这段内存的 RDMABuf。
    void reset();

   private:
    // 允许池在调度时读取需求并直接填入分配结果。
    friend class BufferPool;
    // 非拥有指针要求池活过批次，空值表示无需回池。
    BufferPool *pool_{};
    // 申请时确定的小分片总需求，不随每次切片递减。
    uint32_t bufCount16MiB_{};
    // 大规格的需求按整块计，调度时必须先满足这一部分。
    uint32_t bufCount64MiB_{};
    // 分片编号等于全局整块下标乘四再加块内序号。
    std::vector<uint32_t> indices16MiB_{};
    // 整块编号可直接索引池持有的缓冲数组。
    std::vector<uint32_t> indices64MiB_{};
    // <current_index, current_offset>.
    // 第一项索引本批分片列表，第二项是分片内下次切片的字节偏移。
    std::pair<uint32_t, uint32_t> offset16MiB_{};
    // 整块列表的游标独立推进，初始从首块首字节开始。
    std::pair<uint32_t, uint32_t> offset64MiB_{};
  };

  // 批读和客户端更新使用普通配额，内部更新及可靠转发可使用预留配额。
  enum class AllocationType { Normal, Update };

  // 整批超过可用分区总容量时返回 kBufferSizeExceeded，暂时不足则排队，池内没有等待超时。
  CoTryTask<Allocation> allocate(uint32_t bufCount16MiB, uint32_t bufCount64MiB, AllocationType type);

  // 停机时并行放下池持有的内存引用，调用方需先结束业务访问。
  void clear(CPUExecutorGroup &executor);

 protected:
  // 按全局编号归还到原分区，并尝试满足正在排队的批次。
  void deallocate(std::vector<uint32_t> indices16MiB, std::vector<uint32_t> indices64MiB);

 private:
  // 生命周期日志用于追踪池对象的构造与销毁。
  ConstructLog<"storage::BufferPool"> constructLog_;
  // 配置由外部持有，初始化时读取容量和预留比例。
  const Config &config_;
  // 按全局整块编号保存底层内存引用，分配时只转交编号和子视图。
  std::vector<net::RDMABuf> buffers_;

  // 等待节点驻留在申请协程内，队列通过钩子借用它的地址。
  struct Waiter {
    // 节点创建时就保存完整需求，排队期间无需再访问请求载荷。
    explicit Waiter(BufferPool &pool, uint32_t bufCount16MiB, uint32_t bufCount64MiB, AllocationType type)
        : allocation(pool, bufCount16MiB, bufCount64MiB),
          type(type) {}
    // 复制节点会使队列中的地址与被唤醒的对象脱节。
    Waiter(const Waiter &) = delete;
    // 排队期间也不能用另一个节点覆盖当前等待状态。
    Waiter &operator=(const Waiter &) = delete;

    // 获配和取消都用此信号唤醒协程，恢复后须先检查 cancelled 才能取走编号。
    folly::coro::Baton baton;
    // 排队时携带需求，成功唤醒前填好实际编号。
    Allocation allocation;
    // 决定挂入哪个队列以及能否使用更新预留区。
    AllocationType type;
    // 两队共用的入队顺序号，用于比较竞争共享空间的候选请求。
    uint64_t sequence{};
    // 只有取消回调成功摘链才置位，唤醒后据此区分完成原因。
    bool cancelled{};
    // 链接状态同时表示本节点是否仍可被取消回调取走。
    folly::SafeIntrusiveListHook hook;
  };

  // 两个分区和两条等待队列在同一临界区内完成检查与分配。
  struct State {
    // 一个分区同时管理未拆整块和已拆整块中的可用分片。
    struct Arena {
      // 固定整块总数，共享区的总数还充当两个分区的编号分界。
      uint32_t bufferCount_{};
      // 只统计已拆块里的空闲分片，未拆整块另行折算。
      uint32_t freeCount16MiB_{};
      // 键为全局整块编号，值的低四位中每个置位表示对应分片空闲。
      std::map<uint32_t, uint8_t> freeIndices16MiB_;
      // 空闲整块编号从尾部取放，拆分后要等四片归齐才重新入列。
      std::vector<uint32_t> freeIndices64MiB_;

      // 判断仅用本分区能否一次满足两种规格的需求。
      bool allocatable(const Allocation &allocation) const;
      // 调用前须确认容量充足，分配时优先保留大请求所需的整块。
      void allocate(Allocation &allocation);
      // 从本分区转交指定数量的整块编号给批次。
      void allocate64MiB(Allocation &allocation, uint32_t count);
      // 先发放现有空闲分片，不够时再拆新的整块。
      void allocate16MiB(Allocation &allocation, uint32_t count);
      // 归还一个全局分片编号，必要时合并回整块。
      void deallocate16MiB(uint32_t index);
    };

    // 两类申请都能使用低编号的共享整块。
    Arena shared_;
    // 高编号整块留给内部更新，普通申请不能占用。
    Arena update_;
    // 普通请求只考虑队首，后续小批次不可越过它。
    folly::CountedIntrusiveList<Waiter, &Waiter::hook> normalQueue_;
    // 更新队列允许跳过暂时装不下的请求寻找可满足者。
    folly::CountedIntrusiveList<Waiter, &Waiter::hook> updateQueue_;
    // 在锁内为两类新节点统一递增编号。
    uint64_t nextSequence_{};

    // 按请求类别检查当前空闲量，更新可合并两个分区计算。
    bool allocatable(const Allocation &allocation, AllocationType type) const;
    // 将可满足的请求落到具体分区，按需跨区取块。
    void allocate(Allocation &allocation, AllocationType type);
    // 记录到达次序后挂到对应队尾，节点仍由协程持有。
    void enqueue(Waiter &waiter);
    // 通过节点自身的钩子从所属队列摘除它。
    void erase(Waiter &waiter);
    // 每次至多分配并通知一个节点，返回值表示能否继续推进。
    bool allocateNext();
    // 在同一次持锁期间持续分配，直到没有可满足的候选者。
    void drain();
  };
  // 申请、取消和归还共用此锁，批内切片游标由调用方串行维护。
  folly::Synchronized<State, std::mutex> state_;
};

}  // namespace hf3fs::storage
