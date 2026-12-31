#include "storage/worker/AllocateWorker.h"

#include <folly/synchronization/Baton.h>
#include <memory>

#include "common/utils/Duration.h"
#include "common/utils/Result.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "storage/service/Components.h"
#include "storage/store/ChunkEngine.h"

namespace hf3fs::storage {

// 为节点的空组维护和磁盘整理创建固定大小的执行池。
AllocateWorker::AllocateWorker(const Config &config, Components &components)
    : config_(config),
      components_(components),
      // 十二个线程中有两个运行长期循环，其余可执行按盘拆分的任务。
      executors_(std::make_pair(12u, 12u), std::make_shared<folly::NamedThreadFactory>("Allocate")) {}

// 让两条循环独立决定何时开始下一轮扫描。
Result<Void> AllocateWorker::start() {
  // 先提交顺序遍历引擎的空组维护任务。
  executors_.add([this] { loop(false); });
  // 整理循环另占一个线程，等待子任务时不阻塞补组循环。
  executors_.add([this] { loop(true); });
  // 标记两个捕获当前对象的任务均已交给线程池。
  started_ = true;
  // 启动结果不包含底层分配或迁移的结果。
  return Void{};
}

// 请求两个循环停止并等待仍借用组件的任务返回。
Result<Void> AllocateWorker::stopAndJoin() {
  // 先发布停止位，让未进入等待的循环也能看到退出请求。
  stopping_ = true;
  // 只唤醒一个等待者，另一个仍可通过定时等待退出。
  cond_.notify_one();
  // 启动过才等待两个退出计数，整理循环可能还在等待本批迁移。
  for (int i = 0; started_ && stopped_ != 2; ++i) {
    XLOGF_IF(INFO, i % 5 == 0, "Waiting for AllocateWorker@{}::loop stop...", fmt::ptr(this));
    // 每隔一百毫秒重查，等待期间不占用循环的互斥锁。
    std::this_thread::sleep_for(100_ms);
  }
  // 计数到齐后再等待线程真正返回，之后才能释放工作器。
  executors_.join();
  return Void{};
}

// 按模式调整空组或整理数据，有迁移进展时连续整理。
void AllocateWorker::loop(bool isCompact /* = false */) {
  // 首轮先等 100 毫秒，之后只有上一批计入了完成组才跳过等待。
  bool hasWork = false;
  // 每轮开头观察停机请求，已提交的整理批次会先完成。
  while (!stopping_) {
    // 分配分支不设置进展位，因此每次扫描前都会等待。
    if (!hasWork) {
      // 等待期间释放互斥锁，返回后重新持锁直至离开此分支。
      auto lock = std::unique_lock(mutex_);
      // 只有停止谓词成立才退出，普通超时继续扫描。
      if (cond_.wait_for(lock, 100_ms, [&] { return stopping_.load(); })) {
        break;
      }
    }
    // 清除上批进展，避免空引擎列表导致持续空转。
    hasWork = false;

    // 按本轮配置确定普通规格空组不足时的补充下限。
    auto minRemainGroups = config_.min_remain_groups();
    // 普通规格超出此库存才触发回收。
    auto maxRemainGroups = config_.max_remain_groups();
    // 大块规格独立控制预分配，零下限允许按需取组。
    auto minRemainUltraGroups = config_.min_remain_ultra_groups();
    // 大块释放后形成的空组仍受此上限约束。
    auto maxRemainUltraGroups = config_.max_remain_ultra_groups();
    // 引用节点维护的引擎列表，盘序同时用于查找设备标签。
    auto &engines = components_.storageTargets.engines();

    // 整理按磁盘和规格类别拆分，分配直接在当前线程执行。
    if (isCompact) {
      // 没有子任务就无人发出完成信号，跳过本轮等待。
      if (engines.empty()) {
        continue;
      }

      // 每盘两项任务，先计入全部份额以免早完成的任务提前唤醒主循环。
      std::atomic<uint32_t> remaining{static_cast<uint32_t>(engines.size() * 2)};
      // 多个线程只累加成功扫描且发生迁移的组数。
      std::atomic<size_t> totalFinished{0};
      // 本批共用一个完成信号，由最后扣减计数的任务发出。
      folly::Baton<> baton;

      // 普通规格按空闲槽字节数判断是否需要整理。
      const auto maxReservedBytes = config_.max_reserved_bytes();
      // 大块使用独立阈值，同批任务按值保存所选阈值。
      const auto maxReservedUltraBytes = config_.max_reserved_ultra_bytes();
      // 将厂商名和盘号一起交给整理指标，写入字节与完成组数分别统计。
      const auto &diskInfos = components_.storageTargets.diskInfos();
      // 每个盘号对应一个引擎，任务可跨盘并行。
      for (size_t diskIndex = 0; diskIndex < engines.size(); ++diskIndex) {
        // 每盘分别处理不超过和超过 4 MiB 的块规格。
        for (bool ultraGroup : {false, true}) {
          // 按本次任务覆盖的规格类别选择阈值。
          auto threshold = ultraGroup ? maxReservedUltraBytes : maxReservedBytes;
          // 固定循环变量的值，计数器和完成信号由外层等待维持生命周期。
          executors_.add([&, diskIndex, ultraGroup, threshold] {
            // 每档空闲字节超限时至多冻结编号最大的一个活动组，没有活动组就跳过。
            // 完整扫描且至少迁移一块才计一组，中途失败不会撤销已发布的迁移。
            auto finished = ChunkEngine::compactGroups(*engines[diskIndex],
                                                       threshold,
                                                       ultraGroup,
                                                       diskIndex,
                                                       diskInfos[diskIndex].manufacturer);
            // 仅有实际迁移进展时才需更新总数。
            if (finished > 0) {
              // 先累加再扣减剩余任务数，最后一个任务发信号时统计已齐。
              totalFinished.fetch_add(finished, std::memory_order_relaxed);
            }
            // 无论是否迁移都交还一个份额，只有读到旧值一的任务负责通知。
            if (remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
              // 等所有任务都已提交统计后再解除外层等待。
              baton.post();
            }
          });
        }
      }

      // 保留本轮栈上的共享状态，直到最后一个任务发出信号。
      baton.wait();
      // 整批计数为零就等 100 毫秒再选组，即使失败的扫描已经写过数据。
      hasWork = totalFinished.load(std::memory_order_relaxed) > 0;
    } else {
      // 依次维护各盘，单个规格出错由引擎结束该规格的批次。
      for (auto &engine : engines) {
        // 在两盘之间响应停机，已开始的一对调用仍会执行完。
        if (stopping_) {
          break;
        }
        // 每档最多调整 128 次，引擎读到禁止扩容时将补组下限降为零，仍可回收。
        engine->allocate_groups(minRemainGroups, maxRemainGroups, 128);
        // 大块每档最多调整 32 次，入口重新读取扩容许可，可能与普通档看到的值不同。
        engine->allocate_ultra_groups(minRemainUltraGroups, maxRemainUltraGroups, 32);
      }
    }
  }

  XLOGF(INFO, "AllocateWorker@{}::loop(isCompact={}) stopped", fmt::ptr(this), isCompact);
  // 每条循环仅在退出时递增一次，子任务不参与这个计数。
  ++stopped_;
}

}  // namespace hf3fs::storage
