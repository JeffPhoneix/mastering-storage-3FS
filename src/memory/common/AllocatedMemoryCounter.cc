#include "AllocatedMemoryCounter.h"

#include <algorithm>
#include <climits>
#include <cstddef>
#include <folly/system/ThreadName.h>

#include "common/monitor/Recorder.h"

namespace hf3fs::memory {

// 内存指标使用独立的线程局部标签类型，其采集特化保留不活跃的子记录器。
using AllocatedMemoryCountRecorder = monitor::CountRecorderWithTLSTag<monitor::AllocatedMemoryCounterTag>;

// 各桶只累计已提交的分配与释放之差，无头模式下 used_bytes 只累加分配量。
static AllocatedMemoryCountRecorder *used_bytes[AllocatedMemoryCounter::kMaxNumBuckets];
// 汇总各线程提交的分配字节数，采集时清零。
static AllocatedMemoryCountRecorder *allocated_bytes[AllocatedMemoryCounter::kMaxNumBuckets];
// 单独统计各桶的释放流量，避免分配与释放抵消后看不出活动量。
static AllocatedMemoryCountRecorder *deallocated_bytes[AllocatedMemoryCounter::kMaxNumBuckets];
// 按桶和线程名统计本周期提交的分配量，可能包含此前周期积攒的字节。
static AllocatedMemoryCountRecorder *thread_allocated_bytes[AllocatedMemoryCounter::kMaxNumBuckets];
// 按执行释放的线程名统计本周期释放量。
static AllocatedMemoryCountRecorder *thread_deallocated_bytes[AllocatedMemoryCounter::kMaxNumBuckets];
// 保留按线程名累计的分配样本，采集不清零。
static AllocatedMemoryCountRecorder *thread_accum_allocated_bytes[AllocatedMemoryCounter::kMaxNumBuckets];
// 保留按线程名累计的释放样本，可与同名分配指标分别查看。
static AllocatedMemoryCountRecorder *thread_accum_deallocated_bytes[AllocatedMemoryCounter::kMaxNumBuckets];

// 首次交换为真者负责创建记录器，该标志之后不再复位。
static std::atomic<bool> gInitializing = false;
// 直到所有桶都建好才置位，其他线程未必等待这个完成标志。
static std::atomic<bool> gInitialzed = false;
// 应用退出时置位，使之后的上报检查避开监控对象。
static std::atomic<bool> gShutdown = false;
// 每个线程独立累计分配与释放字节数之和，默认满 100 MiB 提交一次。
static ssize_t gMemoryMetricReportInterval = 100_MB;
// 默认只报各桶的汇总值，开启后额外按线程名拆分。
static bool gThreadCounterEnabled = false;

// 在创建共享记录器前读取一次计数策略，配置无效时沿用原值。
void AllocatedMemoryCounter::initFromEnvVars() {
  // If environment variable is not defined, return the default value.
  // 此变量的单位是字节，控制累计多少内存活动后提交一批样本。
  const char *reportIntervalStr = std::getenv("MEMORY_METRIC_REPORT_INTERVAL");

  // 未设置或空字符串都保留默认阈值。
  if (reportIntervalStr != nullptr && reportIntervalStr[0] != '\0') {
    // 先解析到临时有符号值，避免直接覆盖可用阈值。
    ssize_t reportInterval = 0;
    // 只检查能否读出一个十进制整数，没有验证后续字符是否耗尽。
    int result = sscanf(reportIntervalStr, "%zd", &reportInterval);
    // 未读到整数或数值非正时只报错，仍继续初始化。
    if (result != 1 || reportInterval <= 0) {
      fprintf(stderr, "Invalid value: MEMORY_METRIC_REPORT_INTERVAL=\"%s\"\n", reportIntervalStr);
    } else {
      // 通过正值检查后才替换全进程共用的字节阈值。
      gMemoryMetricReportInterval = reportInterval;
    }
  }

#ifndef NDEBUG
  fprintf(stderr, "Set memory metric report interval to every %zd bytes\n", gMemoryMetricReportInterval);
#endif

  // 线程明细开关与字节阈值分别读取，阈值无效也能开启明细。
  const char *threadCounterEnabledStr = std::getenv("MEMORY_METRIC_THREAD_COUNTER");

  // 此处按非空判断，即使字符串为 0 也会开启线程明细。
  if (threadCounterEnabledStr != nullptr && threadCounterEnabledStr[0] != '\0') {
    // 后续达到阈值的批次还会写入带线程名的记录器。
    gThreadCounterEnabled = true;
  }

#ifndef NDEBUG
  fprintf(stderr, "Enable per-thread memory counter: %s\n", gThreadCounterEnabled ? "yes" : "no");
#endif
}

// 为每个桶建立七类记录器，线程开关只控制后续写入。
void AllocatedMemoryCounter::initBucketTagSets() {
  // 从总量桶开始逐个建立记录器，所有数组用相同下标表示同一组大小。
  for (size_t bucketIndex = 0; bucketIndex < AllocatedMemoryCounter::kMaxNumBuckets; bucketIndex++) {
    // 零号桶用 Total 标识，其余桶由位宽换算出字节标签。
    std::string bucketTag =
        bucketIndex == 0 ? "Total" : fmt::format("{}B", AllocatedMemoryCounter::calcBucketSize(bucketIndex));
    // 将桶名放入 instance 维度，线程明细还会合并 thread 维度。
    auto bucketTagSet = monitor::instanceTagSet(bucketTag);
    // 净变化需要跨周期保留，采集时只读取当前累计值。
    used_bytes[bucketIndex] =
        new AllocatedMemoryCountRecorder("memory_allocator.used_bytes", bucketTagSet, false /*reset*/);
    // 分配流量采用采集后清零的记录器，下一周期重新累计。
    allocated_bytes[bucketIndex] =
        new AllocatedMemoryCountRecorder("memory_allocator.allocated_bytes", bucketTagSet, true /*reset*/);
    // 释放流量也按采集周期统计，写入时保持正数。
    deallocated_bytes[bucketIndex] =
        new AllocatedMemoryCountRecorder("memory_allocator.deallocated_bytes", bucketTagSet, true /*reset*/);
    // 线程分配明细按周期清零，具体线程名在提交样本时提供。
    thread_allocated_bytes[bucketIndex] =
        new AllocatedMemoryCountRecorder("memory_allocator.thread_allocated_bytes", bucketTagSet, true /*reset*/);
    // 线程释放明细与分配明细分开，允许块由另一线程归还。
    thread_deallocated_bytes[bucketIndex] =
        new AllocatedMemoryCountRecorder("memory_allocator.thread_deallocated_bytes", bucketTagSet, true /*reset*/);
    // 同一份线程分配样本还要写入不随采集清零的累计序列。
    thread_accum_allocated_bytes[bucketIndex] =
        new AllocatedMemoryCountRecorder("memory_allocator.thread_accum_allocated_bytes",
                                         bucketTagSet,
                                         false /*reset*/);
    // 累计释放序列保留历次达标批次的释放总量。
    thread_accum_deallocated_bytes[bucketIndex] =
        new AllocatedMemoryCountRecorder("memory_allocator.thread_accum_deallocated_bytes",
                                         bucketTagSet,
                                         false /*reset*/);
  }

#ifndef NDEBUG
  fprintf(stderr, "Allocated memory counter initialized (%zu buckets)\n", AllocatedMemoryCounter::kMaxNumBuckets);
#endif
}

// 构造线程局部对象时取一次名称，之后改名不会刷新该标签。
void AllocatedMemoryCounter::initThreadTagSet() {
  // 无法获取线程名时使用统一的占位名称。
  std::string_view threadName = "(null)";
  // 从当前执行分配或释放的线程读取可选名称。
  auto currentThreadName = folly::getCurrentThreadName();
  // 只有取得名称才覆盖占位值，视图暂借局部对象中的字符串。
  if (currentThreadName) threadName = *currentThreadName;
  // 标签构造会复制名称，离开本函数后无需保留原字符串。
  threadTagSet_ = monitor::threadTagSet(threadName);
}

// 通过原子交换选出唯一的初始化执行者，其余调用者不会等待建桶完成。
void AllocatedMemoryCounter::initialize() {
  // 进程已停报或全部桶已就绪时无须再次竞争。
  if (gShutdown || gInitialzed) return;

  // 交换取回旧值，只有首次调用能看到此前尚未开始初始化。
  bool initializing = gInitializing.exchange(true);

  // 其他线程可在建桶期间返回并完成本地构造，若此时触发上报，可能访问尚未填好的桶。
  if (!initializing) {
    // 由取得资格的线程确定全局阈值与线程明细策略。
    initFromEnvVars();
    // 先填充各桶指针，再标记共享记录器已就绪。
    initBucketTagSets();
    // 发布建桶完成状态，供后续进入 initialize 的调用者检查。
    gInitialzed = true;
  }
}

// 让后续检查跳过上报，不等待已通过检查的线程，也不补交各线程余量。
void AllocatedMemoryCounter::shutdown() { gShutdown = true; }

// 线程首次使用计数器时先禁止上报，避免构造标签期间的分配触发递归提交。
AllocatedMemoryCounter::AllocatedMemoryCounter()
    // 本线程尚未准备好供样本使用的标签。
    : initialized_(false),
      // 当前没有正在执行的上报，后续由 tryReport 成对设置和清除。
      reporting_(false) {
  // 尝试建立进程共享的计数设施，已有其他初始化者时直接返回。
  initialize();
  // 为本线程单独生成标签，即使未开启线程明细也会执行。
  initThreadTagSet();
  // 此标志只表示本地构造完成，不能据此判定全局建桶已完成。
  initialized_ = true;
}

// 析构时请求提交最后一批，仍受重入、初始化和停报检查约束。
AllocatedMemoryCounter::~AllocatedMemoryCounter() { tryReport(true /*force*/); }

// 达到字节阈值或析构强制提交时，把线程本地各桶的增量交给监控记录器。
void AllocatedMemoryCounter::tryReport(bool force) {
  // disable reporting during shutdown and initialization to avoid using the destroyed or uninitialized tag sets
  // 重入、本地未就绪或已停报时保留当前计数直接返回，这里没有检查全局建桶完成标志。
  if (reporting_ || !initialized_ || gShutdown) return;

  // 写样本可能触发新的内存分配，先阻止该线程嵌套执行提交循环。
  reporting_ = true;

  // 只取零号桶判断分配总量，避免把大小桶中的同一笔申请再算一次。
  ssize_t totalAllocated = allocatedMemory_[0];
  // 释放总量也从零号桶取，保留与分配相同的正值口径。
  ssize_t totalDeallocated = deallocatedMemory_[0];
  // 按两个方向的流量之和触发，即使净占用不变也可能达标。
  bool reportMemUsage = totalAllocated + totalDeallocated >= gMemoryMetricReportInterval;

  // 析构时即使流量不足也提交普通指标，正常调用则继续积攒。
  if (force || reportMemUsage) {
    // 写总量样本时若又发生分配，新字节可随本批大小桶提交，却要留到下次才有机会提交总量。
    for (size_t bucketIndex = 0; bucketIndex < kMaxNumBuckets; bucketIndex++) {
      // 暂存本桶分配量，清零后仍需同时写入多个指标。
      ssize_t allocated = allocatedMemory_[bucketIndex];
      // 保存释放量以便分别计算净变化和释放流量。
      ssize_t deallocated = deallocatedMemory_[bucketIndex];
      // 释放多于分配时允许负增量，跨线程释放也能冲减进程累计值。
      ssize_t changed = allocated - deallocated;
      // first clear the (de)allocated memory
      // 写样本前先清空本桶，重入产生的新分配不会被本轮事后抹掉。
      allocatedMemory_[bucketIndex] = 0;
      // 同样保留写样本期间新记入本桶的释放量。
      deallocatedMemory_[bucketIndex] = 0;
      // then report metrics
      // 净变化为零时跳过占用指标，两个方向的流量仍分别处理。
      if (changed) {
        // 先累加到记录器的线程局部计数，collect 汇总各线程后只为非零结果生成样本。
        used_bytes[bucketIndex]->addSample(changed);
      }
      // 本桶有分配才需要写分配流量及可选明细。
      if (allocated) {
        // 将本批分配字节数交给按周期清零的桶记录器。
        allocated_bytes[bucketIndex]->addSample(allocated);
        // 必须开启明细且本批总流量达标，单靠析构强制提交不会补报小批次的线程数据。
        if (gThreadCounterEnabled && reportMemUsage) {
          // 按线程名更新本周期分配量，带标签调用会查找或创建子记录器。
          thread_allocated_bytes[bucketIndex]->addSample(allocated, threadTagSet_);
          // 把相同增量加入跨周期保留的线程分配总量。
          thread_accum_allocated_bytes[bucketIndex]->addSample(allocated, threadTagSet_);
        }
      }
      // 即使本桶没有分配，也要独立处理非零释放量。
      if (deallocated) {
        // 释放流量按正值写入，只有占用指标使用负增量。
        deallocated_bytes[bucketIndex]->addSample(deallocated);
        // 释放明细沿用整批流量判断，不要求本桶释放量单独达到阈值。
        if (gThreadCounterEnabled && reportMemUsage) {
          // 将释放字节数计入执行归还操作的线程名下。
          thread_deallocated_bytes[bucketIndex]->addSample(deallocated, threadTagSet_);
          // 同步累计该线程名历次达标批次的释放量。
          thread_accum_deallocated_bytes[bucketIndex]->addSample(deallocated, threadTagSet_);
        }
      }
    }
  }

  // 无论本次是否达标都解除重入保护，让下次内存活动重新检查阈值。
  reporting_ = false;
}

}  // namespace hf3fs::memory
