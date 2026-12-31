#pragma once

#include <liburing.h>
#include <vector>

#include "storage/aio/BatchReadJob.h"
#include "storage/store/StorageTargets.h"

namespace hf3fs::test {
struct AioStatusTestHelper;
}

namespace hf3fs::storage {

// 单个消费者独占的读进度，分别跟踪逻辑任务游标和物理段数量。
class IoStatus {
 public:
  // 经基类销毁时让具体后端释放其内核资源。
  virtual ~IoStatus() = default;

  // 切片游标已到末尾时，最后一笔任务仍可能有尚未准备的段。
  bool hasUnfinishedBatchReadJob() const { return iterator_ || pendingJob_ != nullptr; }

  // 工作器排空上个切片后复制新游标，批次仍归调用协程持有。
  void setAioReadJobIterator(AioReadJobIterator it) { iterator_ = it; }

  // 每个已准备段占一个名额，部分提交不会立即腾出容量。
  bool availableToSubmit() const { return inflight_ < maxEvents_; }

  // 返回尚未结算的段数，包含还在等待提交的段。
  uint32_t inflight() const { return inflight_; }

  // 在容量内推进游标，可直接完成无需磁盘的任务。
  virtual void collect() = 0;

  // 尝试提交已排好的段，若提交失败且没有已接收段，可在此直接结算。
  virtual void submit() = 0;

  // 按给定等待目标处理一轮完成事件，调用者负责循环排空。
  virtual void reap(uint32_t minCompleteIn) = 0;

 protected:
  // 指向切片中下一笔尚未取出的任务。
  AioReadJobIterator iterator_;
  // 借用已取出但尚未排完全部段的任务，空值表示可以取下一笔。
  AioReadJob *pendingJob_ = nullptr;
  // 当前任务下一段在 readSegments 中的零基下标。
  size_t nextSegment_ = 0;
  // 初始化时设置的每轮物理段容量。
  uint32_t maxEvents_ = 0;
  // 准备时递增，消费完成项或结算终止提交错误时扣除。
  uint32_t inflight_ = 0;
};

// 用 io_uring 的用户数据把乱序完成项关联到原始读段。
class IoUringStatus : public IoStatus {
 public:
  // 只关闭仍处于初始化成功状态的环。
  ~IoUringStatus() override;

  // 建立指定深度的环并为待提交段指针预留空间。
  Result<Void> init(uint32_t maxEvents);

  // 优先续排上轮未放完的任务，并同步处理无需提交的结果。
  void collect() override;

  // 推进待提交列表，区分部分接收、暂时无进展和终止失败。
  void submit() override;

  // 等待已接收的请求，读操作返回暂忙时重新准备对应段。
  void reap(uint32_t minCompleteIn) override;

 private:
  // 供状态测试检查部分提交和失败清理时的内部计数。
  friend struct hf3fs::test::AioStatusTestHelper;

  // 初次启动和提交失败后的重建共用此入口，返回底层建环结果。
  int openRing();
  // 将段计入在途集合，环可用时填充一条向量读请求。
  void prepareSegment(AioReadJob::ReadSegment &segment);
  // 按内核接收数量移除列表前缀，连续无进展时限制重试次数。
  void handleSubmitResult(int result);
  // 已接收段全部回收后才关闭坏环并逐段结算未提交部分。
  void finishFailedSubmission();

  // 当前任务独占提交队列和完成队列，无需跨线程锁定游标。
  struct io_uring ring_ {};
  // 标识能否使用及关闭当前环，关闭后由下一轮收集尝试重建。
  bool ringInitialized_ = false;
  // 非零时停止提交并保留错误供结算，清零后仍须检查环是否已重建。
  int submissionError_ = 0;
  // 连续无进展的提交次数，接收新段或取到完成项即清零，读段重排不受此上限约束。
  unsigned noProgressSubmits_ = 0;
  // 按提交顺序借用尚未被接收的段，实际存储位于各任务的段数组中。
  std::vector<AioReadJob::ReadSegment *> submittingSegments_;
};

}  // namespace hf3fs::storage
