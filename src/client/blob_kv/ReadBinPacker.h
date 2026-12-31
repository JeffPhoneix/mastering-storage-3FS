#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace hf3fs::blob_kv {

// 一个槽位把物理读与接收它的注册内存子区间对应起来。
/// Placement of one read within its bin's RDMA buffer.
struct ReadSlot {
  // 下标相对完整输入，前台读直接索引排序后的片段，维护读还需经本阶段的下标表换算。
  size_t readIndex;      // index into the input lengths span (caller may remap)
  // 相对本箱缓冲区起点的字节数，具体地址要等本轮分配后才能确定。
  uint32_t offsetInBuf;  // byte offset within the bin's buffer
};

// 每箱只描述一块缓冲区的布局，规划时无需占用注册内存。
/// One planned bin — one RDMA buffer's worth of reads.
struct ReadBinPlan {
  // 槽位按输入顺序排列，执行时逐个生成读操作。
  std::vector<ReadSlot> slots;
  // 累计预留字节数作为下一槽的偏移，维护端的零长度探测也会预留一字节。
  uint64_t usedBytes;
};

// 按输入次序只向当前箱追加完整片段，调用方可按实际取得的缓冲区数分轮执行。
/// Sequential first-fit packing of read lengths into bins of `bufCapacity`.
/// Same algorithm and invariant as PackEngine::planPack: bin boundaries depend
/// only on the input sequence — never on how many buffers are available — so
/// bins[k..) remains a valid plan after the first k bins are executed (suffix
/// reuse; see PackPlan in PackEngine.h).
///
/// Precondition: every length <= bufCapacity (caller rejects oversized reads).
inline std::vector<ReadBinPlan> planReadBins(std::span<const uint32_t> lengths, uint64_t bufCapacity) {
  // 已封箱的布局按执行顺序保存，后续轮次只需移动起始下标。
  std::vector<ReadBinPlan> bins;
  // 首个片段从缓冲区零偏移开始放置。
  ReadBinPlan current{.slots = {}, .usedBytes = 0};

  // 容量不足和输入结束时都通过此入口交出当前布局。
  auto sealCurrent = [&]() {
    // 空输入不产生需要申请缓冲区的空箱。
    if (!current.slots.empty()) {
      // 转移已排好的槽位，后续追加不会改变这批偏移。
      bins.push_back(std::move(current));
      // 下一箱的偏移从零开始，跨轮时可以复用前一轮归还的缓冲区。
      current = ReadBinPlan{.slots = {}, .usedBytes = 0};
    }
  };

  // 每项预留空间须能放入一箱，超容量时这里只会换箱，不会拆分或报错。
  for (size_t i = 0; i < lengths.size(); i++) {
    // 允许恰好填满，只有放不下整个片段时才换箱。
    if (current.usedBytes + lengths[i] > bufCapacity) {
      // 保留旧箱尾部空隙，当前片段完整落到新箱。
      sealCurrent();
    }
    // 先取累加前的偏移，使相邻槽位首尾相接。
    current.slots.push_back(ReadSlot{i, static_cast<uint32_t>(current.usedBytes)});
    // 推进可写位置供下一次容量判断使用。
    current.usedBytes += lengths[i];
  }
  // 最后一箱即使没有触发换箱也要交给执行端。
  sealCurrent();

  // 返回布局后，分配器可独立决定每轮执行多少箱。
  return bins;
}

}  // namespace hf3fs::blob_kv
