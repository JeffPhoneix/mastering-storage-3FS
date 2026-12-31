#include "client/blob_kv/ReadRound.h"

#include <utility>

namespace hf3fs::blob_kv {

// 把本轮箱布局绑定到实际分配的内存，构造供批量派发的操作列表。
Result<ReadRound> ReadRound::create(std::span<const ReadPartPlan> parts,
                                    std::span<const ReadBinPlan> bins,
                                    std::vector<net::RDMABuf> scratchBuffers,
                                    std::vector<ReadRequestRuntime> &requests,
                                    GetResults &results) {
  // 每箱必须恰好对应一块缓冲区，否则无法按箱号解析地址。
  if (bins.size() != scratchBuffers.size()) [[unlikely]] {
    // 布局和分配数量不符属于内部错误，由执行方标记批次失败。
    return makeError(StatusCode::kFoundBug,
                     fmt::format("read round has {} bins but {} scratch buffers", bins.size(), scratchBuffers.size()));
  }

  // 用局部对象接管资源，后续校验失败时已接管的内存随之释放。
  ReadRound round;
  // 预留本轮全部缓冲区的位置，再逐块转交所有权。
  round.scratchBuffers_.reserve(scratchBuffers.size());
  // 按分配顺序包装注册内存，保持与本轮箱号一致。
  for (auto &buffer : scratchBuffers) {
    // 移入存储客户端使用的缓冲区对象，避免复制接收区。
    round.scratchBuffers_.emplace_back(std::move(buffer));
  }

  // 在过滤失败请求前估算本轮操作数上限。
  size_t totalSlots = 0;
  // 每个槽位最多产生一次物理读。
  for (const auto &bin : bins) totalSlots += bin.slots.size();
  // 操作和回查下标都按同一上限预留空间。
  round.ops_.reserve(totalSlots);
  round.partIndices_.reserve(totalSlots);

  // 箱号从本轮起点重新计数，直接索引本轮分配的缓冲区。
  for (size_t binIndex = 0; binIndex < bins.size(); ++binIndex) {
    // 同箱各片段共享注册内存，使用各自的字节偏移。
    for (const auto &slot : bins[binIndex].slots) {
      // 槽位引用整批物理计划，越界时无法确定读哪个块。
      if (slot.readIndex >= parts.size()) [[unlikely]] {
        // 拒绝派发已构造的部分操作，避免按错误映射提交。
        return makeError(StatusCode::kFoundBug,
                         fmt::format("read round part index {} exceeds part count {}", slot.readIndex, parts.size()));
      }
      // 取回排序后的片段，其中仍保存原逻辑请求号。
      const auto &part = parts[slot.readIndex];
      // 同一请求号必须既能访问输出状态又能记录错误。
      if (part.requestIndex >= requests.size() || part.requestIndex >= results.size()) [[unlikely]] {
        // 映射失效时交由上层统一报错，避免写错其他请求的结果。
        return makeError(StatusCode::kFoundBug,
                         fmt::format("read part request index {} exceeds runtime/results size {}/{}",
                                     part.requestIndex,
                                     requests.size(),
                                     results.size()));
      }
      // 前轮已失败的请求不再发读，原槽位留空，后续片段仍沿用装箱时的偏移。
      if (results[part.requestIndex].hasError()) continue;

      // 多个片段通过请求号共享同一份跨轮输出。
      auto &request = requests[part.requestIndex];
      // 首次需要时分配逻辑输出，已挂接的调用方内存可直接复用。
      request.ensureOutputBuffer();

      // 从本轮箱号确定接收数据的临时缓冲区。
      auto &scratch = round.scratchBuffers_[binIndex];
      // 先检查起点再用剩余容量比较长度，避免无符号减法下溢。
      if (slot.offsetInBuf > scratch.size() || part.length > scratch.size() - slot.offsetInBuf) [[unlikely]] {
        // 拒绝超出实际注册内存的槽位，局部轮次不会交给存储客户端。
        return makeError(StatusCode::kFoundBug,
                         fmt::format("read part range offset={} length={} exceeds scratch size {}",
                                     slot.offsetInBuf,
                                     part.length,
                                     scratch.size()));
      }

      // 只为真正入队的操作记录回查下标，保证两个数组逐项对应。
      round.partIndices_.push_back(slot.readIndex);
      // 这里仅生成读描述，实际完成状态由后续批量读回填。
      round.ops_.push_back(ChunkStore::ReadOpBuf{
          // 使用表和位置记录共同确定的数据块标识。
          .chunkId = part.dataChunkId,
          // 从块内交集起点读取，区别于输出中的逻辑偏移。
          .offset = part.chunkOffset,
          // 期望返回完整交集，短读由块存储层判为数据损坏。
          .length = part.length,
          // 接收地址定位到本箱为该片段预留的子区间。
          .data = scratch.data() + slot.offsetInBuf,
          // 同时传入所属缓冲区编号，供派发前校验地址范围。
          .ioBufIndex = binIndex,
          // 使用客户端按历史链表版本解析出的目标链。
          .chainId = part.chainId,
          // 未派发时该初值仍可能是成功，执行方须走 failAll，不能据此复制接收区。
          .result = Status::OK,
      });
    }
  }
  // 返回的轮次持有所有操作指针所依赖的接收内存。
  return round;
}

// 批量读未派发时只标记本轮涉及的请求，执行方仍会推进箱下标，不重派本轮。
size_t ReadRound::failAll(std::span<const ReadPartPlan> parts, const Status &status, GetResults &results) const {
  // 只遍历实际构造的操作对应的片段，跳过的槽位不重复计错。
  for (auto partIndex : partIndices_) {
    // 由全批片段下标反查结果数组中的原请求位置。
    const auto requestIndex = parts[partIndex].requestIndex;
    // 同一请求可能占多个槽位，已有错误时保留首次记录。
    if (!results[requestIndex].hasError()) {
      // 复制派发错误，使其他受影响的请求也能取得同一原因。
      results[requestIndex] = makeError(status);
    }
  }
  // 失败统计按操作计数，同一请求的多个片段分别计入。
  return ops_.size();
}

// 批量读返回后逐项消费结果，在临时内存释放前完成跨轮拼装。
std::vector<status_code_t> ReadRound::commit(std::span<const ReadPartPlan> parts,
                                             std::vector<ReadRequestRuntime> &requests,
                                             GetResults &results) {
  // 物理失败码单独收集，逻辑请求只保存其首个错误。
  std::vector<status_code_t> failures;
  // 操作按派发数组顺序检查，逻辑顺序由片段自身描述。
  for (size_t opIndex = 0; opIndex < ops_.size(); ++opIndex) {
    // 通过并行下标找回输出位置和校验槽位。
    const auto &part = parts[partIndices_[opIndex]];
    // 读取块存储层已回填的状态、数据地址和校验值。
    auto &op = ops_[opIndex];
    // 失败操作的临时字节不能写入逻辑输出。
    if (!op.result.isOK()) {
      // 先记录错误码，随后状态对象可能移入请求结果。
      failures.push_back(op.result.code());
      // 同一请求后续的失败只计入统计，后报的缺块不会覆盖首错来触发版本复查。
      if (!results[part.requestIndex].hasError()) {
        // 将首个物理错误交给逻辑请求的消费者。
        results[part.requestIndex] = makeError(std::move(op.result));
      }
      // 继续检查其他操作，使同轮其余请求仍能完成。
      continue;
    }
    // 首错之后跳过该请求的成功片段，之前已复制到调用方目标的字节不会撤销。
    if (!results[part.requestIndex].hasError()) {
      // 在本轮销毁前复制数据并按逻辑片号保存校验值。
      requests[part.requestIndex].commitPart(part, op.data, op.crc32c);
    }
  }
  // 调用方逐码计数，读取结果本身已写回请求及结果数组。
  return failures;
}

}  // namespace hf3fs::blob_kv
