#pragma once

// Internal helpers shared by the blob read paths (CRRead.cc, ECRead.cc and FastRead.cc).
// Not part of the blob client public interface.

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <fmt/core.h>
#include <folly/logging/xlog.h>
#include <map>
#include <set>
#include <vector>

#include "client/storage/blob/Blob.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/mgmtd/RoutingInfo.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client::blob {

// 快速读兼认客户端缺块和存储端缺少块元数据，readCR 的整组检查只放行前者。
inline bool isChunkNotFound(const Status &status) {
  // 只匹配这两个错误码，链暂不可用等故障不能据此判为对象消失。
  return status.code() == StorageClientCode::kChunkNotFound || status.code() == StorageCode::kChunkMetadataNotFound;
}

// 允许调用者直接检查带值或错误的读取结果。
template <typename T>
bool isChunkNotFound(const Result<T> &result) {
  // 先确认结果失败才访问错误字段，成功读到零字节不算缺块。
  return !result && isChunkNotFound(result.error());
}

// 用左闭右开的字节区间描述对象范围或单个分片内的范围。
struct IORange {
  // 起点相对于当前坐标系，拆片后需减去分片在对象中的起点。
  uint32_t offset;
  // 区间包含的字节数，为零时表示没有待处理数据。
  uint32_t length;

  // 默认空区间可表示没有覆盖写入。
  IORange()
      : IORange(0, 0) {}

  // 以起点和字节数构造区间，第二个参数不表示结束位置。
  IORange(uint32_t offset, uint32_t length)
      : offset(offset),
        length(length) {}

  // 仅按长度判断是否有数据，起点为零也是有效位置。
  operator bool() const { return length != 0; }

  // 求两个同坐标区间共同覆盖的字节，用于逐片裁剪请求。
  IORange intersect(const IORange &other) const {
    // 任一侧为空就没有可读交集。
    if (!*this || !other) return IORange(0, 0);
    // 交集从两个起点中较晚的位置开始。
    auto offset = std::max(this->offset, other.offset);
    // 取较早的排他终点，防止跨过任一侧的边界。
    auto end = std::min(this->offset + this->length, other.offset + other.length);
    // 分离时直接返回空区间以免无符号减法回绕，相接时长度为零。
    return end >= offset ? IORange(offset, end - offset) : IORange(0, 0);
  }

  // 返回覆盖两个区间的最小连续范围，中间的空隙也会计入长度。
  IORange merge(const IORange &other) const {
    // 当前区间为空时不让默认零起点扩大另一段。
    if (!*this) return other;
    // 合并直接读和辅助读时，空段也不改变已有范围。
    if (!other) return *this;
    // 合并缓冲区从最早需要容纳的字节开始。
    auto offset = std::min(this->offset, other.offset);
    // 最远的排他终点决定所需连续容量。
    auto end = std::max(this->offset + this->length, other.offset + other.length);
    // 调试时检查终点没有落在起点之前。
    assert(end >= offset);
    // 用两端差值还原连续范围的字节数。
    return IORange(offset, end - offset);
  }

  // 就地归并同一坐标系内重叠或首尾相接的区间，保留真正的间隔。
  static void merge(std::vector<IORange> &ranges) {
    // 无区间时不能取首项初始化结果。
    if (ranges.empty()) return;

    // 先按位置排序，使后续每项只需与已合并的末段比较。
    std::sort(ranges.begin(), ranges.end(), [](auto &first, auto &second) -> bool {
      // 同起点时先放短段，后续长段可向右扩展它。
      return first.offset < second.offset || (first.offset == second.offset && first.length < second.length);
    });

    // 用最早区间作为首段，循环中它与自身合并不会扩大范围。
    std::vector<IORange> mergedRanges = {ranges.front()};
    // 依次判断下一段能否接入当前连续读取范围。
    for (auto &range : ranges) {
      // 只借用末项到本轮结束，追加新区间可能改变向量地址。
      auto &m = mergedRanges.back();
      // 起点等于当前终点也能合为一次连续读取。
      if (range.offset <= m.offset + m.length) {
        // 扩展末段，避免直接读和解码辅助读重复请求相同字节。
        m = m.merge(range);
      } else {
        // 两段之间存在空隙，另起一个子读区间。
        mergedRanges.push_back(range);
      }
    }

    // 用合并后的有序列表替换调用者的原始计划。
    ranges = std::move(mergedRanges);
  }

  // 检查一个非空子区间能否完全落在当前范围内。
  bool contains(const IORange &other) const {
    // 同时比较两端，部分相交不足以直接复用缓冲区。
    return *this && other && offset <= other.offset && (offset + length) >= (other.offset + other.length);
  }

  // 按字节粒度向外对齐，BlobMeta::getErasureCode 当前要求粒度为 1，区间保持原样。
  IORange align(uint32_t align) const {
    // 起点向下取整，可能额外读入请求之前的字节。
    auto alignedStart = ALIGN_LOWER(offset, align);
    // 终点向上取整后再减新起点，得到扩展后的长度。
    return IORange(alignedStart, ALIGN_UPPER(offset + length, align) - alignedStart);
  }

  // 相等要求起点与长度都相同，即使两个区间都为空也比较起点。
  bool operator==(const IORange &other) const { return offset == other.offset && length == other.length; }

  // 诊断输出按起点和长度展示范围，方便对照分片请求。
  std::string describe() const { return fmt::format("IORange({}, {})", offset, length); }
};

// 快速读据此决定是否回退，事务读据此排除无法直读的片并选择解码来源。
inline bool checkChainAvailable(const flat::RoutingInfo &routingInfo,
                                ChainId chainId,
                                const std::set<flat::ChainId> &injectErrorChain) {
  // 按链号查找目标集合，路由中可能尚无该链。
  auto chain = routingInfo.getChain(chainId);
  // 链存在、至少一个目标公开服务且未被注入故障才可选，实际提交仍可能失败。
  return chain &&
         std::any_of(chain->targets.begin(),
                     chain->targets.end(),
                     [](auto t) { return t.publicState == flat::PublicTargetState::SERVING; }) &&
         !injectErrorChain.contains(chainId);
}

// 汇集一次纠删读的输入和派生布局，供拆片、选源及回填共用。
struct ECRead {
  // 对象所在的原始链号，用于定位对象和报告重建错误。
  flat::ChainId chainId;
  // reference: owned by the caller of readEC, alive for the whole read
  // 借用调用者的对象编号，生成各分片共用的块号。
  const ChunkId &blobId;
  // 借用本轮元数据，分片标记和整对象校验都以此为准。
  const BlobMeta &blobMeta;
  // 待读的全局区间，显式修复时也可定位到校验分片。
  IORange readRange;
  // 覆盖区不计入要保留的旧数据，但其中的字节仍可能参与其他缺片的解码。
  IORange overwriteRange;
  // 读区和覆盖区的连续包围范围，其起点对应输出缓冲区首字节。
  IORange dataRange;

  // 仅对本次选源生效的模拟不可用链，不修改共享路由。
  std::set<flat::ChainId> injectErrorChain;

  // computed once per read and reused by all helpers below
  // 缓存编码器借用指针、解码对齐粒度和每片字节数。
  BlobMeta::ErasureCode ec;
  // 下标是分片号，值是按元数据布局还原的实际存储链号。
  std::vector<flat::ChainId> ecChains;
};

// Split the read range into per-fragment ranges (fragment-local offsets), punching out the
// overwrite range if any. Without an overwrite range every fragment gets a single range.
// 按分片号输出须保留的旧数据区间，偏移统一换算到片内。
inline Result<Void> getECRanges(const ECRead &ecRead, std::map<uint32_t, std::vector<IORange>> &ecRanges) {
  // 复用已解析的固定片长，避免每片重复解析编码参数。
  const auto &ec = ecRead.ec;

  // 遍历数据片和校验片，显式修复请求也能定位后者。
  for (uint32_t fragmentIdx = 0; fragmentIdx < ecRead.blobMeta.totalFragments(); fragmentIdx++) {
    // 先用全局坐标表示当前整片，便于与输入区间求交。
    auto fragmentRange = IORange(fragmentIdx * ec.fragmentLength, ec.fragmentLength);
    // 将逻辑读裁到当前分片边界。
    auto readInFragment = ecRead.readRange.intersect(fragmentRange);
    // 只排除本次确实要读且将被覆盖的部分。
    auto overwrite = ecRead.overwriteRange.intersect(readInFragment);

    // 当前片与读取范围无交集时不产生任何子读。
    if (!readInFragment) continue;

    // 每片最多留下覆盖区之前和之后两段旧数据。
    std::vector<IORange> ranges;
    // 没有相交的覆盖区时只需一段连续读。
    if (!overwrite) {
      // 保留整个交集，稍后统一转换坐标。
      ranges = {readInFragment};
    } else {
      // 前段止于覆盖起点，覆盖恰从片内读起点开始时长度为零。
      auto part1 = IORange(readInFragment.offset, overwrite.offset - readInFragment.offset);
      // 后段从覆盖终点延伸到本片读取终点。
      auto part2 = IORange(overwrite.offset + overwrite.length,
                           (readInFragment.offset + readInFragment.length) - (overwrite.offset + overwrite.length));
      // 仅保留非空前段，避免发出零字节探测。
      if (part1) ranges.push_back(part1);
      // 非空后段按原字节顺序排在前段之后。
      if (part2) ranges.push_back(part2);
    }

    // 两段使用相同片基址，逐段转换成底层块偏移。
    for (auto &range : ranges) {
      // 减去前面所有分片占用的字节数。
      range.offset -= fragmentIdx * ec.fragmentLength;
    }
    // 完全被覆盖的片不产生直接读，选源时仍可用它恢复其他片。
    if (!ranges.empty()) {
      // 移交片内有序区间，映射按片号排序供后续顺序合并校验值。
      ecRanges[fragmentIdx] = std::move(ranges);
    }
  }

  // 即使全部旧数据都被覆盖，空计划也是有效结果。
  return Void{};
}

}  // namespace hf3fs::storage::client::blob
