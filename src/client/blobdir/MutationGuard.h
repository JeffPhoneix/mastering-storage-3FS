#pragma once

#include <folly/logging/xlog.h>
#include <string_view>

#include "client/blobdir/BlobDirectory.h"
#include "fbs/storage/ChunkIdPrefix.h"

namespace hf3fs::blobdir::detail {

// 调用点指定数据块、名称索引或提交回执，校验时据此选择允许的键格式。
enum class MutationChunkKind { Data, Index, CommitMarker };

// 同时检查主类型和目录子类型，排除同样使用 Data 前缀的普通文件块。
inline bool hasBlobDirPrefix(std::string_view bytes, storage::ChunkIdPrefix type) {
  // 先确认两个前缀字节都存在，再按无符号值比较以免越界读取短键。
  return bytes.size() >= 2 && uint8_t(bytes[0]) == uint8_t(type) &&
         uint8_t(bytes[1]) == uint8_t(storage::DataChunkSubtype::BlobDir);
}

// Decode the inode independently of the id builders; do not infer the expected
// inode from another id in the same batch, since the entire batch could be wrong.
// 从待修改的键中独立还原目录号，与请求持有的目录 inode 核对。
inline bool hasExpectedInode(std::string_view bytes, meta::InodeId expectedInode) {
  // 两字节前缀后必须还有完整的八字节目录号。
  if (bytes.size() < 10) return false;
  // 从零开始累积，避免把类型字段算入目录号。
  uint64_t inode = 0;
  // 目录号按大端存放，每轮为下一个低位字节腾出八位。
  for (size_t i = 2; i < 10; ++i) inode = (inode << 8) | uint8_t(bytes[i]);
  // 即使整批键都指向同一个错误目录，也无法通过与请求目录的比较。
  return inode == expectedInode.u64();
}

// Validate at mutation boundaries, independently of the chunk-id builders. In
// particular, Data alone is insufficient: ordinary files share its first byte.
// 写入、补长、按名删除和清理回执时，按调用方指定的键种类和目录号核验目标。
inline Result<Void> validateMutationChunkId(const storage::ChunkId &id,
                                            MutationChunkKind kind,
                                            meta::InodeId expectedInode) {
  // 借用块键的二进制内容，内含零字节也要计入长度。
  const std::string_view bytes = id.data();
  // 默认拒绝，只有命中对应键格式才放行。
  bool valid = false;
  // 数据键不含名称长度，不能按索引键解读 UUID 的首字节。
  if (kind == MutationChunkKind::Data) {
    // 固定的 28 字节依次容纳前缀、目录号、代际 UUID 和两字节块号。
    valid = hasBlobDirPrefix(bytes, storage::ChunkIdPrefix::Data) && bytes.size() == BlobDirectory::kDataIdLength;
  // 名称索引和回执共用索引前缀，至少读到第十一字节才能区分。
  } else if (hasBlobDirPrefix(bytes, storage::ChunkIdPrefix::BlobDirIndex) && bytes.size() >= 11) {
    // 名称长度占一个无符号字节，零值专留给提交回执。
    const auto nameLength = uint8_t(bytes[10]);
    // 清理回执时不能接受同目录下的普通名称索引。
    if (kind == MutationChunkKind::CommitMarker) {
      // 零长度标记后应恰有十六字节 UUID，防止误删其他形状的键。
      valid = nameLength == 0 && bytes.size() == 27;
    // 普通索引必须带名称，回执不能作为可发布的名称使用。
    } else {
      // 先排除缺字节或附带多余后缀的键，再按目录命名规则检查全部名称字节。
      valid = nameLength != 0 && bytes.size() == 11 + size_t(nameLength) &&
              !BlobDirectory::validateName(bytes.substr(11)).hasError();
    }
  }
  // 格式不符直接拒绝，格式正确仍须确认键属于请求指定的目录。
  if (!valid || !hasExpectedInode(bytes, expectedInode)) {
    // 保留目标目录、实际块键和预期种类，便于定位构造或传参错误。
    auto message = fmt::format("refusing blob directory {} mutation of invalid chunk id {} (kind {})",
                               expectedInode,
                               id,
                               int(kind));
    XLOGF(CRITICAL, "{}", message);
    // 拒绝发送包含该键的操作，调用方仍可能另行清理此前写出的数据。
    return makeError(StatusCode::kInvalidArg, std::move(message));
  }
  // 数据键和回执中的 UUID 只检查所占字节数，此处没有传入会话 UUID 可供比对。
  return Void{};
}

// Only whole-directory prefixes (type/subtype/inode) and data-generation
// prefixes (plus UUID) may be swept. Checking just the first id would allow a
// range to escape into another directory or namespace. The exclusive endpoint
// may carry into the next inode/subtype for all-0xff suffixes, so validate the
// exact prefix successor instead of requiring the endpoint's prefix to match.
// 删除前验证整个左闭右开区间，限制整目录清扫和单代数据回收的边界。
inline Result<Void> validateMutationRange(const std::pair<storage::ChunkId, storage::ChunkId> &range,
                                          meta::InodeId expectedInode) {
  // 起点本身就是要清扫的公共前缀，不能取任意一个完整块键代替。
  const std::string_view begin = range.first.data();
  // 只有数据命名空间允许再用 UUID 限制到单代。
  const bool data = hasBlobDirPrefix(begin, storage::ChunkIdPrefix::Data);
  // 索引范围只能按目录清扫，名称和回执都在其内。
  const bool index = hasBlobDirPrefix(begin, storage::ChunkIdPrefix::BlobDirIndex);
  // 十字节限定整个目录，二十六字节则在数据目录号后再限定一个 UUID。
  if (((data || index) && begin.size() == 10) || (data && begin.size() == 26)) {
    // 只从起点核对目录号，右端须严格更大且等于前缀加一，UUID 全为 0xff 时进位可改变目录号。
    if (hasExpectedInode(begin, expectedInode) && range.first < range.second &&
        range.second == range.first.incrementedAsBigEndian()) {
      // 两端均匹配后才允许调用方在选定的链上按此前缀删除。
      return Void{};
    }
  }
  // 记录完整区间，才能分辨是起点越界还是排他终点算错。
  auto message = fmt::format("refusing blob directory {} mutation of invalid range [{}, {})",
                             expectedInode,
                             range.first,
                             range.second);
  XLOGF(CRITICAL, "{}", message);
  // 返回参数错误，阻止清扫进入相邻目录或其他命名空间。
  return makeError(StatusCode::kInvalidArg, std::move(message));
}

}  // namespace hf3fs::blobdir::detail
