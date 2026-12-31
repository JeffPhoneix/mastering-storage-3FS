#include "client/storage/blob/ECEncode.h"

#include <cstring>
#include <folly/logging/xlog.h>

#include "common/utils/StatusCode.h"
#include "erasure_coding/IsalErasureCodeHelper.h"

namespace hf3fs::storage::client::blob {

// 按等长切片组织 ISA-L 的输入输出，直接在调用方提供的内存中生成校验片。
Result<std::vector<std::pair<net::RDMABuf, ChecksumInfo>>> encodeFragments(const EncodingArgs &args,
                                                                           uint64_t length,
                                                                           net::RDMABuf &buffer,
                                                                           std::vector<net::RDMABuf> parityBufs,
                                                                           ChecksumType checksumType) {
  // 只有范德蒙德和柯西两种 ISA-L RS 编码能在此处直接生成校验片。
  if (!erasure_coding::IsalErasureCodeHelper::supports(args.encodingType)) [[unlikely]] {
    // 该共享入口不替调用方切换编码后端。
    return makeError(StorageClientCode::kInvalidArg,
                     fmt::format("unsupported encoding for ISA-L encode, args {}", args));
  }
  // 数据片数决定除数，校验片数决定输出数，两者都必须非零。
  if (!args.dataFragments || !args.parityFragments) [[unlikely]] {
    return makeError(StorageClientCode::kInvalidArg, fmt::format("invalid encoding args {}", args));
  }
  // 地址表以前 k 项为输入、后 m 项为输出。
  uint32_t k = args.dataFragments;
  uint32_t m = args.parityFragments;
  // 只取前 m 个缓冲区，数量不足时在改动数据前返回。
  if (parityBufs.size() < m) {
    return makeError(StatusCode::kInvalidArg, "no enough parity buffers");
  }
  // 原文字节数除以 k 后向上取整，所有片使用同一字节数。
  uint32_t fragmentLength = erasure_coding::IsalErasureCodeHelper::calcBlockSize(length, k);
  // 先扩为 64 位再计算补齐后的数据区总大小。
  uint64_t dataSize = static_cast<uint64_t>(fragmentLength) * k;
  // 若切片总量反而放不下原文，继续补零会使长度下溢。
  XLOGF_IF(FATAL, dataSize < length, "BUG");

  // data: buffer[0, k * fragmentLength), zero-padded past `length` before ISA-L reads the
  // fragments; the fragment checksums (and Blob's verifyFragmentChecksums) cover the padding.
  // 调用方必须提供可写的完整数据区，包括原文末尾的填充空间。
  if (!buffer || buffer.size() < dataSize) {
    return makeError(StatusCode::kInvalidArg, "no enough buffer");
  }
  // 把尾部空隙清零，让编码和逐片校验读取相同的确定字节。
  memset(buffer.ptr() + length, 0, dataSize - length);

  // 返回容器持有各片的共享内存视图和稍后填入的校验和。
  std::vector<std::pair<net::RDMABuf, ChecksumInfo>> fragments;
  // 原始地址仅供本次同步编码借用，内存由视图保持有效。
  std::vector<uint8_t *> fragmentPtrs;
  // 两张表共用片号，先确定各片的有效范围，再从最终视图取地址。
  fragments.reserve(k + m);
  fragmentPtrs.reserve(k + m);
  // 按原文顺序取出每一片，保持片号与逻辑偏移的对应关系。
  for (uint32_t i = 0; i < k; i++) {
    // 偏移按完整片长递增，切片共享原缓冲区的底层存储。
    auto fragmentBuf = buffer.subrange(static_cast<uint64_t>(i) * fragmentLength, fragmentLength);
    // 总容量已经核过，此时切片失败表示布局计算存在错误。
    XLOGF_IF(FATAL, !fragmentBuf, "BUG");
    // 先保存视图，待所有输出生成后再统一计算校验和。
    fragments.emplace_back(std::move(fragmentBuf), ChecksumInfo{});
  }
  // 依次接管校验区，使第 i 个输出位于结果的第 k+i 项。
  for (uint32_t i = 0; i < m; i++) {
    // 直接调整传入容器中的视图，避免复制片内容。
    auto &parityBuf = parityBufs[i];
    // 执行到这里数据区已补零，单个校验区无效或过小会触发致命检查。
    XLOGF_IF(FATAL, !parityBuf || parityBuf.size() < fragmentLength, "BUG");
    // 池分配的实际容量可能大于片长，不能把多出的字节交给后续写请求。
    if (parityBuf.size() != fragmentLength) [[unlikely]] {
      // e.g. a DMA pool buffer rounded up: the fragment (and its checksum) is fragmentLength
      // 缩短视图仍保留原分配的引用。
      parityBuf = parityBuf.subrange(0, fragmentLength);
    }
    // 这里只移交视图，Blob 从 DMA 池取得的校验区还要由 encodeWrite 持有分配凭据。
    fragments.emplace_back(std::move(parityBuf), ChecksumInfo{});
  }
  // 按最终片序提取地址，确保输入和输出的分界恰在下标 k。
  for (auto &fragment : fragments) {
    // 取出视图起点，兼容分散在多块内存中的校验片。
    fragmentPtrs.push_back(fragment.first.ptr());
  }

  // ISA-L 按算法、k 和 m 复用编码表，wordSize 不参与查找。
  auto helper = erasure_coding::IsalErasureCodeHelper::getOrCreate(args);
  // 建表失败时原文尾部已经补零，尚未产生可写出的校验片。
  if (!helper) {
    XLOGF(ERR, "Failed to create ISA-L helper, args {}, error {}", args, helper.error());
    // 原样返回建表错误，已选定 ISA-L 的 Blob 不会再换用另一后端编码。
    RETURN_ERROR(helper);
  }
  // ISA-L reads the data fragments and writes the parity fragments in place.
  // 前 k 个地址只读，从下标 k 起接收 m 片输出，空片由助手直接跳过。
  auto result = (*helper)->encode(fragmentLength, fragmentPtrs.data(), fragmentPtrs.data() + k);
  // 编码未成功就不能为输出生成有效校验和。
  if (!result) {
    XLOGF(ERR, "Failed to encode ErasureCode, args {}, error {}", args, result.error());
    // 让调用方丢弃本轮片集合，避免写出未完成的校验片。
    RETURN_ERROR(result);
  }

  // 对数据和校验两类分片逐一计算写请求所需的校验信息。
  for (auto &[fragmentBuf, checksum] : fragments) {
    // 每次覆盖整片字节，包括数据末尾的零填充。
    checksum = ChecksumInfo::create(checksumType, fragmentBuf.ptr(), fragmentLength);
  }
  // 返回仍引用调用方内存的片集合，网络写入由上层发起。
  return fragments;
}

// 在连续缓冲区内定位校验区，只划分视图，不执行编码。
Result<std::vector<net::RDMABuf>> tailParityBufs(const EncodingArgs &args,
                                                 uint64_t length,
                                                 const net::RDMABuf &buffer) {
  // 两类片数均须为正，才能确定有效的数据区和校验区。
  if (!args.dataFragments || !args.parityFragments) [[unlikely]] {
    return makeError(StorageClientCode::kInvalidArg, fmt::format("invalid encoding args {}", args));
  }
  // k 决定片长，m 决定尾部要预留多少片。
  uint32_t k = args.dataFragments;
  uint32_t m = args.parityFragments;
  // 使用与编码入口一致的向上取整规则，避免校验片覆盖填充区。
  uint32_t fragmentLength = erasure_coding::IsalErasureCodeHelper::calcBlockSize(length, k);
  // 例如 10 字节分成 4 个数据片时每片 3 字节，校验区从偏移 12 开始。
  uint64_t dataSize = static_cast<uint64_t>(fragmentLength) * k;
  // 一次核对全部片所需空间，容量不足时不返回部分视图。
  if (!buffer || buffer.size() < dataSize + static_cast<uint64_t>(fragmentLength) * m) {
    return makeError(StatusCode::kInvalidArg, "no enough buffer");
  }

  // 每个元素共享原缓冲区，彼此占用不同的字节范围。
  std::vector<net::RDMABuf> parityBufs;
  // 只为校验片保留槽位，数据片由编码入口切出。
  parityBufs.reserve(m);
  // 从校验区起点按片长依次向后划分。
  for (uint32_t i = 0; i < m; i++) {
    // 第 i 片跳过完整的数据区和前 i 个校验片。
    parityBufs.push_back(buffer.subrange(dataSize + static_cast<uint64_t>(i) * fragmentLength, fragmentLength));
  }
  // 返回未填充的输出区，内容要等编码成功后才能使用。
  return parityBufs;
}

}  // namespace hf3fs::storage::client::blob
