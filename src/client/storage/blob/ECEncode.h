#pragma once

#include <cstdint>
#include <utility>
#include <vector>

#include "client/storage/blob/ErasureCode.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/Result.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client::blob {

// Zero-copy ISA-L EC encode shared by Blob writes and KvCache ecEncode (write, migrate and
// reconstruct-on-read).
//
// Layout, with fragmentLength = ceil(length / k):
//  - data: the k data fragments are consecutive slices of `buffer`, fragment i being
//    buffer[i * fragmentLength, (i + 1) * fragmentLength);
//  - parity: the m parity fragments are `parityBufs`, each at least fragmentLength bytes.
//    Where they live is the caller's choice: tailParityBufs() for the tail of `buffer`,
//    or separate buffers such as ones from the DMA pool.
//
// Writes: [length, k * fragmentLength) of `buffer` is zero-filled as padding, so the caller
// must not keep data there, and the parity is computed in place into `parityBufs`. The
// caller must not modify `buffer` until the fragments are written.
//
// Returns the k data fragments followed by the m parity fragments (`parityBufs` moved in),
// each with its checksum. Only ISA_L_RS_* encodings are supported (kInvalidArg otherwise).
// It calls ISA-L directly, bypassing IErasureCode and therefore its
// erasure_code.encode_latency metric.
// length 只计原文字节，调用方须留出补零空间，并提供 m 个彼此独立且不覆盖数据区的可写校验区。
// 返回的前 k 片引用原文，后 m 片引用校验区，写完前须保留这些内存及其内容。
Result<std::vector<std::pair<net::RDMABuf, ChecksumInfo>>> encodeFragments(const EncodingArgs &args,
                                                                           uint64_t length,
                                                                           net::RDMABuf &buffer,
                                                                           std::vector<net::RDMABuf> parityBufs,
                                                                           ChecksumType checksumType);

// The m parity buffers right after the k data fragments of `buffer`, i.e. the slices of
// buffer[k * fragmentLength, (k + m) * fragmentLength), for encodeFragments() when `buffer`
// also holds the parity. kInvalidArg if `buffer` cannot hold k + m fragments.
// 从补齐后的数据区末端切出 m 个校验片视图，容量不足时返回参数错误，不分配额外内存。
Result<std::vector<net::RDMABuf>> tailParityBufs(const EncodingArgs &args, uint64_t length, const net::RDMABuf &buffer);

}  // namespace hf3fs::storage::client::blob
