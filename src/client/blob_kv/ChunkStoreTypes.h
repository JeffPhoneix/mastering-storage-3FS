#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <folly/logging/xlog.h>
#include <string>
#include <string_view>
#include <utility>

#include "client/storage/blob/Blob.h"
#include "common/utils/Result.h"
#include "common/utils/Uuid.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/storage/ChunkIdPrefix.h"
#include "fbs/storage/Common.h"

namespace hf3fs::blob_kv {

// 表 UUID 占 16 字节，与前两个类型字节一起构成扫描前缀。
inline constexpr size_t kTableIdSize = sizeof(Uuid);
// 两个前缀字节后依次放表和块的 UUID，编码和解析共用这一定长约束。
inline constexpr size_t kChunkStoreBlobIdByteSize = 2 + kTableIdSize + sizeof(Uuid);

/// Routing & namespace identity for one `ChunkStore` instance (`subtype` is intentionally required with no default).
// 每个块存储实例绑定一套写入路由和数据命名空间。
struct ChunkStoreRoute {
  // 指向管理服务的链表，零值会在启动时被拒绝。
  flat::ChainTableId chainTableId{0};
  // 零在路由查询中表示最新版本，ChunkStore 启动时拒绝它，以便扩容后按记录重算原链。
  flat::ChainTableVersion chainTableVersion{0};
  // 映射器名称决定完整块标识如何换算为链表下标。
  std::string chainMapper;
  // 调用方指定第二个前缀字节，隔离不同用途的数据块。
  storage::DataChunkSubtype subtype;
};

// 解析成功后按值交出两个标识，调用方无需保留原始字节串。
struct ParsedChunkStoreBlobId {
  // 持久化的表身份，用于和批次声明的表做交叉检查。
  Uuid tableId{};
  // 表内块标识，解析时不对它施加表标识的非零约束。
  Uuid chunkUuid{};
};

// 检查逻辑表 UUID，链表编号和版本由路由层另行检查。
inline Result<Void> validateTableId(const Uuid &tableId) {
  // 全零 UUID 表示缺少有效表身份。
  if (tableId.is_nil()) [[unlikely]] {
    // 返回参数错误，让批次入口有机会在构造存储键前拒绝请求。
    return makeError(StatusCode::kInvalidArg, "Table identity must be a nonzero UUID");
  }
  // 非零仅说明标识有效，此处不查询表是否存在。
  return Void{};
}

/// Stack-formats the 34-byte ChunkStore data blobId: DataChunk (0x00) + subtype + table UUID + chunk UUID.
// 在栈上生成选链和构造存储键共用的字节序列，调用方负责检查表身份。
inline std::array<char, kChunkStoreBlobIdByteSize> encodeChunkStoreBlobIdBytes(storage::DataChunkSubtype subtype,
                                                                               const Uuid &tableId,
                                                                               const Uuid &chunkUuid) {
  // 固定长度数组可直接容纳二进制零字节。
  std::array<char, kChunkStoreBlobIdByteSize> bytes{};
  // 首字节把逻辑数据块和其他存储键类型分开。
  bytes[0] = static_cast<char>(storage::client::blob::ChunkType::DataChunk);
  // 第二字节与解析时要求的子类型对应。
  bytes[1] = static_cast<char>(subtype);
  // 紧跟类型写入表身份，使同表的块在字典序上形成连续区间。
  std::memcpy(bytes.data() + 2, tableId.data, kTableIdSize);
  // 块 UUID 占最后 16 字节，同一封块内的多个键共用这个标识。
  std::memcpy(bytes.data() + 2 + kTableIdSize, chunkUuid.data, sizeof(chunkUuid.data));
  // 按值返回数组，选链时可直接借用它的存储。
  return bytes;
}

/// Constructs a 34-byte ChunkStore data blobId carrying its persistent table identity.
// 将子类型、表和块组合为存储客户端持有的完整标识。
inline storage::ChunkId makeChunkStoreBlobId(storage::DataChunkSubtype subtype,
                                             const Uuid &tableId,
                                             const Uuid &chunkUuid) {
  // 在进入不返回错误的编码路径前核对表 UUID。
  auto validation = validateTableId(tableId);
  // 这里把无效表视作内部契约破坏，触发致命日志。
  XLOGF_IF(FATAL, validation.hasError(), "makeChunkStoreBlobId called with invalid table: {}", validation.error());
  // 使用与放置候选完全相同的布局，避免写入键和选链输入不同。
  const auto bytes = encodeChunkStoreBlobIdBytes(subtype, tableId, chunkUuid);
  // 显式传递字节数，构造出的键在局部数组销毁后仍有效。
  return storage::ChunkId(std::string_view(bytes.data(), bytes.size()));
}

/// Strictly parse a ChunkStore data blobId for `expectedSubtype`.
// 解析只验证格式和非零表 UUID，读和精确删除还要将解析出的表与批次表比对。
inline Result<ParsedChunkStoreBlobId> parseChunkStoreBlobId(storage::DataChunkSubtype expectedSubtype,
                                                            const storage::ChunkId &blobId) {
  // 借用原键的二进制内容，后续按固定偏移取字段。
  const auto &data = blobId.data();
  // 先检查总长，避免读取缺失字段或忽略多余后缀。
  if (data.size() != kChunkStoreBlobIdByteSize) {
    // 长度不符时同时报告实收和期望字节数。
    return makeError(StatusCode::kInvalidArg,
                     fmt::format("ChunkStore blobId size {} != {}", data.size(), kChunkStoreBlobIdByteSize));
  }
  // 按无符号字节检查首位，排除其他种类的存储键。
  if (static_cast<uint8_t>(data[0]) != storage::client::blob::ChunkType::DataChunk) {
    // 类型错误时停止解析，避免把其他键的内容当作表身份。
    return makeError(
        StatusCode::kInvalidArg,
        fmt::format("ChunkStore blobId chunk type 0x{:02x} is not DataChunk", static_cast<uint8_t>(data[0])));
  }
  // 将期望子类型转换到和键中第二字节相同的宽度。
  const uint8_t expectedByte = static_cast<uint8_t>(expectedSubtype);
  // 同属数据块也可能来自其他命名空间。
  if (static_cast<uint8_t>(data[1]) != expectedByte) {
    // 拒绝子类型不匹配的键，并保留两边的字节值供定位。
    return makeError(
        StatusCode::kInvalidArg,
        fmt::format("ChunkStore blobId subtype 0x{:02x} != 0x{:02x}", static_cast<uint8_t>(data[1]), expectedByte));
  }

  // 用独立对象接收表身份，无需假设输入地址按 UUID 对齐。
  Uuid tableId;
  // 跳过类型和子类型，按编码时的顺序恢复表 UUID。
  std::memcpy(tableId.data, data.data() + 2, kTableIdSize);
  // 即使长度和前缀正确，也拒绝全零表身份。
  RETURN_ON_ERROR(validateTableId(tableId));

  // 表 UUID 必须非零，块 UUID 即使全为零也能通过解析。
  Uuid chunkUuid;
  std::memcpy(chunkUuid.data, data.data() + 2 + kTableIdSize, sizeof(chunkUuid.data));
  // 两个字段均已脱离输入键的生命周期。
  return ParsedChunkStoreBlobId{.tableId = tableId, .chunkUuid = chunkUuid};
}

/// Returns the exact `[begin, end)` data-blob range for one table UUID under `subtype`.
// 为枚举和范围删除构造同一张表的左闭右开区间。
inline std::pair<storage::ChunkId, storage::ChunkId> chunkStoreBlobIdRange(storage::DataChunkSubtype subtype,
                                                                           const Uuid &tableId) {
  // 先确认表身份，防止为未指定的表生成操作范围。
  auto validation = validateTableId(tableId);
  // 此接口直接返回边界，调用方漏检的无效表会触发致命日志。
  XLOGF_IF(FATAL, validation.hasError(), "chunkStoreBlobIdRange called with invalid table: {}", validation.error());
  // 上下界都按 18 字节前缀构造，连块 UUID 全为 0xff 的完整键也落在范围内。
  std::string prefix;
  // 预留两个类型字节和完整表身份所需空间。
  prefix.reserve(2 + kTableIdSize);
  // 将范围限定在数据块键空间内。
  prefix.push_back(static_cast<char>(storage::client::blob::ChunkType::DataChunk));
  // 再限定到当前实例负责的子类型。
  prefix.push_back(static_cast<char>(subtype));
  // 追加原始表字节，使下界成为该表所有完整键的前缀。
  prefix.append(tableId.asStringView());
  // 转交前缀的存储，供列表和删除请求作为包含端点使用。
  storage::ChunkId begin(std::move(prefix));
  // 按大端整数递增整个前缀，若只在前缀后追加零字节，就会把该表的完整键排除在外。
  return {begin, begin.incrementedAsBigEndian()};
}

/// Shared storage-layer transient error predicate.
// 供库接口 isRetryable 查询暂时性错误，ChunkStore 不据此重放已分派的批次。
[[nodiscard]] constexpr bool isRetryableStorageError(status_code_t code) noexcept {
  // 仅按状态码归类，不检查当前请求剩余时间。
  switch (code) {
    // 通信中断和等待超时都允许上层再次尝试。
    case StorageClientCode::kCommError:
    case StorageClientCode::kTimeout:
    // 远端读写、服务端执行和资源忙错误也归入可重试集合。
    case StorageClientCode::kRemoteIOError:
    case StorageClientCode::kServerError:
    case StorageClientCode::kResourceBusy:
    // 路由版本不匹配时，后续尝试可能取得更新的路由。
    case StorageClientCode::kRoutingVersionMismatch:
    // 块尚未提交或被同批失败连带中止时可再次请求。
    case StorageClientCode::kChunkNotCommit:
    case StorageClientCode::kAbortedByBatch:
    // 目标或整条链暂不可用时保留恢复后重试的机会。
    case StorageClientCode::kTargetUnavailable:
    case StorageClientCode::kChainUnavailable:
    // 建连超时、带宽限制和目标离线同样按暂时故障分类。
    case StorageClientCode::kConnectTimeout:
    case StorageClientCode::kBandwidthThrottled:
    case StorageClientCode::kTargetOffline:
      // 例如通信超时无法说明写入是否已生效，调用方还须判断能否安全重放。
      return true;
    // 参数错误和读长不符产生的数据损坏等未列出的状态都归为不可重试。
    default:
      return false;
  }
}

}  // namespace hf3fs::blob_kv
