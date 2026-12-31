#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>

#include "client/blobdir/BlobDirectory.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "lib/api/hf3fs_blob_usrbio.h"

namespace hf3fs::fuse {

// 在编译期核对公开记录头与目录索引允许的最大名称字节数。
static_assert(HF3FS_BLOB_IO_NAME_MAX == blobdir::BlobDirectory::kMaxNameLength);

// The blob bytes USRBIO addresses: puts, read ranges and the blobs a read accepts.
// 记录头用 32 位无符号数回填总长，最大可表示值比 4 GiB 少一个字节。
constexpr uint64_t kBlobUsrbioMaxLength = UINT32_MAX;

// A validated blob USRBIO record (lib/api/hf3fs_blob_usrbio.h). The header, name included,
// is copied out of the shared buffer exactly once, so later changes by the submitter
// cannot affect validation; only the data area is used in place.
// 解析结果拥有操作码和名称的副本，数据区仍借用本次提交的注册内存。
struct BlobUsrbioRecord {
  // 分派只认从头部快照校验过的操作码。
  uint32_t op = 0;
  // 按显式字节数保存名称，无需共享内存中的字符串终止符。
  std::string name;
  // 读时接收对象内容，写时提供完整对象，删除时保持空指针。
  uint8_t *data = nullptr;
  // 记录扣除头部和填充后的字节数，读到文件尾时实际返回量可以更小。
  uint32_t dataLen = 0;
  // 保存读区间在对象内的起点，与记录内部的数据偏移分别计算。
  uint32_t blobOff = 0;  // READ only: the IO's file offset
};

// 先校验队列方向和名称，再把记录范围转换成可交给存储客户端的数据视图。
inline Result<BlobUsrbioRecord> parseBlobUsrbioRecord(uint8_t *record,
                                                      uint64_t length,
                                                      uint64_t fileOff,
                                                      bool forRead) {
  // 用本地结构承接固定头，后续判断都针对这份副本。
  hf3fs_blob_io header;
  // 空地址或不足一个完整头时不能解引用提交者的记录。
  if (!record || length < sizeof(header)) {
    // 用参数错误结束这一项，避免越界读取名称数组。
    return makeError(StatusCode::kInvalidArg, "blob usrbio record shorter than its header");
  }
  // 一次复制包含名称的整个头，后续共享内存改写不会改变已取出的控制字段。
  std::memcpy(&header, record, sizeof(header));
  // 先保留空数据视图，删除操作只需填入操作码和名称。
  BlobUsrbioRecord parsed;
  // 执行阶段直接使用本地操作码，无需再次访问共享头。
  parsed.op = header.op;
  // 按操作类型约束环方向和对象偏移，未知值不能落入写入分支。
  switch (header.op) {
    // 读请求允许指定对象内的起始字节。
    case HF3FS_BLOB_IO_READ:
      // 写环的打开权限不能用来向缓冲区读取对象。
      if (!forRead) return makeError(StatusCode::kInvalidArg, "blob usrbio read on a write ring");
      break;
    // 普通写允许替换已有名称。
    case HF3FS_BLOB_IO_PUT:
    // 排他写在提交索引时要求名称不存在。
    case HF3FS_BLOB_IO_PUT_EXCL:
    // 删除和两种整对象写共用变更请求的检查。
    case HF3FS_BLOB_IO_DELETE:
      // 读环不能执行任何会改变名称索引的操作。
      if (forRead) return makeError(StatusCode::kInvalidArg, "blob usrbio mutation on a read ring");
      // 协议不提供局部覆盖或按偏移删除，非零偏移直接拒绝。
      if (fileOff != 0) return makeError(StatusCode::kInvalidArg, "blob usrbio mutations use file offset 0");
      break;
    default:
      // 拒绝协议未定义的操作码，后续分派才能将剩余情况视为写入。
      return makeError(StatusCode::kInvalidArg, "unknown blob usrbio op");
  }
  // 空名称无法指定目录中的对象。
  if (header.name_len == 0) {
    // 将空名称作为参数错误，与超长名称分开报告。
    return makeError(StatusCode::kInvalidArg, "empty blob name");
  }
  // 复制名称前先限制长度，防止读取越过头中的定长数组。
  if (header.name_len > HF3FS_BLOB_IO_NAME_MAX) {
    // 保留名称过长的专用状态，便于上层区分失败原因。
    return makeError(MetaCode::kNameTooLong, "blob name too long");
  }
  // 按长度取出原始字节，内嵌空字符也会交给名称校验。
  parsed.name.assign(header.name, header.name_len);
  // 复用目录规则排除斜杠、空字符、点目录、保留前缀和全 0xff 名称。
  RETURN_ON_ERROR(blobdir::BlobDirectory::validateName(parsed.name));
  // 删除只按名称操作，无需解释头里的数据偏移或尾部字节。
  if (header.op == HF3FS_BLOB_IO_DELETE) {
    // 直接交还名称快照，数据长度和对象偏移仍为零。
    return parsed;
  }
  // 数据偏移以记录首地址为基准，零值约定为紧接固定头。
  const uint64_t dataOff = header.data_off ? header.data_off : sizeof(header);
  // 拒绝把控制字段当作读写载荷的重叠布局。
  if (dataOff < sizeof(header)) {
    // 避免读数据覆盖记录头或写入时将头部误作对象内容。
    return makeError(StatusCode::kInvalidArg, "blob usrbio data overlaps the header");
  }
  // 起点允许等于末尾以表达空数据，超过末尾会使后续无符号减法下溢。
  if (dataOff > length) {
    // 数据区起点超出本次提交范围时不构造指针。
    return makeError(StatusCode::kInvalidArg, "blob usrbio data starts past the record");
  }
  // 从总长扣除数据起点之前的所有字节，填充不参与对象传输。
  const uint64_t dataLen = length - dataOff;
  // 先确认偏移可表示，再用剩余容量判断区间末端，避免加法溢出。
  if (fileOff > kBlobUsrbioMaxLength || dataLen > kBlobUsrbioMaxLength - fileOff) {
    // 区间超限时返回文件过大，禁止窄化后绕回对象开头。
    return makeError(MetaCode::kFileTooLarge, "blob usrbio addresses at most 4 GiB of a blob");
  }
  // 仅数据区保留原地址，让读写直接使用已注册的缓冲区。
  parsed.data = record + dataOff;
  // 通过范围检查后再收窄为协议规定的字节数。
  parsed.dataLen = uint32_t(dataLen);
  // 对象起点取自提交项的文件偏移，独立于头部填充。
  parsed.blobOff = uint32_t(fileOff);
  // 将已验证的控制信息和借用的数据视图一起交给准备阶段。
  return parsed;
}

// Report the blob length of a successful read in the record header.
// 成功读取后把完整对象长度填入原记录，即使本次只读了一个片段。
inline void setBlobUsrbioLength(uint8_t *record, uint32_t blobLength) {
  // 只复制总长字段的字节，避免覆盖头中其他字段或要求记录地址对齐。
  std::memcpy(record + offsetof(hf3fs_blob_io, blob_len), &blobLength, sizeof(blobLength));
}

}  // namespace hf3fs::fuse
