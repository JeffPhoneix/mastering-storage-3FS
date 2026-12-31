#pragma once

#include <cstdint>
#include <span>
#include <sys/types.h>

#include "common/utils/Coroutine.h"
#include "fbs/meta/Schema.h"

namespace hf3fs::storage::client {
// 这里只借用存储客户端的注册内存描述符，定义放在实际执行 I/O 的一侧。
class IOBuffer;
}  // namespace hf3fs::storage::client

namespace hf3fs::fuse {

// One USRBIO submission addressed to a blob directory's `.hf3fs_usrbio` control file.
// The record [record, record + length) lies in the
// submitter's registered buffer, `buffer` is that buffer's registration.
// IoRing 为每个对象提交项建立一份描述，批处理结束后按原队列下标取回结果。
struct BlobUsrbioIo {
  // 控制文件的虚拟 inode 编码了真实目录号，对象名另从记录头读取。
  uint64_t fileIid = 0;
  // 文件偏移按对象内字节计，写入和删除都必须从零开始。
  uint64_t fileOff = 0;
  // 指向提交者共享内存中的记录头，读成功时还要向这里写回对象总长。
  uint8_t *record = nullptr;
  // 记录总字节数包含固定头、可选填充和数据区。
  uint64_t length = 0;
  // 注册范围由外层作业维持，分块读写用它定位数据区对应的内存。
  storage::client::IOBuffer *buffer = nullptr;
  // 完成值只计算对象数据字节，删除成功为零，失败保留负的内部状态码。
  ssize_t result = 0;  // bytes or a negative status code, like IoRing results
};

// IoRing 在构造普通文件的分块请求前先识别对象控制文件。
inline bool isBlobUsrbio(uint64_t fileIid) {
  // 标签只决定分流，目录是否存在以及用户能否操作仍由准备阶段检查。
  return meta::InodeId(fileIid).virtTag() == meta::InodeId::VirtTag::kBlobUsrbio;
}

// Serve a ring job's blob submissions concurrently through the single-blob APIs, on
// behalf of the ring owner `ui`. Read rings accept READ records, write rings PUT/PUT_EXCL/DELETE records.
// 调用方须保留整批描述和注册内存直到协程返回，逐项错误从各自的结果字段读取。
CoTask<void> processBlobUsrbio(const meta::UserInfo &ui, bool forRead, std::span<BlobUsrbioIo> ios);

}  // namespace hf3fs::fuse
