#pragma once

// Batched blob directory IO over USRBIO.
//
// Every blob directory has a hidden control file named HF3FS_BLOB_USRBIO_NAME. Open it
// (O_RDONLY for reads, O_WRONLY or O_RDWR for puts/deletes), register the fd with
// hf3fs_reg_fd(), and prepare one IO per blob operation with hf3fs_prep_io():
//
//   hf3fs_prep_io(ior, iov, read, record, control_fd, blob_off, record_len, userdata);
//
// `record` points into the iov. Its layout is fixed:
//
//   record                      struct hf3fs_blob_io (HF3FS_BLOB_IO_HDR_SIZE bytes, name inside)
//   record + data_off           the data area, up to record + record_len
//
// data_off 0 means HF3FS_BLOB_IO_HDR_SIZE; a larger data_off places (e.g. aligns) the
// data area further into the record. The data area's length is record_len - data_off:
// the blob length of a put, the capacity of a read. The file offset of the IO is the
// offset within the blob for READ and must be 0 otherwise.
// Records submitted together run concurrently and unordered: submit several operations on
// one name in separate batches.
// Read rings accept only HF3FS_BLOB_IO_READ, write rings only PUT, PUT_EXCL and DELETE.
// As with files, the ring owner must hold the control file of the record's directory open
// on the mount, for reading (read rings) or writing (write rings), else -EPERM.
// Every record is also authorized against the directory ACL as the ring owner, by uid and
// primary gid only: supplementary groups that let the control file open grant nothing
// here (-EPERM per record).
// Blobs are small objects: USRBIO addresses at most 4 GiB (UINT32_MAX bytes) of a blob, and
// larger puts, reads past it and reads of a larger blob fail with -EFBIG.
//
// Completion results (hf3fs_cqe::result), -errno on failure:
//   READ      bytes copied into the data area (short at the end of the blob, 0 when the
//             offset >= the blob length); blob_len is written back into the header.
//             -ESTALE when the blob is replaced or deleted during the read: retry.
//   PUT       the data length: the blob was published atomically, replacing any previous
//             blob of that name.
//   PUT_EXCL  the data length; -EEXIST when the name already exists.
//   DELETE    0; -ENOENT when the name does not exist. The data area is ignored.
// Puts are whole-blob only: a put either publishes the complete new blob or fails.
// A put that outlasts the daemon's blob_dir.max_put_duration fails with -ETIMEDOUT.
// Puts and deletes reach the kernel path of the same mount like changes made through
// another mount: names it has cached may show their old attributes until they time out.
// The daemon copies the header once, before any storage IO; the data area is owned by
// the daemon until the completion is reaped, as with any USRBIO buffer.

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

// 从控制文件的虚拟 inode 还原目录号，每项还要核对环用户的打开方向和目录权限。
#define HF3FS_BLOB_USRBIO_NAME ".hf3fs_usrbio"
// 名称按字节计长，与 BlobDirectory 的名称上限一致，超限记录在访问存储前失败。
#define HF3FS_BLOB_IO_NAME_MAX 255
// 固定头占用的字节数也是默认数据起点，短于此值的记录无法解析。
#define HF3FS_BLOB_IO_HDR_SIZE 272

// 每条记录选择一种操作，解析时还要与环方向和文件偏移一起校验。
enum hf3fs_blob_io_op {
  // 读环用文件偏移定位对象内的字节，遇到 -ESTALE 需重新提交，守护进程不会改读新版本。
  HF3FS_BLOB_IO_READ = 1,
  // 写环以零文件偏移提交完整对象，条件写索引前检查时限和目录存活，首块可与索引一起写。
  // 提交期间若两次冲突观察到不同的已有代，普通覆盖也返回完整数据长度，本代可能从未写入索引。
  HF3FS_BLOB_IO_PUT = 2,       // create or replace
  // 排他创建在条件写索引时判定同名冲突，-EEXIST 由完成项返回，准备成功并未占用名称。
  HF3FS_BLOB_IO_PUT_EXCL = 3,  // create only
  // 删除也要求写环和零文件偏移，名称校验后跳过数据区解析，目标不存在时报错。
  HF3FS_BLOB_IO_DELETE = 4,
};

// 守护进程复制固定头做校验，仍会访问原数据区并向原头回填读结果，取回完成项前须保留整条记录。
struct hf3fs_blob_io {
  // 用固定宽度存放操作码，未知值或读写方向不符都会使该项失败。
  uint32_t op;                            // enum hf3fs_blob_io_op
  // 只提取指定字节数的名称，零长度和超过上限分别触发参数错误和名称过长错误。
  uint32_t name_len;                      // 1..HF3FS_BLOB_IO_NAME_MAX bytes of name
  // 读写时零值取 272，非零值须在头末至记录末尾之间，等于记录长度时数据区为空。
  // 记录总长减去有效偏移得到写入量或读取容量，它与对象内偏移之和不能超过 UINT32_MAX。
  uint32_t data_off;                      // data area offset from the record start; 0 = HF3FS_BLOB_IO_HDR_SIZE
  // 成功读到零字节也回填该版本的总字节数，读失败时不能沿用记录中残留的长度。
  uint32_t blob_len;                      // READ output: length of the blob generation read
  // 名称无需终止符，校验会拒绝斜杠、内嵌零字节和保留的内部名称等非法输入。
  char name[HF3FS_BLOB_IO_NAME_MAX + 1];  // the first name_len bytes; no terminator needed
};

#ifdef __cplusplus
}
// 在 C++ 侧核对结构体总长，防止布局变化悄然移动默认数据起点。
static_assert(sizeof(hf3fs_blob_io) == HF3FS_BLOB_IO_HDR_SIZE, "hf3fs_blob_io is a fixed wire layout");
#endif
