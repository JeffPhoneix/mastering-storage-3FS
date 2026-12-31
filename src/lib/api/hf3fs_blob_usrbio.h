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

// 打开并登记目标目录的隐藏控制文件，守护进程用其 inode 确定记录所属目录。
#define HF3FS_BLOB_USRBIO_NAME ".hf3fs_usrbio"
// 名称按字节计长，与 BlobDirectory 的名称上限一致，超限记录在访问存储前失败。
#define HF3FS_BLOB_IO_NAME_MAX 255
// 固定头占用的字节数也是默认数据起点，短于此值的记录无法解析。
#define HF3FS_BLOB_IO_HDR_SIZE 272

// 每条记录选择一种操作，解析时还要与环方向和文件偏移一起校验。
enum hf3fs_blob_io_op {
  // 只允许读环，文件偏移定位到对象内部，成功后从头部取得该版本的总长度。
  HF3FS_BLOB_IO_READ = 1,
  // 写环以零文件偏移提交完整对象，数据写入后还须通过时限和目录存活检查才能发布。
  HF3FS_BLOB_IO_PUT = 2,       // create or replace
  // 只允许新建，提交时发现同名对象则该项返回负 EEXIST。
  HF3FS_BLOB_IO_PUT_EXCL = 3,  // create only
  // 删除也要求写环和零文件偏移，名称校验后跳过数据区解析，目标不存在时报错。
  HF3FS_BLOB_IO_DELETE = 4,
};

// 记录起点存放固定头，守护进程一次复制头部做校验，原数据区须保留到取回完成项。
struct hf3fs_blob_io {
  // 用固定宽度存放操作码，未知值或读写方向不符都会使该项失败。
  uint32_t op;                            // enum hf3fs_blob_io_op
  // 只提取指定字节数的名称，零长度和超过上限分别触发参数错误和名称过长错误。
  uint32_t name_len;                      // 1..HF3FS_BLOB_IO_NAME_MAX bytes of name
  // 相对记录起点的字节偏移，零取默认头长，非删除操作以记录余长作为写入量或读取容量。
  uint32_t data_off;                      // data area offset from the record start; 0 = HF3FS_BLOB_IO_HDR_SIZE
  // 仅读成功才回填所读版本的对象总字节数，完成项另报本次实际读取量。
  uint32_t blob_len;                      // READ output: length of the blob generation read
  // 名称无需终止符，校验会拒绝斜杠、内嵌零字节和保留的内部名称等非法输入。
  char name[HF3FS_BLOB_IO_NAME_MAX + 1];  // the first name_len bytes; no terminator needed
};

#ifdef __cplusplus
}
// 在 C++ 侧核对结构体总长，防止布局变化悄然移动默认数据起点。
static_assert(sizeof(hf3fs_blob_io) == HF3FS_BLOB_IO_HDR_SIZE, "hf3fs_blob_io is a fixed wire layout");
#endif
