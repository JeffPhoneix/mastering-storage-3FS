#pragma once

#include <functional>

#include "client/meta/MetaClient.h"
#include "client/storage/StorageClient.h"
#include "common/utils/Result.h"

namespace hf3fs::lib::agent {
// 批量请求沿用上层传入的用户身份，查询元数据和访问存储时使用同一类型。
using flat::UserInfo;
// 一个实例收集同方向的文件区间，先拆成块操作，再按原请求下标合并结果。
class PioV {
 public:
  // 调用方预先分配结果槽并将待累计项清零，客户端和输出容器须在整个批次内有效。
  PioV(storage::client::StorageClient &storageClient,
       int chunkSizeLim,
       std::vector<ssize_t> &res,
       std::vector<bool> *hasChunkNotFound = nullptr);
  // 将文件区间映射到从 buf 开始的连续目的区，调用方须保留数据区和注册句柄直到读完并合并。
  hf3fs::Result<Void> addRead(size_t idx,
                              const meta::Inode &inode,
                              off_t off,
                              size_t len,
                              void *buf,
                              storage::client::IOBuffer &memh);
  // if metaClient and userInfo are not nullptr,
  // meta server will be contacted for latest file length if known length is shorter than off
  // 仅显式调用才会为写起点前的间隔安排块长度调整，flushBuf 和 IoRing::process 都直接调用 addWrite。
  CoTryTask<bool> checkWriteOff(size_t idx,
                                meta::client::MetaClient *metaClient,
                                const UserInfo *userInfo,
                                const meta::Inode &inode,
                                size_t off);
  //__attribute__((abi_tag("cxx11")))
  // 源数据和注册句柄须保留到批写返回，拆分出错也不会撤销已追加的片段。
  hf3fs::Result<Void> addWrite(size_t idx,
                               const meta::Inode &inode,
                               off_t off,
                               size_t len,
                               const void *buf,
                               storage::client::IOBuffer &memh);
  // 等待批读协程返回，单个片段的失败留给 finishIo 汇总。
  CoTryTask<void> executeRead(const UserInfo &userInfo,
                              const storage::client::ReadOptions &options = storage::client::ReadOptions());
  // 先执行已排入的长度调整，再提交保留下来的写片段，批次返回值不代表每项都成功。
  CoTryTask<void> executeWrite(const UserInfo &userInfo,
                               const storage::client::WriteOptions &options = storage::client::WriteOptions());
  // 每批执行成功后只合并一次，allowHoles 允许读时补齐后面还有数据的缺口，尾部短读留给调用方。
  void finishIo(bool allowHoles);
  // const std::vector<ssize_t> &results() const { return res_; }
  // const std::vector<ssize_t> &offsets() const { return offs_; }

 private:
  // 按文件顺序同步回调，依次传入链、块、整块容量、块内偏移和本片字节数。
  Result<Void> chunkIo(
      const meta::Inode &inode,
      off_t off,
      size_t len,
      std::function<void(storage::ChainId, storage::ChunkId, uint32_t, uint32_t, uint32_t)> &&consumeChunk);

 private:
  // 借用挂载端的存储客户端，创建操作和提交批次都经由它。
  storage::client::StorageClient &storageClient_;
  // 单次片段的字节上限，零表示只按文件布局的块边界拆分。
  int chunkSizeLim_;
  // 共享持有构造时的路由表，供本批各文件从布局中的链引用解析链号。
  std::shared_ptr<flat::RoutingInfo> routingInfo_;
  // 按原请求下标累计字节数，通常以负状态码表示该项失败。
  std::vector<ssize_t> &res_;
  // 读到缺块时按原请求下标置位，IoRing 即使只重读部分请求也要按 res_ 的大小清零位图。
  std::vector<bool> *hasChunkNotFound_;
  //  std::vector<ssize_t> &offs_;
  // 按拆分顺序保存读描述符，存储客户端回填各自的实际长度或错误。
  std::vector<storage::client::ReadIO> rios_;
  // 保存写描述符，同一请求的多个片段通过 userCtx 指回同一结果槽。
  std::vector<storage::client::WriteIO> wios_;
  // 保存写前间隔涉及的块长度操作，只有显式调用 checkWriteOff 才会填充。
  std::vector<storage::client::TruncateChunkOp> trops_;
  // 按 inode 记录本批准备写入时估算的长度，尚未经存储或元数据服务确认。
  std::map<meta::InodeId, size_t> potentialLens_;
};
}  // namespace hf3fs::lib::agent
