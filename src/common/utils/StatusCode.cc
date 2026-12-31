#include "StatusCode.h"

#include <asm-generic/errno-base.h>
#include <asm-generic/errno.h>
#include <cerrno>

namespace hf3fs::StatusCode {

// 为状态描述和可读序列化提供无需动态分配的名称。
std::string_view toString(status_code_t code) {
  // 以完整编号匹配，避免不同模块的同名错误混淆。
  switch (code) {
// 公共码只输出条目名，省略常量前缀。
#define RAW_STATUS(name, ...) \
  case k##name:               \
    return #name;
// 模块码在名称前带上来源，例如区分元数据和对象存储的查找失败。
#define STATUS(ns, name, ...) \
  case ns##Code::k##name:     \
    return #ns "::" #name;
// 每次包含都按当前两种宏的定义展开，名称与常量共用同一清单。
#include "StatusCodeDetails.h"
#undef RAW_STATUS
#undef STATUS
  };
  // 远端发来本版本未登记的编号时仍提供可打印名称，原数值由状态保留。
  return "UnknownStatusCode";
}

// 为重试和错误转换按编号查找所属模块。
StatusCodeType typeOf(status_code_t code) {
  // 逐一匹配已登记常量，编号区间里的空缺不会自动属于该模块。
  switch (code) {
// 所有无模块前缀的条目都进入公共策略分支。
#define RAW_STATUS(name, ...) \
  case k##name:               \
    return StatusCodeType::Common;
// 模块标识同时决定常量的命名空间和分类枚举项。
#define STATUS(ns, name, ...) \
  case ns##Code::k##name:     \
    return StatusCodeType::ns;
// 用同一清单展开分类，避免名称可查而类别遗漏。
#include "StatusCodeDetails.h"
#undef RAW_STATUS
#undef STATUS
  };
  // 未登记编号交给消费者的未知类别分支。
  return StatusCodeType::Invalid;
}

// FUSE 直接用正错误号回复，IoRing::completeSqes 保留非负字节数，只把负状态码换成负错误号。
int toErrno(status_code_t code) {
  //  XLOGF(DBG, "error code to convert {}", code);

  // 仅原始通信码走统一映射，已转换为存储客户端码的错误按下方分支处理。
  if (StatusCode::typeOf(code) == StatusCodeType::RPC) {
    // 同一次超时若先换成 StorageClientCode::kTimeout，则会落到下方默认的 EIO。
    return EREMOTEIO;
  }

  // 其他模块按具体编号匹配，允许不同来源共用一个系统错误号。
  switch (code) {
    // 向量缓冲区或环形队列的名额用尽也会报告 EMFILE。
    case ClientAgentCode::kTooManyOpenFiles:
      return EMFILE;

    // 公共参数校验失败映射为无效参数，存储客户端同名码并不命中此项。
    case StatusCode::kInvalidArg:
      return EINVAL;
    // ENOSYS can disable FUSE operations for the entire connection.
    // 未实现的操作也只拒绝本次调用，避免内核停用整条连接上的该操作。
    case StatusCode::kNotImplemented:
    // 明确不支持的操作与未实现的操作共用同一返回值。
    case StatusCode::kNotSupported:
      return EOPNOTSUPP;
    // 内存不足与存储空间耗尽分别报告。
    case StatusCode::kNotEnoughMemory:
      return ENOMEM;
    // 身份认证失败按操作不获许可返回，区别于下方的访问控制拒绝。
    case StatusCode::kAuthenticationFail:
      return EPERM;
    // 原始只读限制与经过客户端转换的限制对文件系统具有相同含义。
    case StatusCode::kReadOnlyMode:
    // 存储服务只读时让写入方看到只读文件系统错误。
    case StorageClientCode::kReadOnlyServer:
      return EROFS;
    // 公共访问拒绝可以直接从请求入口传到文件系统。
    case StatusCode::kAccessDenied:
    // 即使存储客户端已换码，也保留访问被拒的语义。
    case StorageClientCode::kAccessDenied:
      return EACCES;
    // 元数据请求被取消时按系统调用中断处理。
    case MetaCode::kRequestCanceled:
    // 存储请求取消也走相同的中断语义。
    case StorageClientCode::kRequestCanceled:
      // NOTE: use EINTR instead of ECANCELED
      return EINTR;
    // 写入空间不足时向应用暴露容量问题。
    case StorageClientCode::kNoSpace:
      return ENOSPC;

    // 条件操作使用的版本已过期，调用方可据此识别旧状态。
    case StorageClientCode::kStaleVersion:
      return ESTALE;

    // 元数据查找未命中可直接回复路径不存在，负缓存另由 FUSE 入口决定。
    case MetaCode::kNotFound:
      return ENOENT;
    // 删除目录时仍有内容，保留目录非空的具体原因。
    case MetaCode::kNotEmpty:
      return ENOTEMPTY;
    // 路径解析需要目录却遇到其他类型。
    case MetaCode::kNotDirectory:
      return ENOTDIR;
    // 符号链接解析超限时向调用方报告循环风险。
    case MetaCode::kTooManySymlinks:
      return ELOOP;
    // 要求非目录对象的操作遇到了目录。
    case MetaCode::kIsDirectory:
      return EISDIR;
    // 创建目标重名时让应用区分已存在和其他写入失败。
    case MetaCode::kExists:
      return EEXIST;
    // 元数据权限检查失败按操作不允许返回。
    case MetaCode::kNoPermission:
      return EPERM;
    // 元数据不一致无法作为正常查询结果交付。
    case MetaCode::kInconsistent:
      return EIO;
    // 非文件对象在此映射为无效描述符。
    case MetaCode::kNotFile:
      return EBADF;
    // 仍有块待清理，本次操作尚不能作为全部清理完成返回。
    case MetaCode::kMoreChunksToRemove:
    // 读会话尚不具备判定条件，允许调用者稍后再试。
    case MetaCode::kReadSessionNotReady:
    // 对象提交结果未知也返回 EAGAIN，重试写入需另开会话，不能推断上次提交已回滚。
    case StorageClientCode::kBlobCommitNotResolved:
      return EAGAIN;
    // 名称长度超限需要调用方修改输入。
    case MetaCode::kNameTooLong:
      return ENAMETOOLONG;
    // 锁资源相关失败单独返回，避免与一般输入输出错误混淆。
    case MetaCode::kNoLock:
      return ENOLCK;
    // 文件尺寸超过允许范围，与设备容量不足区别处理。
    case MetaCode::kFileTooLarge:
      return EFBIG;
    // 元数据操作超时有独立映射，原始通信超时已在入口返回。
    case MetaCode::kOperationTimeout:
      return ETIMEDOUT;

    // 代理发现结果中有空洞时报告缺少数据。
    case ClientAgentCode::kHoleInIoOutcome:
      return ENODATA;
    // 代理禁用的操作对应用表现为当前不支持。
    case ClientAgentCode::kOperationDisabled:
      return EOPNOTSUPP;
    // 未登记的向量缓冲区不能用于本次访问。
    case ClientAgentCode::kIovNotRegistered:
      return EACCES;
    // 共享内存路径失败也映射为访问被拒，系统错误号无法再区分这两种原因。
    case ClientAgentCode::kIovShmFail:
      return EACCES;

    // 未显式映射的编号一律报告输入输出错误，误传零码也会进入这里。
    default:
      return EIO;
  }
}
}  // namespace hf3fs::StatusCode
