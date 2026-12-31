#pragma once

#include <cstdint>
#include <optional>
#include <vector>

#include "fbs/meta/Service.h"
#include "meta/components/ReadSessionConfig.h"
#include "meta_cache_directory/common/SerdeService.h"

namespace hf3fs::meta_cache_directory::client {
// 目录客户端负责按分片定位服务实例，管理器只借用它的指针。
class ReadSessionClient;
}  // namespace hf3fs::meta_cache_directory::client

namespace hf3fs::meta::server {

// 沿用目录协议的占用和空闲两种状态，缺失答复另由可选值表示。
using ReadSessionState = meta_cache_directory::ReadSessionState;

// Meta keeps no read-session state. Client reports and GC queries are split by
// shard and forwarded to the meta cache directory instance that owns each inode.
// Without a directory client (tests, or no cache support) every request reports
// kReadSessionNotReady, so read-protected GC pauses instead of guessing.
// 为挂载端上报、本机 GC 和旧版 Meta 查询提供统一的目录访问入口。
class ReadSessionManager {
 public:
  // 保存一次 GC 查询中各个文件可独立使用的答复。
  struct CheckResult {
    // Aligned with the checked inodes; nullopt when the owner could not answer.
    // 下标与输入一一对应，空槽要求 GC 保留待回收记录。
    std::vector<std::optional<ReadSessionState>> states;
  };

  // 配置和目录客户端由外部维持生命周期，允许在没有目录客户端时构造。
  ReadSessionManager(const ReadSessionConfig &config, meta_cache_directory::client::ReadSessionClient *client);

  // TTL rounded up to whole seconds; it must match the directory's.
  // 返回与目录协议比较的整秒保护期，供旧版应答复用。
  uint32_t ttlSeconds() const;

  // 校验整批采样时间后转发，失败时已有分片可能接收了上报。
  CoTryTask<ReportReadSessionsRsp> report(const ReportReadSessionsReq &req);
  // Served for Meta peers of the previous release, whose GC still broadcasts queries.
  // Fails unless every inode has an answer.
  // 将完整目录答复转换为旧版协议需要的逐项剩余秒数。
  CoTryTask<QueryReadSessionsRsp> query(const QueryReadSessionsReq &req);
  // Fails only when no inode has an answer.
  // 接管待查编号，部分分片不可用时仍把其余状态交给 GC。
  CoTryTask<CheckResult> check(std::vector<InodeId> inodes);

 private:
  // 从服务配置读取固定保护期和上报时效上限。
  const ReadSessionConfig &config_;
  // 指向缓存客户端提供的读会话接口，缺失时拒绝推断文件空闲。
  meta_cache_directory::client::ReadSessionClient *client_;
};

}  // namespace hf3fs::meta::server
