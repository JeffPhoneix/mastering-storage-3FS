#pragma once

#include <functional>
#include <memory>

#include "common/kv/IKVEngine.h"

namespace hf3fs::net {
// 延迟获取网络客户端，头文件只需声明其类型。
class Client;
}  // namespace hf3fs::net

namespace hf3fs::meta::server {

// Write-side cache registration for tools that mutate INOD/DENT outside MetaStore.
// Refresh permits before each transaction attempt.
// Finish and destroy all returned transactions,
// then await stop() on both success and failure before destroying this object. stop()
// waits for in-flight commits and their foreground finish.
// 为绕过元数据服务直接写入的事务接入缓存目录的写入登记流程。
class MetadataWriter {
 public:
  // 工厂按需返回共享客户端，允许仅用数据库许可的路径省去网络初始化。
  using ClientGetter = std::function<std::shared_ptr<net::Client>()>;

  // controlEngine must provide fresh, safe read versions. clientGetter is called lazily
  // only when the cache directory requires RPC registration or cleanup.
  // 数据引擎承载元数据事务，控制引擎须提供新鲜安全的读版本。
  MetadataWriter(std::shared_ptr<kv::IKVEngine> engine,
                 std::shared_ptr<kv::IKVEngine> controlEngine,
                 ClientGetter clientGetter);
  // 析构不执行异步清理，调用方须先销毁事务并等待停止完成。
  ~MetadataWriter();

  // 每次事务尝试包括重试都要刷新许可，失败时不能继续本次写入。
  CoTryTask<void> refresh();
  // 调用方独占返回的事务，事务借用本对象持有的写入器和键策略。
  std::unique_ptr<kv::IReadWriteTransaction> createTransaction();
  // 成功或失败后均须等待在途提交及前台收尾退出。
  CoTask<void> stop();

 private:
  // 隐藏控制视图、目录客户端和事务跟踪策略的具体类型。
  struct Impl;
  // 独占整组依赖，使事务借用的对象在写入器存活期间保持有效。
  std::unique_ptr<Impl> impl_;
};

}  // namespace hf3fs::meta::server
