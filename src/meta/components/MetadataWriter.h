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

  // 在可重试的事务回调内刷新许可，重跑回调时即使沿用事务对象也要重新刷新。
  CoTryTask<void> refresh();
  // 仅支持 FDB 和 MemKV 事务，返回的事务借用本对象的写入器和键策略，底层返回空指针时原样返回。
  std::unique_ptr<kv::IReadWriteTransaction> createTransaction();
  // 停止受理新的登记准备，等已受理的尝试和前台通知结束，不等待服务端恢复遗留登记。
  CoTask<void> stop();

 private:
  // 隐藏控制视图、目录客户端和事务跟踪策略的具体类型。
  struct Impl;
  // 独占整组依赖，使事务借用的对象在写入器存活期间保持有效。
  std::unique_ptr<Impl> impl_;
};

}  // namespace hf3fs::meta::server
