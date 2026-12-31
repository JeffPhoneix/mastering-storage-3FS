#pragma once

#include <folly/logging/xlog.h>

#include "meta_cache_directory/client/ControlView.h"
#include "meta_cache_directory/client/Directory.h"
#include "meta_cache_directory/client/DirectoryController.h"
#include "meta_cache_directory/client/ReadSessions.h"
#include "meta_cache_directory/client/Validator.h"
#include "meta_cache_directory/client/Writer.h"

namespace hf3fs::meta_cache_directory::client {

// Everything a process needs to take part in the cache protocol, with one
// lifecycle: control view, RPC/RDMA directory, failure controller, writer and
// validator. `controlEngine` must provide safe, fresh read versions: Meta uses
// HybridKvEngine::controlEngine(), whose FDB database has causal_read_risky off.
// MemKV uses the same store as business transactions. ControlStore also uses
// this engine for lifecycle transitions and recovery fences; it must outlive
// this object, together with `rpc` and `config`.
// MetaServer 通过同一客户端为事务写入、缓存校验和读会话提供目录访问。
class CacheClient {
 public:
  // 三组配置分别交给通信层、故障控制器和事务登记器。
  struct Config : ConfigBase<Config> {
    // 指定目录请求超时和预注册读缓冲池的容量。
    CONFIG_OBJ(directory, RpcDirectory::Config);
    // 控制探测周期、连续失败判定和控制变更退避。
    CONFIG_OBJ(controller, DirectoryController::Config);
    // 决定业务事务声明哪些冲突键以及服务端如何恢复登记。
    CONFIG_OBJ(writer, Writer::Config);
  };

  // 控制引擎、网络客户端和配置由外部持有，须比 CacheClient 活得更久。
  CacheClient(kv::IKVEngine &controlEngine, net::Client &rpc, const Config &config)
      // 控制记录和恢复屏障使用能取得新鲜读版本的引擎。
      : store_(controlEngine),
        // 让各条路径从同一个发布源取得分片许可。
        view_(store_),
        // 用传入的网络客户端发 RPC 并为单边读预分配本地空间。
        directory_(rpc, config.directory()),
        // 控制器根据周期探测结果经控制存储推进故障分片的退出。
        controller_(store_, directory_, view_, config.controller()),
        // 写事务按许可选择直接提交或先向目录登记。
        writer_(directory_, view_, config.writer()),
        // 读缓存通过目录公开的桶值判断本地副本是否仍有效。
        validator_(directory_, view_),
        // 会话上报和查询借用相同的路由信息，但不读取缓存桶。
        readSessions_(directory_, view_) {
    // `config` outlives this object, and with it every refresh.
    // 每轮刷新重新读取热配置，跳过写屏障时发现非旁路分片会触发致命检查。
    view_.requireBypassWhen([&config] { return config.writer().unsafe_skip_bypass_write_fences(); });
  }
  // Callers must co_await stop() first.
  // 析构只诊断遗漏的停机步骤，无法代替异步排空。
  ~CacheClient() { XLOGF_IF(DFATAL, started_, "CacheClient destroyed without stop()"); }

  // Takes the first control snapshot synchronously so permits exist before the
  // first transaction, then starts the refresh/controller.
  // MetaServer 在创建缓存和跟踪事务引擎前等待首轮刷新及后台任务启动。
  CoTryTask<void> start(CPUExecutorGroup &executor) {
    // 已启动时不重复注册周期任务。
    if (started_) co_return Void{};
    // 正常停机已关闭写入入口，不能在原对象上重新启动。
    if (stopped_) co_return makeError(StatusCode::kInvalidConfig, "cache client is stopped");
    // 首份快照读取失败就向上传错，此时还没有启动后台循环。
    CO_RETURN_ON_ERROR(co_await view_.refresh());
    // 先启动许可刷新，再把故障探测交给同一执行器。
    if (!view_.start(executor) || !controller_.start(executor)) {
      // 任一组件拒绝启动都要撤销已启动的刷新任务。
      co_await view_.stop();
      // 等待控制器退出后才把启动失败交给调用者。
      co_await controller_.stop();
      // 此处没有设置永久停机标记。
      co_return makeError(StatusCode::kInvalidConfig, "cache client components refused to start");
    }
    // 只有两个组件都接受启动，后续 stop 才需要排空。
    started_ = true;
    // 返回成功后上层可向事务和读会话分发组件引用。
    co_return Void{};
  }

  // MetaServer 先停业务请求和后台写入来源，这里只排空 Writer 受理的尝试并停止控制任务。
  CoTask<void> stop() {
    // 进入停机就会清除 started_，再次调用不会等待前一次停机完成。
    if (!started_) co_return;
    // 清除运行标志并永久关闭本对象的启动入口。
    started_ = false;
    stopped_ = true;
    // Drain accepted writers while their directory and permits are still alive.
    // 关闭 prepare 入口并等在途计数归零，读会话和缓存校验不计入其中。
    co_await writer_.stop();
    // 停止可能继续发起探测和控制变更的任务。
    co_await controller_.stop();
    // 最后等待许可刷新退出，之后才能销毁控制存储。
    co_await view_.stop();
  }

  // CacheAwareKVEngine 把此引用传给每个跟踪事务。
  Writer &writer() { return writer_; }
  // MetaCache 用此引用校验点查结果和父目录列表。
  Validator &validator() { return validator_; }
  // MetaServer 经 MetaOperator 将此引用交给 ReadSessionManager。
  ReadSessionClient &readSessions() { return readSessions_; }

 private:
  // 控制存储封装分片生命周期变更所用的键值事务。
  ControlStore store_;
  // 持有后台刷新发布的不可变控制快照。
  ControlView view_;
  // 负责批量 RPC 和读桶所需的 RDMA 缓冲池。
  RpcDirectory directory_;
  // 以主动探测结果判断是否发起分片退役。
  DirectoryController controller_;
  // 跟踪从准备登记到前台收尾的在途写事务。
  Writer writer_;
  // 将目录读结果转换成缓存可用性判定。
  Validator validator_;
  // 根据 inode 所属分片分发会话请求。
  ReadSessionClient readSessions_;
  // 标记成功启动且尚未进入停机的阶段。
  bool started_ = false;
  // 区分从未启动和已经正常关闭的对象。
  bool stopped_ = false;
};

}  // namespace hf3fs::meta_cache_directory::client
