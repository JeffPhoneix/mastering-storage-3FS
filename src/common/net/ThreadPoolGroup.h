#pragma once

#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/executors/IOThreadPoolExecutor.h>
#include <folly/executors/TimekeeperScheduledExecutor.h>
#include <folly/experimental/coro/WithCancellation.h>
#include <folly/experimental/symbolizer/Symbolizer.h>
#include <folly/synchronization/Baton.h>

#include "common/utils/CPUExecutorGroup.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/ExecutorStatsReporter.h"

namespace hf3fs::net {

// 客户端或服务器统一持有四类执行器，供处理器、工作器和监听器借用。
class ThreadPoolGroup {
 public:
  // 构造时分别确定线程预算和队列策略，运行中不会据此重建线程池。
  struct Config : public ConfigBase<Config> {
    // 分配给消息解包和服务请求处理的线程总数。
    CONFIG_ITEM(num_proc_threads, 2ul);
    // 承接异步读写的 CPU 线程数，独立于工作器的 epoll 循环数。
    CONFIG_ITEM(num_io_threads, 2ul);
    // 后台检查等任务共享的线程预算，分片时拆分这份总额。
    CONFIG_ITEM(num_bg_threads, 2ul);
    // 提供 Folly 事件循环的连接线程数，创建时同时作为上下限。
    CONFIG_ITEM(num_connect_threads, 2ul);
    // 开启后在后台组运行可取消的周期采样协程。
    CONFIG_ITEM(collect_stats, false);
    // 保留旧配置项，实际队列行为由下面各组的策略选择。
    CONFIG_ITEM(enable_work_stealing, false);  // deprecated
    // 消息处理组默认共用任务队列。
    CONFIG_ITEM(proc_thread_pool_stratetry, CPUExecutorGroup::ExecutorStrategy::SHARED_QUEUE);
    // 收发组可独立选择队列布局，影响读写任务可选的执行器。
    CONFIG_ITEM(io_thread_pool_stratetry, CPUExecutorGroup::ExecutorStrategy::SHARED_QUEUE);
    // 后台策略应用于每个分片，分组等待策略要求完整的线程组。
    CONFIG_ITEM(bg_thread_pool_stratetry, CPUExecutorGroup::ExecutorStrategy::SHARED_QUEUE);
    // Unset follows Folly defaults; only used by ThrottledLifoSem strategies.
    // 处理组使用限速唤醒信号量时可指定唤醒间隔。
    CONFIG_ITEM(proc_thread_pool_wake_up_interval, std::optional<Duration>{}, [](const auto &value) {
      // 未设置沿用默认值，显式设置允许零并拒绝负时长。
      return !value || value->count() >= 0;
    });
    // 仅节流队列使用此自旋上限，默认 SHARED_QUEUE 不读取该等待选项。
    CONFIG_ITEM(proc_thread_pool_spin_max, std::optional<Duration>{}, [](const auto &value) {
      // 保留未配置与显式零的区别，负自旋时长无效。
      return !value || value->count() >= 0;
    });
    // 收发组可单独调节限速信号量唤醒其他线程的间隔。
    CONFIG_ITEM(io_thread_pool_wake_up_interval, std::optional<Duration>{}, [](const auto &value) {
      // 仅对显式传入的收发唤醒间隔检查非负性。
      return !value || value->count() >= 0;
    });
    // 为采用限速信号量的读写队列指定自旋上限。
    CONFIG_ITEM(io_thread_pool_spin_max, std::optional<Duration>{}, [](const auto &value) {
      // 零可显式限制自旋，留空则由底层实现选择。
      return !value || value->count() >= 0;
    });
    // 后台各分片构造限速队列时共用该唤醒间隔。
    CONFIG_ITEM(bg_thread_pool_wake_up_interval, std::optional<Duration>{}, [](const auto &value) {
      // 未设置时不覆盖后台信号量默认值，设置后须非负。
      return !value || value->count() >= 0;
    });
    // 后台任务等待策略可独立设置最长自旋时间。
    CONFIG_ITEM(bg_thread_pool_spin_max, std::optional<Duration>{}, [](const auto &value) {
      // 在创建后台执行器前过滤负值，保留零和未设置两种选择。
      return !value || value->count() >= 0;
    });
  };

  // 用组件名区分各池，只有后台执行器按传入分片数和 NUMA 选项布局。
  ThreadPoolGroup(const std::string &name, const Config &config, uint32_t bgExecutorShards = 1, bool bindBgNuma = false)
      // 将配置对象地址纳入日志标识，便于区分同名实例。
      : fullname_(fmt::format("{}@{}", name, fmt::ptr(&config))),
        // 保存创建现场，未显式停止时可追溯到构造调用方。
        startStacktrace_(folly::symbolizer::getStackTraceStr()),
        // 按处理线程预算创建供 Processor 使用的执行器组。
        procThreadPool_(config.num_proc_threads(),
                        name + "Proc",
                        // 使用处理组自己的队列策略，后续空工厂参数让底层按名称建线程。
                        config.proc_thread_pool_stratetry(),
                        nullptr,
                        // 处理组固定一个分片，并关闭按分片绑定 NUMA 的选项。
                        1,
                        false,
                        // 将处理组唤醒间隔与自旋上限传给支持它们的队列。
                        config.proc_thread_pool_wake_up_interval(),
                        config.proc_thread_pool_spin_max()),
        // 为工作器投递的读写任务创建单独的 CPU 执行器组。
        ioThreadPool_(config.num_io_threads(),
                      name + "IO",
                      // 使用收发队列策略并让底层创建命名线程工厂。
                      config.io_thread_pool_stratetry(),
                      nullptr,
                      // 收发组也只建一个分片，不使用后台组的绑核配置。
                      1,
                      false,
                      // 传递收发线程自己的等待参数，避免套用处理组配置。
                      config.io_thread_pool_wake_up_interval(),
                      config.io_thread_pool_spin_max()),
        // 用后台线程总数创建执行器，供探测和周期任务选择队列。
        bgThreadPool_(config.num_bg_threads(),
                      name + "BG",
                      // 每个后台分片内采用同一种策略，默认线程工厂按组名创建。
                      config.bg_thread_pool_stratetry(),
                      nullptr,
                      // 按完整线程组分配，四线程策略下 12 个线程分两片时依次分到 8 个和 4 个。
                      bgExecutorShards,
                      // 开启时由底层尝试为各分片选择 NUMA 线程工厂。
                      bindBgNuma,
                      // 所有后台分片采用同一对等待参数。
                      config.bg_thread_pool_wake_up_interval(),
                      config.bg_thread_pool_spin_max()),
        // 连接线程池提供 Folly EventBase，IOWorker 另建 epoll 线程分派已登记连接的事件。
        connThreadPool_(config.num_connect_threads(),
                        // 最小线程数与上限取同一配置值。
                        config.num_connect_threads(),
                        // 为连接线程追加 Conn 后缀，区别于工作器的事件线程。
                        std::make_shared<folly::NamedThreadFactory>(name + "Conn")),
        // 将处理组统计绑定到其执行器名称。
        procThreadPoolReporter_(procThreadPool_),
        // 由收发组报告排队任务和线程使用情况。
        ioThreadPoolReporter_(ioThreadPool_),
        // 后台报告器从所属组聚合各执行器数据。
        bgThreadPoolReporter_(bgThreadPool_),
        // 连接报告器直接读取 Folly 线程池的统计。
        connThreadPoolReporter_(connThreadPool_),
        // 初始尚无调用方取得停止职责。
        stopping_(false) {
    // 只有启用采样时才创建长期运行的后台协程。
    if (config.collect_stats()) {
      // 保存可等待的完成结果，停机令牌负责中断协程休眠。
      future_ = co_withCancellation(cancel_.getToken(), collectStatsPeriodically())
                    // 从后台组随机选一个执行器承载本次周期任务。
                    .scheduleOn(&bgThreadPool_.randomPick())
                    // 立即启动，构造方无需等待首次采样。
                    .start();
    }
  }

  // 析构时检查是否遗漏显式停机，并为遗漏路径补做清理。
  ~ThreadPoolGroup() {
    // 已经发起过关闭时跳过警告和重复汇合。
    if (!stopping_) {
      XLOGF(WARN, "Thread pool group '{}' not stopped before destructed, created by {}", fullname_, startStacktrace_);
      // 保证正常析构路径在释放报告器和线程池前结束采样。
      stopAndJoin();
    }
  }

  // 供处理器选择解包和执行业务请求的线程。
  auto &procThreadPool() { return procThreadPool_; }
  // 供 IOWorker 为非内联收发选择任务队列。
  auto &ioThreadPool() { return ioThreadPool_; }
  // 供连接检查、探测和配置重载等后台任务使用。
  auto &bgThreadPool() { return bgThreadPool_; }
  // 监听器在这里取事件线程，工作器也在这里安排建连和重试。
  auto &connThreadPool() { return connThreadPool_; }

  // 首次调用负责等待采样退出并汇合各池，重复调用直接返回。
  void stopAndJoin();

 private:
  // 在后台线程定时读取四组执行器状态，休眠异常时结束。
  CoTask<void> collectStatsPeriodically();

 private:
  // 通过成员生命周期记录线程池组的构造和销毁。
  ConstructLog<"net::ThreadPoolGroup"> constructLog_;
  // 标识同名线程池组的具体实例，供停机日志使用。
  std::string fullname_;
  // 未按正常顺序停机时输出构造栈，帮助定位所有者。
  std::string startStacktrace_;
  // 处理器借用此组分派消息，服务组先停再由外层汇合。
  CPUExecutorGroup procThreadPool_;
  // 非内联收发在这里运行，排队任务可持有连接强引用。
  CPUExecutorGroup ioThreadPool_;
  // 后台组承载检查协程和可选采样，停池前需先结束长期任务。
  CPUExecutorGroup bgThreadPool_;
  // 连接线程提供套接字所属的事件循环，监听器释放套接字时仍需它运行。
  folly::IOThreadPoolExecutor connThreadPool_;
  // 引用处理组并持有按线程池名区分的统计记录器。
  ExecutorStatsReporter<CPUExecutorGroup> procThreadPoolReporter_;
  // 收发组的统计覆盖执行器队列，不含独立的 epoll 线程。
  ExecutorStatsReporter<CPUExecutorGroup> ioThreadPoolReporter_;
  // 通过后台执行器组获取各分片合计的线程和任务数量。
  ExecutorStatsReporter<CPUExecutorGroup> bgThreadPoolReporter_;
  // 连接池使用 IO 执行器对应的报告器特化。
  ExecutorStatsReporter<folly::IOThreadPoolExecutor> connThreadPoolReporter_;
  // 取消范围仅覆盖本组创建的采样协程。
  folly::CancellationSource cancel_;
  // 未开启采样时没有有效结果，停机时须先判断能否等待。
  folly::SemiFuture<Void> future_;
  // 置位表示已经有人开始关闭，不能据此判断所有线程都已退出。
  std::atomic_bool stopping_;
};

}  // namespace hf3fs::net
