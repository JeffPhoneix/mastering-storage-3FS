#ifdef ENABLE_FUSE_APPLICATION

#include "FuseApplication.h"

// 启用应用框架时，由基类统一驱动参数解析、初始化、挂载和停机。
int main(int argc, char *argv[]) {
  // 允许后续解析阶段继续处理首次解析时尚未识别的命令行选项。
  gflags::AllowCommandLineReparsing();
  using namespace hf3fs;
  // 临时应用对象存活到 run 完成停机，进程沿用主循环的退出码。
  return fuse::FuseApplication().run(argc, argv);
}
#else
#include <cstdlib>
#include <folly/ScopeGuard.h>

#include "FuseBuildInfo.h"
#include "FuseConfig.h"
#include "FuseMainLoop.h"
#include "FuseOps.h"
#include "common/logging/LogInit.h"

using namespace hf3fs;
using namespace hf3fs::fuse;

// 未启用应用框架时，入口直接用同一份配置准备客户端和挂载参数。
int main(int argc, char *argv[]) {
  // 在配置初始化调用 folly 解析命令行前允许重复解析。
  gflags::AllowCommandLineReparsing();
  // 客户端会保存配置地址，因此配置对象必须活到客户端停止之后。
  FuseConfig hf3fsConfig;
  // 解析命令行覆盖项并加载本地配置，失败时还没有启动 IB 设备。
  if (auto res = hf3fsConfig.init(&argc, &argv); !res) {
    XLOGF(ERR, "Init fuse config failed: {}", res.error());
    // 保留配置错误日志并以失败状态结束进程。
    return EXIT_FAILURE;
  }

  // 在客户端创建 RDMA 缓冲池和连接之前启动配置指定的 IB 设备。
  auto ibResult = net::IBManager::start(hf3fsConfig.ib_devices());
  // 设备管理器启动失败按致命错误处理，无法继续准备客户端。
  XLOGF_IF(FATAL, !ibResult, "Failed to start IBManager: {}", ibResult.error());
  // 最先登记的停机守卫最后执行，让客户端能在设备关闭前完成清理。
  SCOPE_EXIT { hf3fs::net::IBManager::stop(); };

  // 直接启动模式从本地配置生成挂载进程的日志设置。
  auto logConfigStr = logging::generateLogConfig(hf3fsConfig.log(), String("hf3fs_fuse"));
  XLOGF(INFO, "LogConfig: {}", logConfigStr);
  // 应用日志配置，初始化失败时终止启动。
  logging::initOrDie(logConfigStr);
  XLOGF(INFO, "{}", VersionInfo::full());
  XLOGF(INFO, "FUSE build mode: {}", fuseBuildMode());

  // 在客户端开始记录请求指标前启动监控。
  auto monitorResult = monitor::Monitor::start(hf3fsConfig.monitor());
  // 监控启动失败会终止进程，后续不会创建挂载会话。
  XLOGF_IF(FATAL, !monitorResult, "Start monitor failed: {}", monitorResult.error());

  // 单独获取物理主机名，供应用身份区分宿主机和容器。
  auto physicalHostnameRes = SysResource::hostname(/*physicalMachineName=*/true);
  // 缺少宿主机身份时终止启动，避免解引用失败结果。
  XLOGF_IF(FATAL, !physicalHostnameRes, "Get physical hostname failed: {}", physicalHostnameRes.error());

  // 再读取容器内可见的主机名，作为应用的容器标识。
  auto containerHostnameRes = SysResource::hostname(/*physicalMachineName=*/false);
  // 容器名查询失败同样按致命错误处理。
  XLOGF_IF(FATAL, !containerHostnameRes, "Get container hostname failed: {}", containerHostnameRes.error());

  // 直接启动路径自行组装传给客户端的应用信息。
  flat::AppInfo appInfo;
  // 客户端用集群标识设置挂载名称并连接对应集群。
  appInfo.clusterId = hf3fsConfig.cluster_id();
  // 将宿主机名写入物理节点身份字段。
  appInfo.hostname = *physicalHostnameRes;
  // 容器名独立保存，避免覆盖宿主机身份。
  appInfo.podname = *containerHostnameRes;
  // 记录挂载进程自身的进程号。
  appInfo.pid = SysResource::pid();
  // 客户端构造注册信息时会使用当前二进制的发布版本。
  appInfo.releaseVersion = flat::ReleaseVersion::fromVersionInfo();

  // 获取异步处理器持有的客户端集合，后续回调通过同一单例访问它。
  auto &d = AsyncFuse::getFuseClientsInstance();
  // 在挂载前准备身份映射、令牌及各服务客户端，失败时尚未启动请求池。
  if (auto res = d.init(appInfo, hf3fsConfig.mountpoint(), hf3fsConfig.token_file(), hf3fsConfig); !res) {
    // 客户端未就绪时终止进程，避免向内核暴露无法服务的挂载。
    XLOGF(FATAL, "Init fuse clients failed: {}", res.error());
  }
  // 此守卫在请求池停机之后、IB 设备关闭之前停止客户端。
  SCOPE_EXIT { d.stop(); };

  // 启动协程池以接收 libfuse 回调提交的任务。
  AsyncFuse::getInstance().init(hf3fsConfig);
  // 即使主循环在创建会话前失败也会停止请求池，重复停机由内部守卫合并。
  SCOPE_EXIT { AsyncFuse::getInstance().stop(); };

  // 用本地配置进入共用挂载循环，返回进程状态前按逆序执行停机守卫。
  return fuseMainLoop(argv[0],
                      hf3fsConfig.allow_other(),
                      hf3fsConfig.mountpoint(),
                      hf3fsConfig.io_bufs().max_buf_size(),
                      hf3fsConfig.cluster_id(),
                      hf3fsConfig.extra_args());
}

#endif
