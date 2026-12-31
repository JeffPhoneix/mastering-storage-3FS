#include "FuseMainLoop.h"

#include <algorithm>
#include <folly/ScopeGuard.h>
#include <folly/logging/xlog.h>
#include <string_view>

#include "FuseBdi.h"
#include "FuseOps.h"
#include "FuseSessionLoop.h"

namespace hf3fs::fuse {
// 将两种启动入口的参数转换为低层会话，按实际完成的挂载步骤登记退出动作。
int fuseMainLoop(const String &programName,
                 bool allowOther,
                 const String &mountpoint,
                 size_t maxbufsize,
                 const String &clusterId,
                 const std::vector<String> &extraArgs) {
  // 回调和主循环共享同一组客户端，在这里发布会话指针和挂载权限模式。
  auto &d = AsyncFuse::getFuseClientsInstance();
  // 复制静态操作表，hf3fs_read 投递读协程，hf3fs_write 复制载荷失败时直接回复错误。
  auto ops = getFuseOps();
  // 关闭轮询时只清除本次会话的 poll 回调，后续仍会创建共享轮询状态。
  if (!d.config->enable_fuse_poll()) ops.poll = nullptr;

  // 每取得一项资源才压入对应清理动作，避免失败时卸载尚未挂载的会话。
  std::stack<std::function<void()>> onStopHooks;
  // 正常退出和中途返回都由同一守卫回收已登记的资源。
  SCOPE_EXIT {
    // 从最后成功的步骤逐层回退，直到参数清理动作也执行完毕。
    while (!onStopHooks.empty()) {
      // 先执行栈顶动作，使卸载和移除信号处理器都早于会话销毁。
      onStopHooks.top()();
      // 移除已执行的动作，下一轮处理更早取得的资源。
      onStopHooks.pop();
    }
  };

  // 先用字符串容器持有全部参数，等扩容结束后再提取字符指针。
  std::vector<std::string> fuseArgs;
  // 首项保留给程序名，使挂载点和选项从下一项开始解析。
  fuseArgs.push_back(programName);
  // 允许挂载者以外的用户访问时，同时启用内核权限检查。
  if (allowOther) {
    fuseArgs.push_back("-o");
    // 让内核允许其他用户向这个挂载发起请求。
    fuseArgs.push_back("allow_other");
    fuseArgs.push_back("-o");
    // 要求内核按文件权限检查访问，客户端也会据此决定是否复查权限。
    fuseArgs.push_back("default_permissions");
  }
  fuseArgs.push_back("-o");
  // 请求挂载辅助程序在文件系统进程退出时自动卸载。
  fuseArgs.push_back("auto_unmount");
  fuseArgs.push_back("-o");
  // 按缓冲池单块字节数请求 max_read，处理 FUSE_INIT 时 handleInit 还会设置连接的同名字段。
  fuseArgs.push_back(fmt::format("max_read={}", maxbufsize));
  // 把挂载目录作为位置参数，后续使用 libfuse 解析出的路径。
  fuseArgs.push_back(mountpoint);
  fuseArgs.push_back("-o");
  // 在挂载信息中标明此 FUSE 文件系统的子类型。
  fuseArgs.push_back("subtype=hf3fs");
  fuseArgs.push_back("-o");
  // 将集群标识写入挂载源名称，便于区分同机上的多个集群。
  fuseArgs.push_back("fsname=hf3fs." + clusterId);
  // 按配置顺序为每个附加参数单独添加选项前缀，保留其中的逗号列表。
  for (const auto &s : extraArgs) {
    fuseArgs.push_back("-o");
    // 原样保留选项值，交由 libfuse 继续解析。
    fuseArgs.push_back(s);
  }

  // blob Acl checks defer to the kernel when it verifies permissions itself
  // (FuseClients::checkBlobAcl): record whether default_permissions made it
  // into the final option set - the allow_other bundle above or an extra arg
  // (option values are comma-separated lists, so match whole tokens)
  // 这里扫描所有参数，连程序名和挂载路径也参与匹配，标记反映的是解析前的文本。
  // 标记为真时 checkBlobAcl 仅对映射身份复查权限，特殊文件的创建和可见性也受此标记约束。
  d.kernelChecksPermission = std::any_of(fuseArgs.begin(), fuseArgs.end(), [](const std::string &arg) {
    // 用视图逐段缩短待检查范围，保留原字符串供后续解析。
    std::string_view sv(arg);
    // 每轮检查一个逗号分隔项，命中即结束，否则一直检查到当前参数末尾。
    while (true) {
      // 同一项 -o 可携带多个选项，最后一段没有逗号也要检查。
      auto pos = sv.find(',');
      // 只接受完整选项名，避免带前后缀的值误开启内核检查标记。
      if (sv.substr(0, pos) == "default_permissions") {
        return true;
      }
      // 末项也未命中时，当前参数已无剩余选项可检查。
      if (pos == std::string_view::npos) {
        // 让外层继续检查其他参数，全部不匹配才会关闭该标记。
        return false;
      }
      // 跳过已检查的选项和分隔符，连续逗号也能推进扫描位置。
      sv.remove_prefix(pos + 1);
    }
  });

  // 这里仅保存指针，字符存储仍由上面的字符串容器持有。
  std::vector<char *> fuseArgsPtr;
  // 按组装顺序建立参数指针数组，此后不再向字符串容器追加元素。
  for (auto &arg : fuseArgs) {
    // 适配 libfuse 的可写指针签名，未向它转交原字符串的所有权。
    fuseArgsPtr.push_back(const_cast<char *>(arg.c_str()));
  }

  // 初始参数借用指针数组，解析器另行分配的参数由 fuse_opt_free_args 回收。
  struct fuse_args args = FUSE_ARGS_INIT((int)fuseArgsPtr.size(), fuseArgsPtr.data());
  // struct fuse_args args = FUSE_ARGS_INIT(argc, argv);
  // 保存解析出的挂载点及单线程等控制选项。
  struct fuse_cmdline_opts opts;
  // 创建多线程收包循环的配置，独立于客户端的异步协程池。
  struct fuse_loop_config *config = fuse_loop_cfg_create();
  // 此守卫后注册，退出时先释放已用完的循环配置，再执行清理栈。
  SCOPE_EXIT { fuse_loop_cfg_destroy(config); };

  // 解析失败时只登记了循环配置的释放动作，尚未创建会话。
  if (fuse_parse_cmdline(&args, &opts) != 0) {
    // 两种启动入口都会在收到失败码后停止已启动的请求池和客户端。
    return 1;
  }

  // 解析成功后即登记释放动作，使挂载前的早退也能回收解析结果。
  onStopHooks.push([&] {
    // 释放解析器为挂载路径分配的内存。
    free(opts.mountpoint);
    // 由 libfuse 按参数所有权标记释放解析后分配的参数。
    fuse_opt_free_args(&args);
  });

  if (opts.show_help) {
    printf("This is hf3fs fuse!\n");
    fuse_cmdline_help();
    fuse_lowlevel_help();
    return 0;
  } else if (opts.show_version) {
    printf("What's my version?\n");
    fuse_lowlevel_version();
    return 0;
  }

  // 缺少解析后的挂载路径时不能建立内核挂载，直接按失败退出。
  if (opts.mountpoint == nullptr) {
    printf("No mountpoint.\n");
    return 1;
  }

  // 用筛选后的回调表建立会话，回调从单例获取客户端，无需额外用户数据。
  d.se = fuse_session_new(&args, &ops, sizeof(ops), NULL);
  // 创建失败时没有可销毁的会话，只回收参数和循环配置。
  if (d.se == nullptr) {
    return 1;
  }
  // 在通知器独占锁下发布会话，发送通知时持共享锁借用该指针。
  d.notifier.setSession(d.se);
  // 轮询订阅闭包持有共享状态，即使比内核会话活得更久，关闭后也会跳过发送。
  d.pollSession = std::make_shared<IoRingPollSession>();
  // 会话创建成功就登记销毁，覆盖信号安装失败和挂载失败等早退路径。
  onStopHooks.push([&] {
    // Also covers mount/INIT failures where libfuse never calls destroy.
    // 请求协程可能等待通知任务唤醒，stop 先等请求池退出，再停周期同步、排空通知并撤回会话指针。
    AsyncFuse::getInstance().stop();
    // 轮询另走独立通道，独占锁等在途发送结束并禁止新发送，解锁后停止重试线程并丢弃剩余重试。
    d.pollSession->close();
    // 若销毁触发 hf3fs_destroy，它与上面的显式停机共用 AsyncFuse::stop 的一次性守卫。
    fuse_session_destroy(d.se);
    // 清空客户端保存的裸指针，标明会话已失效。
    d.se = nullptr;
  });

  // 信号接管失败就放弃挂载，已登记的会话清理仍会执行。
  if (!installFuseSignalHandlers(d.se)) {
    return 1;
  }
  // 安装成功才登记移除动作，执行时会话指针仍然有效。
  onStopHooks.push([&] { fuse_remove_signal_handlers(d.se); });

  // 挂载失败直接返回 1，不重试也不调用卸载，清理栈先移除信号处理器再拆除会话。
  if (fuse_session_mount(d.se, opts.mountpoint) != 0) {
    return 1;
  }

  // 挂载成功后退出时先卸载，再移除信号处理器，即使稍后无法进入收包循环也如此。
  onStopHooks.push([&] { fuse_session_unmount(d.se); });
  // 非零时尝试设置回写设备的 min_bytes，能读取 max_bytes 时最多取其一半，失败仍继续。
  setBdiMinDirtyBytes(opts.mountpoint, d.config->bdi_min_dirty_bytes());

  // 控制多线程循环是否为工作线程克隆 FUSE 设备描述符。
  fuse_loop_cfg_set_clone_fd(config, d.cloneFd);
  // 指定请求减少时多线程循环保留的空闲线程上限。
  fuse_loop_cfg_set_idle_threads(config, d.maxIdleThreads);
  // 客户端取配置值与逻辑核数一半向上取整后的较小值，探测不到核数时只用配置值。
  fuse_loop_cfg_set_max_threads(config, d.maxThreads);
  // 挂载成功后才进入分发循环，收到 FUSE_INIT 时由 hf3fs_init 调用 handleInit 协商连接能力。
  return runFuseSessionLoop(d.se, config, opts.singlethread);
}
}  // namespace hf3fs::fuse
