#pragma once

#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>

#include "common/utils/ConfigBase.h"

namespace hf3fs::kv::fdb {
// 上下文复制这组启动参数，分别用于进程网络、数据库句柄和每次事务尝试。
struct FDBConfig : public ConfigBase<FDBConfig> {
  // 非空路径指定集群，也是兼容入口判定嵌套配置生效的依据。
  CONFIG_ITEM(clusterFile, "", [](auto &c) -> bool { return !c.empty(); });
  // 开启后要求提供外部客户端库，并按每版本线程数扩展业务池。
  CONFIG_ITEM(enableMultipleClient, false);
  // 未指定单个库文件时，从这个目录加载外部客户端。
  CONFIG_ITEM(externalClientDir, "");
  // 同时配置目录和文件时，初始化优先选用此文件。
  CONFIG_ITEM(externalClientPath, "");
  // 正数同时决定每版本客户端线程数和多客户端模式下的业务句柄数。
  CONFIG_ITEM(multipleClientThreadNum, 4L, ConfigCheckers::checkPositive);
  // 空串跳过跟踪设置，非空时原样交给 FDB 的跟踪选项。
  CONFIG_ITEM(trace_file, "");
  // 仅开启跟踪后才把输出格式传给网络层。
  CONFIG_ITEM(trace_format, "json");
  // 真值只为业务库启用 CAUSAL_READ_RISKY，控制库始终跳过此项。
  CONFIG_ITEM(casual_read_risky, false);
  // Existing settings keep their legacy types and zero = no override semantics.
  // 旧版按整秒设置默认退避，仅在 default_backoff_seconds 缺省且本项非零时下发。
  CONFIG_ITEM(default_backoff, 0);

  // Absent optional values do not override FDB defaults and are omitted from TOML dumps.
  // Network knobs are process-wide and require restart. Duration knobs use seconds.
  // 允许缺省和显式零，拒绝负数、无穷大及非数值。
  static bool checkNonnegativeDouble(std::optional<double> v) { return !v || (std::isfinite(*v) && *v >= 0.0); }
  // 用较宽的配置类型接收整数，再检查是否适合非负的有符号 32 位参数。
  static bool checkNonnegativeInt32(std::optional<int64_t> v) {
    // 缺省时不改客户端设置，显式值包含上下界。
    return !v || (*v >= 0 && *v <= std::numeric_limits<int32_t>::max());
  }
  // When present this overrides legacy default_backoff, including an explicit zero.
  // 以秒配置默认退避，可用小数表达不足一秒的等待。
  CONFIG_ITEM(default_backoff_seconds, std::optional<double>{}, checkNonnegativeDouble);
  // 网络线程忙等阈值按秒下发，未设置时沿用客户端选择。
  CONFIG_ITEM(busy_wait_threshold, std::optional<double>{}, checkNonnegativeDouble);
  // 获取读版本请求的批处理超时，以秒计。
  CONFIG_ITEM(grv_batch_timeout, std::optional<double>{}, checkNonnegativeDouble);
  // 控制第二次请求可用预算的增长量，显式零也传给客户端。
  CONFIG_ITEM(second_request_budget_growth, std::optional<double>{}, checkNonnegativeDouble);
  // 限制第二次请求可积累的预算，与增长量分别配置。
  CONFIG_ITEM(second_request_max_budget, std::optional<double>{}, checkNonnegativeDouble);
  // 第二次请求的基础等待时间以秒传给网络层。
  CONFIG_ITEM(base_second_request_time, std::optional<double>{}, checkNonnegativeDouble);
  // 限制回复字节数，显式零不能用来表示缺省。
  CONFIG_ITEM(reply_byte_limit, std::optional<int64_t>{}, [](std::optional<int64_t> v) {
    // 指定时必须至少为一个字节且不超过有符号 32 位上限。
    return !v || (*v > 0 && checkNonnegativeInt32(v));
  });
  // 每个库都会设置位置缓存容量，默认两百万，允许显式设零。
  CONFIG_ITEM(location_cache_size, int64_t{2000000}, [](int64_t v) { return checkNonnegativeInt32(v); });
  // 为业务库和控制库提供相同的数据中心标识。
  CONFIG_ITEM(datacenter_id, std::optional<std::string>{});
  // 机器标识按字符串传递，缺省时跳过该库选项。
  CONFIG_ITEM(machine_id, std::optional<std::string>{});
  // 为每个数据库句柄配置可同时保留的观察请求上限。
  CONFIG_ITEM(max_watches, std::optional<int64_t>{}, [](std::optional<int64_t> v) {
    // 缺省之外只接受零到一百万，零会作为实际上限传入。
    return !v || (*v >= 0 && *v <= 1000000);
  });
  // FDB 7.1.11 accepts [32, CLIENT_KNOBS->TRANSACTION_SIZE_LIMIT], whose default is 10 MB.
  // 限制单次事务大小，单位为字节，与单个值的上限分开设置。
  CONFIG_ITEM(transaction_size_limit, std::optional<int64_t>{}, [](std::optional<int64_t> v) {
    // 本地按默认客户端范围检查，实际客户端仍会校验选项。
    return !v || (*v >= 32 && *v <= 10000000);
  });
  // A transaction-specific FDBRetryStrategy maxBackoff takes precedence over this DB default.
  // 以毫秒设置库级重试延迟上限，显式零也会下发，事务级 maxBackoff 优先。
  CONFIG_ITEM(transaction_max_retry_delay_ms, std::optional<int64_t>{}, checkNonnegativeInt32);
  // These change transaction semantics; absent or false does not enable the flag.
  // 仅显式为真时把风险写加入每次事务都要恢复的选项表。
  CONFIG_ITEM(causal_write_risky, std::optional<bool>{});
  // Transactions never use the GRV cache (use_grv_cache). 3FS transactions rely on
  // read-your-writes, so read_your_writes_disable is accepted and ignored.
  // 兼容旧配置名，建库时不会据此启用读版本缓存或关闭读己之写。
  CONFIG_DEPRECATED(use_grv_cache, read_your_writes_disable);
  // 优先级通过事务选项实现，重置后也要再次设置。
  CONFIG_ITEM(transaction_priority, std::optional<std::string>{}, [](const std::optional<std::string> &v) {
    // 缺省和 default 都不加标志，另外两种取值对应不同的 FDB 优先级。
    return !v || *v == "default" || *v == "batch" || *v == "system_immediate";
  });
  // 开启后仍可创建读写事务并暂存变更，调用 commit 时一律在本地拒绝。
  CONFIG_ITEM(readonly, false);
  // 非零时设置进程级单值字节上限，零表示跳过设置。
  CONFIG_ITEM(value_size_limit, 0);
};

}  // namespace hf3fs::kv::fdb
