#pragma once

#include <array>
#include <cassert>
#include <cstdint>
#include <folly/Conv.h>
#include <folly/logging/xlog.h>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "common/app/NodeId.h"
#include "common/monitor/Recorder.h"
#include "common/monitor/Sample.h"
#include "common/serde/Serde.h"
#include "common/utils/Duration.h"
#include "common/utils/MurmurHash3.h"
#include "common/utils/Reflection.h"
#include "common/utils/Result.h"
#include "common/utils/SerDeser.h"
#include "common/utils/Status.h"
#include "common/utils/StatusCode.h"
#include "common/utils/TypeTraits.h"
#include "common/utils/Uuid.h"
#include "fbs/core/user/User.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Schema.h"
#include "fbs/meta/Service.h"
#include "fbs/mgmtd/ChainRef.h"
#include "fbs/mgmtd/RoutingInfo.h"
#include "fmt/core.h"

namespace hf3fs::meta {

// 分开判断预期结果、可重试性、节点故障与会话清理需求，供不同收尾路径使用。
struct ErrorHandling {
  // 有值或得到预期业务错误时，客户端停止重发，服务端操作驱动也跳过事务退避。
  static bool success(const auto &result) { return !result.hasError() || success(result.error()); }

  // The operation was performed successfully, or an expected error code was returned
  // 返回真表示操作得到预期答复，调用者仍需把原业务错误传回上层。
  static bool success(const Status &status) {
    // 提取原始码，保留所属子系统信息。
    auto code = status.code();
    // 先按错误域选择允许作为终态的码。
    switch (StatusCode::typeOf(code)) {
      // 通用错误中只承认下列明确结果。
      case StatusCodeType::Common:
        switch (code) {
          // 正常完成无需再次请求。
          case StatusCode::kOK:
          // 请求参数不合法应直接反馈给调用者。
          case StatusCode::kInvalidArg:
          // 不支持的能力也属于确定答复。
          case StatusCode::kNotSupported:
          // 认证失败保留原错误，不能当成节点无响应。
          case StatusCode::kAuthenticationFail:
            // 客户端可结束重试并清除该节点的错误标记。
            return true;
          default:
            // 其他通用错误进入失败处理。
            return false;
        }
      // 元数据域同时兼容单列的旧码与按区间分配的状态。
      case StatusCodeType::Meta:
        switch (code) {
          // 查找缺失是可直接返回的业务结果。
          case MetaCode::kNotFound:
          // 非空目录不能按空目录删除。
          case MetaCode::kNotEmpty:
          // 路径组件类型不满足目录要求。
          case MetaCode::kNotDirectory:
          // 跟随链接次数超限应交给调用方处理。
          case MetaCode::kTooManySymlinks:
          // 目标是目录而请求不接受目录。
          case MetaCode::kIsDirectory:
          // 名称冲突由上层决定是否改名或复用。
          case MetaCode::kExists:
          // 权限检查已得出拒绝结论。
          case MetaCode::kNoPermission:
          // 文件操作遇到非文件目标。
          case MetaCode::kNotFile:
          // 布局参数无效属于可预期的请求结果。
          case MetaCode::kInvalidFileLayout:
          // 仍有块待删除也算预期答复，单独查询重试性时规则不同。
          case MetaCode::kMoreChunksToRemove:
          // 名称超限无需在当前请求中重复解析。
          case MetaCode::kNameTooLong:
            // 以上状态不计入守卫的非预期失败数。
            return true;
          default:
            // 其余元数据码仅在预期区间内通过，右端重试边界不包含在内。
            return (code >= MetaCode::kExpected && code < MetaCode::kRetryable);
        }
      default:
        // 未列出的错误域不作为预期答复。
        return false;
    }
  }

  // 客户端用它筛选可重发的错误，服务端用它决定是否保存幂等错误结果，事务重试另由 FDBRetryStrategy 判定。
  static bool retryable(const Status &status) {
    // 保留完整码值供例外和区间规则比较。
    auto code = status.code();
    // 不同来源的错误有不同的默认重试策略。
    switch (StatusCode::typeOf(code)) {
      // 通用错误即使未被视为预期答复也不自动重发。
      case StatusCodeType::Common:
        return false;
      // 元数据错误先按具体原因覆盖默认区间规则。
      case StatusCodeType::Meta:
        switch (code) {
          // 目标缺失时结束本次查找。
          case MetaCode::kNotFound:
          // 目录非空需要外部状态改变。
          case MetaCode::kNotEmpty:
          // 重发无法改变路径组件的类型要求。
          case MetaCode::kNotDirectory:
          // 同一路径触发链接上限时停止。
          case MetaCode::kTooManySymlinks:
          // 目录不能满足本次目标类型要求。
          case MetaCode::kIsDirectory:
          // 已存在的名称冲突不在此循环解决。
          case MetaCode::kExists:
          // 原身份无权执行操作时停止。
          case MetaCode::kNoPermission:
          // 检测到元数据不一致时向上暴露错误。
          case MetaCode::kInconsistent:
          // 目标不符合文件操作要求。
          case MetaCode::kNotFile:
          // 文件系统状态异常不由本次请求重试修复。
          case MetaCode::kBadFileSystem:
          // 布局非法需要修正输入或元数据。
          case MetaCode::kInvalidFileLayout:
          // 文件存在空洞时保留诊断结果。
          case MetaCode::kFileHasHole:
          // 过长的名称需由请求方修改。
          case MetaCode::kNameTooLong:
          // 请求已取消，不再发起新尝试。
          case MetaCode::kRequestCanceled:
          // 内部逻辑错误不能靠重复执行掩盖。
          case MetaCode::kFoundBug:
            // 这组错误即使未通过预期结果判断也立即结束。
            return false;
          // 打开过程的截断失败允许重试，还需检查遗留会话。
          case MetaCode::kOTruncFailed:
          // 此处虽返回真，retryImpl 已在 success 分支把该错误交还上层，不会因此重发。
          case MetaCode::kMoreChunksToRemove:
          // 服务繁忙可在退避后再试。
          case MetaCode::kBusy:
          // 读会话上报可尝试另一台已就绪的节点。
          case MetaCode::kReadSessionNotReady:
          // 编号分配失败允许重新尝试。
          case MetaCode::kInodeIdAllocFailed:
            // 允许上层在剩余预算内安排下一轮。
            return true;
          default:
            // 未单列的预期码也低于此界，不能仅凭这里返回真就重发。
            return code < MetaCode::kNotRetryable;
        }
      // 元数据操作也可能透传底层存储客户端错误。
      case StatusCodeType::StorageClient:
        switch (code) {
          // 找不到块时不在元数据请求层反复读取。
          case StorageClientCode::kChunkNotFound:
          // 校验和不匹配需要把错误交给上层。
          case StorageClientCode::kChecksumMismatch:
          // 只读服务端拒绝本次操作时停止。
          case StorageClientCode::kReadOnlyServer:
          // fail-fast like kReadOnlyServer: an ACL denial won't clear on retry, and meta
          // may forward it converted from a storage op (e.g. queryLength on sync/close).
          // 存储权限拒绝直接返回，避免重复相同的鉴权。
          case StorageClientCode::kAccessDenied:
          // 存储端报告的内部错误同样终止。
          case StorageClientCode::kFoundBug:
            // 这些错误不会触发客户端外层重发。
            return false;
          default:
            // 其他存储客户端错误默认允许重试。
            return true;
        }
      default:
        // 其余域默认可重试，远端未实现的 RPC 方法除外。
        return code != RPCCode::kInvalidMethodID;
    }
  }

  // 达到故障阈值时 retryImpl 将节点加入避让集合，只有继续重试才会重新选服。
  static bool serverError(const Status &status) {
    // 按故障来源区分连通性问题和业务错误。
    switch (StatusCode::typeOf(status.code())) {
      // 事务错误只取网络故障，避免把普通事务冲突归咎于节点。
      case StatusCodeType::Transaction:
        // 返回真时客户端递增节点失败次数。
        return status.code() == TransactionCode::kNetworkError;
      // RPC 域整体纳入故障判断，重试资格仍单独计算。
      case StatusCodeType::RPC:
        return true;
      default:
        // 读会话上报遇到 kReadSessionNotReady 会单独避让该节点，不累加这里的故障次数。
        return false;
    }
  }

  // openCreate 累积此标记，重试最终失败且本次负责所传会话时，才据此登记延迟清理。
  static bool needPruneSession(const Status &error) {
    // 后续重试即使成功，openV2 也会把已有标记留给共享会话的最后一个释放者。
    auto code = error.code();
    // 按错误来源判断服务端是否可能已完成部分操作。
    switch (StatusCode::typeOf(code)) {
      // 事务结果不确定时会话记录可能已经写入。
      case StatusCodeType::Transaction:
        // 只对可能已提交的事务请求补偿清理。
        return code == TransactionCode::kMaybeCommitted;
      // 元数据域中特别处理打开后截断失败。
      case StatusCodeType::Meta:
        // 截断失败不能排除会话已经建立。
        return code == MetaCode::kOTruncFailed;
      // RPC 失败时排除以下不要求清理的阶段。
      case StatusCodeType::RPC:
        switch (code) {
          // 发送失败不单独触发会话清理。
          case RPCCode::kSendFailed:
          // 建连失败尚未得到服务端处理结果。
          case RPCCode::kConnectFailed:
          // 可重试的连接错误同样跳过清理。
          case RPCCode::kConnectRetryable:
          // 通信初始化失败不要求回收会话。
          case RPCCode::kIBInitFailed:
          // 对端没有对应方法时无需清理。
          case RPCCode::kInvalidMethodID:
            // 上述情况本身不新增清理需求。
            return false;
          default:
            // 其他 RPC 错误可能发生在执行后丢失应答，保守标记。
            return true;
        }
      default:
        // 未列出的错误不要求额外清理。
        return false;
    }
  }
};

// 客户端重试循环和服务端操作驱动各用守卫记录一次完整调用。
class OperationRecorder {
  // An op, or an op with an outcome: tags instance=op[, tag=outcome]. Series
  // are interned process-wide and never freed; their number is bounded by the
  // code (op names are RPC names, outcomes are literals).
  // 一个序列对应一种操作及可选的完成结果，不包含用户维度。
  struct Series {
    // 全局队列下标，供整数计数键在采集时还原标签。
    uint32_t id;
    // 持有操作名，便于结束时再查带结果的序列。
    std::string op;
    // 不含用户的公共标签可跨请求复用。
    monitor::TagSet tags;
  };
  // 注册表统一分配序列编号并提供采集解码回调。
  class Registry;
  // With perThread_, lock-free once this thread has seen the series.
  // 查询操作与结果组合，返回可跨线程保留的稳定引用。
  const Series &series(std::string_view op, std::string_view outcome) const;

  // Per-user counters are keyed by a series id or status code and the uid;
  // their tag sets are built only when collecting.
  // 将序列号或状态码放在高半部，低三十二位保留用户编号。
  static monitor::KeyedCountRecorder::Key key(uint32_t high, uint32_t uid) { return (uint64_t(high) << 32) | uid; }
  // Failures also carry the status code: the series id takes the upper 16 bits
  // of the high half (series are far fewer than 2^16) and the code the lower.
  // 失败样本需同时区分操作结果、状态码和用户。
  static monitor::KeyedCountRecorder::Key failedKey(uint32_t series, status_code_t code, uint32_t uid) {
    // 检查序列号能否装入高十六位，避免截断后与其他序列混合。
    assert(series <= 0xFFFF);
    // 先拼接两个十六位字段，再追加用户编号。
    return key((series << 16) | code, uid);
  }

 public:
  // perThread trades a little memory per active thread for uncontended
  // recording; without it nothing is kept per thread.
  // 前缀划分记录器命名空间，线程模式决定用户计数的汇总方式。
  OperationRecorder(std::string_view prefix, bool perThread);

  // 服务端请求共用记录器，按线程分散高频操作的计数。
  static OperationRecorder &server() {
    // 首次访问时创建并启用线程内序列缓存。
    static OperationRecorder recorder("meta_server.op", /*perThread=*/true);
    // 后续操作复用相同的计数器集合。
    return recorder;
  }

  // Clients do not need the throughput and may run many short-lived threads.
  // 客户端共用另一组记录器，避免为短命线程保留序列索引。
  static OperationRecorder &client() {
    // 关闭线程模式后按用户计数走共享表。
    static OperationRecorder recorder("meta_client.op", /*perThread=*/false);
    // 交给客户端请求守卫借用。
    return recorder;
  }

  // 守卫从构造到析构覆盖多轮尝试，提前退出也会抵消在途数。
  class Guard {
   public:
    // 绑定记录器、操作名与请求用户，开始计量一次调用。
    Guard(OperationRecorder &recorder, std::string_view op, flat::Uid user)
        : recorder_(recorder),
          // 先登记不带结果的序列，结束时仍用它扣减在途量。
          op_(&recorder.series(op, {})),
          // 保存用户的数值表示，避免跨等待借用请求字段。
          uid_(user.toUnderType()),
          // 用相对时钟记录起点，等待与退避会计入耗时。
          begin_(RelativeTime::now()) {
      // 每个守卫只加一次在途量，重试不另加。
      recorder_.running_.addSample(1, op_->tags);
    }

    // Outcome of the operation, known only after it ran (for example a cache
    // hit), reported as `tag` on the completion samples. The in-flight gauge
    // carries the instance only, so its increments and decrements match.
    // Empty means no outcome.
    // 复制运行后才知道的结果，例如条件 stat 复用客户端副本。
    void setOutcome(std::string_view outcome) { outcome_ = outcome; }

    // May run on another thread than the constructor.
    // 即使协程换线程恢复，也在析构时集中记录完成数据。
    ~Guard() {
      // 没有结果标签时复用原序列，否则按操作名补查完成序列。
      const auto &completed = outcome_.empty() ? *op_ : recorder_.series(op_->op, outcome_);
      // 客户端在路由等待前就调用 finish，等待耗时仍计入这里，超时也不会改写已记录的 RPC 状态。
      auto latency = RelativeTime::now() - begin_;
      // 按完成序列和用户生成总数键。
      auto userKey = key(completed.id, uid_);
      // 无论成功失败，每次结束都累加一次。
      recorder_.total_.addSample(userKey);
      // 例如客户端选服耗尽退避时间后直接返回，未调用 finish 的守卫仍按失败计数。
      if (!succ_) {
        // A guard that ends without finish() reports code 0.
        // 失败按序列、状态和用户细分，缺少状态时填零。
        recorder_.failed_.addSample(failedKey(completed.id, code_.value_or(0), uid_));
        // 同时进入跨操作汇总的状态码计数。
        recorder_.code_.addSample(key(code_.value_or(0), uid_));
      // 预期答复也保留其状态，包含已设置的零码。
      } else if (code_) {
        // 记录业务错误原码或正常完成的零码。
        recorder_.code_.addSample(key(*code_, uid_));
      }
      // 使用与开始时完全相同的标签抵消在途量。
      recorder_.running_.addSample(-1, op_->tags);
      // 耗时按最终结果区分，便于比较缓存命中与回源。
      recorder_.latency_.addSample(latency, completed.tags);
      // 轮次初值为一，选服失败后的等待不增加轮次，因此样本可能与实际发出的 RPC 数不同。
      recorder_.retry_.addSample(retry_, completed.tags);
      // 只有调用方确认重放才增加重复请求统计。
      if (duplicate_) {
        // 即使曾多次尝试，守卫结束也只记一次重复。
        recorder_.duplicate_.addSample(1, completed.tags);
      }
    }

    // 接收带值或错误的结果，暂存分类供析构结算。
    void finish(const auto &result, bool duplicate = false) {
      // 重复标记由幂等检查或批处理路径提供。
      duplicate_ = duplicate;
      // 预期业务错误仍算已正常得到答复。
      succ_ = ErrorHandling::success(result);
      // 有值记零，错误保留实际码值。
      code_ = result.hasError() ? result.error().code() : 0;
    }

    // 直接接收状态时另将请求取消视为预期结束。
    void finish(const Status &status, bool duplicate = false) {
      // 保存调用方传来的重放判定。
      duplicate_ = duplicate;
      // 取消在此重载中不计失败，仍会留下状态码。
      succ_ = ErrorHandling::success(status) || status.code() == MetaCode::kRequestCanceled;
      // 保留原始状态供结束时汇总。
      code_ = status.code();
    }

    // 返回可写计数，外层在进入下一轮前递增。
    int &retry() { return retry_; }

   private:
    // 借用客户端或服务端记录器，须覆盖守卫寿命。
    OperationRecorder &recorder_;
    // 保存全局序列地址，跨线程结束仍能匹配开始标签。
    const Series *op_;  // without outcome
    // 持有结果文本，空串表示不附加结果维度。
    std::string outcome_;
    // 组合键的低三十二位来自请求用户。
    uint32_t uid_;
    // 记录包含异步等待在内的计时起点。
    RelativeTime begin_;
    // 未设置与显式成功零码可区分。
    std::optional<status_code_t> code_;
    // 默认按失败收尾，防止遗漏完成调用时被算作成功。
    bool succ_ = false;
    // 服务端退避成功后先加一，下一轮仍可能在执行前因超过截止时间退出。
    int retry_ = 1;
    // 仅明确标记的请求计为重复。
    bool duplicate_ = false;
  };

  // 每轮进入幂等分支计一次，错误后重置事务再查历史结果时不重复计数。
  void addIdempotentCount() { idempotent_.addSample(1); }

 private:
  // 控制序列查找与按用户计数是否使用线程局部状态。
  bool perThread_;
  // 按完成序列及用户统计所有结束的调用。
  monitor::KeyedCountRecorder total_;
  // 额外带状态码的非预期失败计数。
  monitor::KeyedCountRecorder failed_;
  // 以操作名配对增减的在途请求量。
  monitor::CountRecorder running_;
  // 跨操作按状态码和用户汇总。
  monitor::KeyedCountRecorder code_;
  // 按完成标签记录守卫持续时间，LatencyRecorder 以纳秒写入分布。
  monitor::LatencyRecorder latency_;
  // 记录每次调用尝试次数的分布。
  monitor::DistributionRecorder retry_;
  // 统计进入幂等处理路径的次数。
  monitor::CountRecorder idempotent_;
  // 统计最终确认重复的操作。
  monitor::CountRecorder duplicate_;
};

// 客户端选服和服务端 Distributor 都按十六字节权重预测归属，结果取决于各自看到的候选集合。
struct Weight : std::array<uint8_t, 16> {
  // 计算指定节点对某一 inode 的候选权重。
  static Weight calculate(flat::NodeId node, InodeId inodeId) {
    // Note: don't change this
    // 固定先写扩宽后的节点编号再写 inode，改动顺序会改变归属。
    auto key = Serializer::serRawArgs((uint64_t)node.toUnderType(), inodeId.u64());
    // 对整个序列化结果散列，保留全部输出字节。
    return hash(key.data(), key.size());
  }

  // 从给定节点集合选择该 inode 的最高权重节点。
  static flat::NodeId select(const std::vector<flat::NodeId> &nodes, InodeId inodeId) {
    // 与客户端标识的选择共用相同比较和空集规则。
    return selectImpl(nodes, inodeId);
  }

  // RandomFollow 排序传入策略实例创建时生成的随机 UUID，刷新路由时仍用同一个令牌。
  static Weight calculate(flat::NodeId node, Uuid clientId) {
    // todo: maybe should change to client host name?
    // 在节点编号之后拼接 UUID 原始数据，避免引入文本表示差异。
    auto key = Serializer::serRawArgs((uint64_t)node.toUnderType(), clientId.data);
    // 同一节点和标识组合可重复得到相同权重。
    return hash(key.data(), key.size());
  }

  // 此重载只返回 UUID 对应的首选节点，RandomFollow 则逐个调用 calculate 排出完整顺序。
  static flat::NodeId select(const std::vector<flat::NodeId> &nodes, Uuid clientId) {
    // 用 UUID 重载计算各节点的得分。
    return selectImpl(nodes, clientId);
  }

 private:
  // 将指定长度的键字节映射为可直接比较的权重。
  static Weight hash(void *key, size_t len) {
    // NOTE: don't change this
    // 输出缓冲区与散列结果同宽。
    Weight w;
    // 固定使用零种子和 128 位输出，保证两端比较依据一致。
    MurmurHash3_x64_128(key, len, 0, &w);
    // 返回字节数组，后续按字典序比较。
    return w;
  }

  // 对每个候选独立打分，保留权重最大的节点。
  static flat::NodeId selectImpl(const std::vector<flat::NodeId> &nodes, auto &key) {
    // 空集合不能访问首项。
    if (nodes.empty()) {
      // 返回无效节点零号，交给上层判断可用性。
      return flat::NodeId(0);  // flat::NodeId(0) is invalid
    }

    // 以首项作初始候选，不假定权重存在特殊最小值。
    auto node = nodes.at(0);
    // 先计算一次当前最高分。
    auto weight = calculate(node, key);
    // 从第二个节点起逐一挑战当前候选。
    for (size_t i = 1; i < nodes.size(); i++) {
      auto n = nodes.at(i);
      auto w = calculate(n, key);
      // 只有严格更大才替换，同分保留先出现者。
      if (w > weight) {
        // 同时保存节点和得分，供下一轮比较。
        node = n;
        weight = w;
      }
    }
    // 返回遍历后的最高权重候选，健康状态由选择策略另查。
    return node;
  }
};
// 保证散列输出正好覆盖权重对象。
static_assert(sizeof(Weight) == 16);

// waitRoutingInfo 缺表时每隔一秒取路由快照复查同一响应，等待超过配置总重试时长的一半仍缺表就返回 kRoutingInfoNotReady。
struct RoutingInfoChecker {
  // 对没有专门遍历规则的类型提供编译期终点。
  template <typename T>
  static constexpr bool hasInode() {
    // 默认不深入未知类型的内部表示。
    return false;
  }

  // 可反射的协议结构按字段类型递归判断是否包含 inode。
  template <typename T>
    requires serde::SerdeType<T>
  static constexpr bool hasInode() {
    // 遇到 inode 本身就已找到待检查对象。
    if constexpr (std::is_same_v<Inode, T>) {
      // 无需再拆解 inode 内部的布局字段。
      return true;
    }
    // 初始假设没有字段携带 inode。
    bool inode = false;
    // 逐个访问注册的字段描述，无需创建响应实例。
    refl::Helper::iterate<T>([&](auto info) {
      // 从成员指针推导字段原类型并去掉引用。
      using Item = std::remove_reference_t<decltype(std::declval<T>().*info.getter)>;
      // 任一字段包含 inode 就保留命中结果。
      inode |= hasInode<Item>();
    });
    // 返回整个协议结构的类型判定。
    return inode;
  }

  // 是否访问变体的当前值取决于下面的编译期判定。
  template <typename T>
    requires is_variant_v<T>
  static constexpr bool hasInode() {
    // 从第零个候选开始递归。
    return variantHasInode<T>();
  }

  // 用编译期下标逐个检查变体候选。
  template <typename T, size_t I = 0>
  static constexpr bool variantHasInode() {
    // 仅在下标有效时实例化对应候选查询。
    if constexpr (I < std::variant_size_v<T>) {
      // 传入的是 variant_alternative 包装类型，默认重载会返回假，即便实际候选是 Inode。
      if constexpr (hasInode<std::variant_alternative<I, T>>()) {
        // 若该类型被识别为携带 inode，则提前结束。
        return true;
      }
      // 当前项未命中就递增下标继续展开。
      return variantHasInode<T, I + 1>();
    }
    // 耗尽候选仍未识别时返回否，运行时会跳过该变体。
    return false;
  }

  // 向量和集合只需从元素类型判断是否值得遍历。
  template <typename T>
    requires is_vector_v<T> || is_set_v<T>
  static constexpr bool hasInode() {
    // 空容器与非空容器具有相同的编译期判定。
    return hasInode<typename T::value_type>();
  }

  // 映射的键和值两侧都可能出现 inode。
  template <typename T>
    requires is_map_v<T>
  static constexpr bool hasInode() {
    // 任一侧携带 inode 即需检查实际映射。
    return hasInode<typename T::key_type>() || hasInode<typename T::mapped_type>();
  }

  // 可选字段即使本次没有值，其类型仍可能携带 inode。
  template <typename T>
    requires is_optional_v<T>
  static constexpr bool hasInode() {
    // 去掉可选外层后继续检查载荷类型。
    return hasInode<typename T::value_type>();
  }

  // 核对单个文件布局引用的链表及版本是否已经进入路由快照。
  static bool checkRoutingInfo(const Inode &inode, const flat::RoutingInfo &routing) {
    // 目录、链接及特殊文件不走文件布局检查。
    if (inode.isFile()) {
      // 取出文件布局指定的链表编号。
      auto table = inode.asFile().layout.tableId;
      // 同时读取版本，不能仅凭同号链表判定可用。
      auto tableVer = inode.asFile().layout.tableVersion;
      // 根据布局对链表的依赖决定是否查询。
      switch (inode.asFile().layout.type()) {
        // 范围布局需要通过链表解释索引范围。
        case Layout::Type::ChainRange:
          // 编号或版本为零时先报告布局异常。
          XLOGF_IF(DFATAL, (!table || !tableVer), "File {}, invalid layout", inode);
          // 查询指定表和版本，底层将零版本解释为最新版本。
          if (!routing.getChainTable(table, tableVer)) {
            XLOGF(WARN, "File {}, chain table {} version {}, not found in RoutingInfo", inode.id, table, tableVer);
            // 缺表时通知客户端等待路由更新后重查。
            return false;
          }
          break;
        // 列表布局允许不携带完整的表引用。
        case Layout::Type::ChainList:
          // 仅在编号和版本都非零时要求该版本存在。
          if (table && tableVer && !routing.getChainTable(table, tableVer)) {
            XLOGF(WARN, "File {}, chain table {} version {}, not found in RoutingInfo", inode.id, table, tableVer);
            // 引用完整却找不到对应表时暂缓交付。
            return false;
          }
          break;
        // 空布局没有需要等待的链表。
        case Layout::Type::Empty:
          break;
      }
    }
    // 未发现缺表即可通过，此处不检查每个存储目标的健康状态。
    return true;
  }

  // 对无专门规则的字段直接放行。
  template <typename T>
  static bool checkRoutingInfo(const T &, const flat::RoutingInfo &) {
    // 普通叶子字段没有需要验证的布局。
    return true;
  }

  // 对协议响应实例递归核对所有可反射字段。
  template <typename T>
    requires serde::SerdeType<T>
  static bool checkRoutingInfo(const T &t, const flat::RoutingInfo &routing) {
    // 编译期未发现 inode 时跳过运行时遍历。
    if constexpr (!hasInode<T>()) {
      // 无布局依赖的响应无需等待。
      return true;
    }

    // 以全部通过作为累积初值。
    bool succ = true;
    // 按成员指针读取实际值并合并结果，某项失败仍继续检查其他字段。
    refl::Helper::iterate<T>([&](auto info) { succ &= checkRoutingInfo(t.*info.getter, routing); });
    // 任一受检字段缺表都会让本轮检查失败，是否继续等待由客户端判断。
    return succ;
  }

  // 检查变体当前持有的值，受前面的类型判定约束。
  template <typename T>
    requires is_variant_v<T>
  static bool checkRoutingInfo(const T &t, const flat::RoutingInfo &routing) {
    // 编译期判定不含 inode 时不访问活动分支。
    if constexpr (!hasInode<T>()) {
      // 此路径直接视为路由就绪。
      return true;
    }
    // 只对当前活动的候选值递归验证。
    return std::visit([&](const auto &v) { return checkRoutingInfo(v, routing); }, t);
  }

  // 批量响应中的向量或集合逐元素核对。
  template <typename T>
    requires is_vector_v<T> || is_set_v<T>
  static bool checkRoutingInfo(const T &t, const flat::RoutingInfo &routing) {
    // 元素类型无布局依赖时避免遍历整批数据。
    if constexpr (!hasInode<T>()) {
      // 直接放行与 inode 无关的容器。
      return true;
    }
    // 使用同一份路由快照检查每个元素。
    for (auto &i : t) {
      // 发现首个无法解析的布局即可判定整批未就绪。
      if (!checkRoutingInfo(i, routing)) {
        // 交给外层等待后重新检查响应。
        return false;
      }
    }
    // 空容器或全部元素通过时返回就绪。
    return true;
  }

  // 映射中的键和值都纳入运行时检查。
  template <typename T>
    requires is_map_v<T>
  static bool checkRoutingInfo(const T &t, const flat::RoutingInfo &routing) {
    // 两侧均无依赖时略过映射。
    if constexpr (!hasInode<T>()) {
      // 无需为普通键值对等待路由。
      return true;
    }
    // 逐对检查实际键和值。
    for (auto &[k, v] : t) {
      // 键检查失败时短路，否则继续检查对应值。
      if (!checkRoutingInfo(k, routing) || !checkRoutingInfo(v, routing)) {
        // 任一侧缺表即结束本轮检查。
        return false;
      }
    }
    // 遍历完成未发现缺失引用。
    return true;
  }

  // 可选载荷只在实际存在时才有布局可查。
  template <typename T>
    requires is_optional_v<T>
  static bool checkRoutingInfo(const T &t, const flat::RoutingInfo &routing) {
    // 载荷类型无 inode 时跳过解引用。
    if constexpr (!hasInode<T>()) {
      // 无论是否有值都无需等待。
      return true;
    }
    // 空值直接通过，有值则递归核对实际内容。
    return t ? checkRoutingInfo(*t, routing) : true;
  }
};

// 编译期固定直接类型和常用容器的识别结果。
static_assert(RoutingInfoChecker::hasInode<Inode>());
static_assert(RoutingInfoChecker::hasInode<std::vector<Inode>>());
static_assert(RoutingInfoChecker::hasInode<std::set<Inode>>());
static_assert(RoutingInfoChecker::hasInode<std::optional<Inode>>());
// 覆盖映射中 inode 分别位于键和值的情况。
static_assert(RoutingInfoChecker::hasInode<std::map<Inode, int>>());
static_assert(RoutingInfoChecker::hasInode<std::map<int, Inode>>());
// 约束主要 RPC 响应的字段结构，避免类型变化导致整类响应跳过检查。
static_assert(RoutingInfoChecker::hasInode<OpenRsp>());
static_assert(RoutingInfoChecker::hasInode<StatRsp>());
static_assert(RoutingInfoChecker::hasInode<SyncRsp>());
static_assert(RoutingInfoChecker::hasInode<CloseRsp>());
static_assert(RoutingInfoChecker::hasInode<BatchStatRsp>());
}  // namespace hf3fs::meta
