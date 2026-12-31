#pragma once

#include <cassert>
#include <folly/ScopeGuard.h>
#include <folly/logging/xlog.h>
#include <functional>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

#include "common/kv/ITransaction.h"
#include "common/monitor/Recorder.h"
#include "common/monitor/Sample.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Service.h"
#include "fbs/meta/Utils.h"
#include "fdb/FDBRetryStrategy.h"
#include "fdb/FDBTransaction.h"
#include "meta/components/AclCache.h"
#include "meta/components/ChainAllocator.h"
#include "meta/components/GcManager.h"
#include "meta/components/SessionManager.h"
#include "meta/event/Event.h"
#include "meta/store/Idempotent.h"
#include "meta/store/MetaStore.h"

// 在途量按操作名统计，用户编号留给完成时的请求数和失败数统计。
#define OPERATION_TAGS(reqName)                                                       \
  std::string_view name() const override { return MetaSerde<>::getRpcName(reqName); } \
  flat::Uid user() const override { return reqName.user.uid; }

// 调用请求自身的校验方法，失败时带上操作名记录原因并从当前协程返回原错误。
#define CHECK_REQUEST(reqName)                                              \
  do {                                                                      \
    if (auto result = reqName.valid(); UNLIKELY(result.hasError())) {       \
      auto rpcName = MetaSerde<>::getRpcName(reqName);                      \
      XLOGF(WARN, "{} get invalid req, error {}", rpcName, result.error()); \
      CO_RETURN_ERROR(result);                                              \
    }                                                                       \
  } while (0)

namespace hf3fs::meta::server {

// A writable open or create without a write session; see Config::allow_sessionless_write_open.
// 普通打开和批量创建共用这一开关，调用方已判定请求可写且没有写会话。
inline Result<Void> checkSessionlessWrite(const Config &config) {
  // 禁止无会话写入时，旧客户端也不能绕过会话要求。
  if (!config.allow_sessionless_write_open()) {
    // 返回不支持该模式的错误，调用方停止本次打开或记录该批次成员失败。
    return makeError(StatusCode::kNotSupported, "writable open without a session is disabled");
  }
  // 这里只放行无会话模式，不创建会话也不代替文件权限检查。
  return Void{};
}

// 为具体元数据操作提供共享组件访问、路径解析和延后发布事件的能力。
template <typename Rsp>
class Operation : public IOperation<Rsp> {
 public:
  // 借用服务持有的存储实例，各次事务尝试共用这份依赖。
  Operation(MetaStore &meta)
      : meta_(meta) {}

  // 默认按写操作处理，纯查询和能识别只读请求的实现可覆盖此判断。
  bool isReadOnly() override { return false; }
  // 派生类在当前事务中执行一次业务尝试，提交由驱动统一安排。
  CoTryTask<Rsp> run(IReadWriteTransaction &) override = 0;

  // 驱动即使最终放弃重试也会先调用此钩子，默认只丢弃普通事件。
  void retry(const Status &) override { clearEvents(); }

  // 驱动结束重试后调用，批量实现还会在调用基类前分别完成等待者。
  void finish(const Result<Rsp> &result) override {
    // 只有拿到响应值才发布暂存内容，预期内的业务错误也会跳过。
    if (!result.hasError()) {
      // success
      // 按加入顺序遍历尚未输出的普通事件。
      for (const auto &event : events_) {
        // 这里才调用事件日志接口，失败尝试中已清掉的事件不会输出。
        event.log();
      }

      // 若此前提交失败后重试成功，这里也会追加先前尝试留在 traces_ 中的记录。
      for (const auto &trace : traces_) {
        // 日志对象属于服务，操作只在追加时借用它。
        auto &traceLog = meta_.getEventTraceLog();
        // 交给结构化日志组件接收，追加调用本身不表示日志已持久化。
        traceLog.append(trace);
      }
    }
  }

 protected:
  // 属性修改辅助逻辑需要复用操作的受保护接口来构造事件。
  friend class SetAttr;
  // 从所属存储实例获取当前配置，避免为每个操作复制配置对象。
  const Config &config() const { return meta_.config_; }

  // 创建节点时从共享分配器获取候选编号。
  InodeIdAllocator &inodeIdAlloc() { return *meta_.inodeAlloc_; }
  // 供布局写入前核验链引用或为新布局分配链。
  IChainAllocator &chainAlloc() { return *meta_.chainAlloc_; }
  // 文件长度探测和对象目录判空等跨存储查询经此组件发起。
  FileHelper &fileHelper() { return *meta_.fileHelper_; }
  // 借出服务持有的会话管理器，操作本身不负责启停它。
  SessionManager &sessionManager() { return *meta_.sessionManager_; }
  // 删除或覆盖目录项时通过回收管理器登记后续清理工作。
  GcManager &gcManager() { return *meta_.gcManager_; }
  // 解析路径和权限变更后的失效操作共用同一份分片缓存。
  AclCache &aclCache() { return meta_.aclCache_; }
  // 批处理借此核实目标节点编号当前归属的元数据服务。
  Distributor &distributor() { return *meta_.distributor_; }

  // 按配置的文件时间粒度对齐服务端当前时间，供一次修改中的多个字段复用。
  UtcTime now() const { return UtcClock::now().castGranularity(config().time_granularity()); }

  // 构造绑定当前事务和用户的解析器，可选路径指针用于回填解析轨迹。
  PathResolveOp resolve(IReadOnlyTransaction &txn, const UserInfo &user, Path *path = nullptr) {
    // 解析器借用事务、权限缓存、用户信息和可选的轨迹缓冲区，挂起期间这些对象仍须有效。
    return PathResolveOp(txn,
                         // 权限缓存按目录编号分片，取值时仅在分片锁内复制条目，不跨事务等待持锁。
                         aclCache(),
                         user,
                         path,
                         // 限制整个解析过程中累计跟随符号链接的次数。
                         config().max_symlink_count(),
                         // 单独限制嵌套解析深度，避免链式展开耗尽调用栈。
                         config().max_symlink_depth(),
                         // 权限缓存有效期为零时解析器不能从缓存获得目录权限。
                         config().acl_cache_time());
  }

  // 先从共享分配器取号，再按配置在调用者的事务里检查是否已被占用。
  CoTryTask<InodeId> allocateInodeId(IReadWriteTransaction &txn) {
    // 分配器优先从预分配队列取号，队列空时可挂起等待补充。
    auto newId = co_await inodeIdAlloc().allocate();
    // 取号失败直接返回，不能用未分配的编号继续构造节点。
    CO_RETURN_ON_ERROR(newId);

    // 开启唯一性检查时才为本次创建额外读取候选节点键。
    if (config().inodeId_check_unique()) {
      // 使用普通读将该键纳入冲突检测，避免并发写入在提交时被忽略。
      auto loadResult = co_await Inode::load(txn, *newId);
      // 读取出错不能当作编号空闲。
      CO_RETURN_ON_ERROR(loadResult);
      // 读到已有节点说明候选号重复，不能覆盖原有数据。
      if (loadResult->has_value()) {
        // 配置要求遇重复即终止时在此触发致命日志。
        XLOGF_IF(FATAL,
                 config().inodeId_abort_on_duplicate(),
                 "InodeIdAllocator get duplicated InodeId {}",
                 newId.value());
        XLOGF(DFATAL, "InodeIdAllocator get duplicated InodeId {}", newId.value());
        // 若诊断后仍继续执行，则向上报告编号分配失败。
        co_return makeError(MetaCode::kInodeIdAllocFailed);
      }
    // 关闭检查后直接信任分配器，只周期性提示缺少查重。
    } else {
      XLOGF_EVERY_MS(WARN, (300 * 1000), "inodeId_check_unique is disabled");
    }

    // 返回候选编号，此时尚未把新节点写入事务。
    co_return newId;
  }

  // 仅清空普通事件队列，已借出的队内引用随之失效。
  void clearEvents() { events_.clear(); }
  // 先按事件类型占位，调用方可就地补齐节点和请求字段。
  Event &addEvent(Event::Type type) {
    // 新事件追加到当前操作的队尾，等待完成回调处理。
    events_.emplace_back(type);
    // 返回尾元素引用，后续追加引起扩容时该引用可能失效。
    return *events_.rbegin();
  }
  // 接收已构造的完整事件，将内容移入待发布队列。
  void addEvent(Event event) { events_.emplace_back(std::move(event)); }

  // 转移结构化记录的所有权，调用方无需保留原对象。
  void addTrace(MetaEventTrace &&trace) { traces_.emplace_back(std::move(trace)); }
  // 对尚未填写网络来源的记录，先用请求头补齐再入队。
  void addTrace(MetaEventTrace trace, const ReqBase &req) {
    // 记录直接对端地址，只有经过转发才另存原始客户端地址。
    trace.setRequestIps(req);
    // 将补全后的副本移交给单参数重载保存。
    addTrace(std::move(trace));
  }

  // 存储实例由调用链外部持有，须覆盖操作执行和最终回调。
  MetaStore &meta_;
  // 普通事件属于本次操作，默认重试回调会丢弃失败尝试的积累。
  std::vector<Event> events_;
  // 结构化记录单独保存，默认重试回调不复位此容器。
  std::vector<MetaEventTrace> traces_;
};

// 为纯查询操作收窄事务接口，驱动可跳过写入和提交阶段。
template <typename Rsp>
class ReadOnlyOperation : public Operation<Rsp> {
 public:
  // 沿用操作基类持有的元数据组件引用。
  ReadOnlyOperation(MetaStore &meta)
      : Operation<Rsp>(meta) {}

  // 固定报告只读，使查询可在文件系统或令牌只读时执行。
  bool isReadOnly() final { return true; }

  // 子类只接收读取接口，不能通过该参数直接登记写入。
  virtual CoTryTask<Rsp> run(IReadOnlyTransaction &) = 0;
  // 驱动传入读写事务时只转换引用，仍在同一事务视图上分派查询。
  CoTryTask<Rsp> run(IReadWriteTransaction &txn) final { return run(static_cast<IReadOnlyTransaction &>(txn)); }
};

// 串联一次请求的准入、事务尝试、幂等重放和最终通知。
template <typename Rsp, typename ReqInfo>
class OperationDriver {
 public:
  // 操作与请求信息按引用保存，可选截止时刻由服务层按单调时钟计算。
  OperationDriver(MetaStore::Op<Rsp> &operation, const ReqInfo &req, std::optional<SteadyTime> deadline = std::nullopt)
      : operation_(operation),
        req_(req),
        deadline_(deadline) {}

  // 接管事务所有权并按值接收重试配置，只读限制由调用方汇总传入。
  CoTryTask<Rsp> run(std::unique_ptr<kv::IReadWriteTransaction> txn,
                     kv::FDBRetryStrategy::Config config,
                     bool readonly) {
    // 整个重试周期共用一个在途计数，守卫析构时结算延迟并扣回计数。
    OperationRecorder::Guard recorder(OperationRecorder::server(), operation_.name(), operation_.user());
    // 正常返回与准入失败共用收尾入口，只有查到历史结果才标记为重复。
    auto finish = [&](Result<Rsp> result, bool duplicate = false) {
      // 完成时再读取命中状态等运行结果，以免改变在途计数使用的标签。
      recorder.setOutcome(operation_.outcome());
      // 先保存结果分类和重复标记，实际指标由守卫析构时上报。
      recorder.finish(result, duplicate);
      // 批处理逐项填写应答并用各自的 baton 通知等待者，整批成功时才由基类输出暂存事件。
      operation_.finish(result);
      // 普通请求回到 MetaOperator::runOp 后还要适配成功应答，适配失败不会回滚已提交的写入。
      return result;
    };
    // 此开关决定策略如何筛选提交状态未知的错误，不以本轮是否查重为条件。
    config.retryMaybeCommitted = operation_.retryMaybeCommitted();
    // 每次驱动执行独立维护重试次数和退避时长。
    kv::FDBRetryStrategy strategy(config);
    // 初始化计数和退避参数，识别出 FDBTransaction 时还会设置最大重试延迟。
    if (auto initialized = strategy.init(txn.get()); initialized.hasError()) {
      // 初始化失败也要执行完成回调，不能让批量请求一直等待。
      co_return finish(makeError(initialized.error()));
    }

    // 只读限制来自服务配置或只读令牌，只有可能修改数据的操作会被拒绝。
    if (readonly && !operation_.isReadOnly()) {
      // 在执行业务和查询幂等记录前返回只读错误。
      co_return finish(makeError(StatusCode::kReadOnlyMode, "FileSystem is in readonly mode."));
    }

    // 预置首次尝试前就超时的错误，后续迭代保留最近一次尝试的结果。
    Result<Rsp> result = makeError(MetaCode::kOperationTimeout);
    // 默认按新请求统计，成功查询幂等记录后再根据命中情况更新。
    auto duplicate = false;
    // 复用操作和事务对象，直到得到终态、重试被拒绝或到达截止时间。
    while (true) {
      // check timeout
      // 每轮开始前检查绝对截止时间，不主动打断已挂起的读写或退避。
      if (deadline_ && deadline_.value() <= SteadyClock::now()) {
        XLOGF(ERR, "Request {} timeout, return error {}", describe(), result);
        // 退出时不改写结果，因此退避后超时可能返回上一轮错误。
        break;
      }
      // run opration
      // 每次尝试都根据操作的只读判定选择执行路径。
      if (operation_.isReadOnly()) {
        // 只读查询直接取响应，不写去重记录也不提交事务。
        result = co_await operation_.run(*txn);
      } else {
        // 写路径负责查重和提交，提交错误会替代本轮业务返回值。
        result = co_await runAndCommit(*txn, operation_, duplicate);
      }
      // 正常响应和预期业务错误都结束循环，例如找不到目标时仍向客户端返回错误。
      if (ErrorHandling::success(result)) {
        // 已得到可直接答复的结果，无需让事务策略退避。
        break;
      }
      // retry
      XLOGF(WARN, "Request {} failed, error {}", describe(), result.error());
      // 先通知操作清理本轮状态，即使随后的策略判定不再重试也会调用。
      operation_.retry(result.error());
      // 等待策略检查错误类型和次数，可重试时由底层错误处理或显式重置准备下一轮。
      auto retry = co_await strategy.onError(txn.get(), result.error());
      // 非事务错误、次数耗尽或退避失败都会在这里结束重试。
      if (retry.hasError()) {
        // 采用策略返回的错误作为最终状态。
        result = makeError(retry.error());
        break;
      }
      // 守卫的尝试次数初值为一，每获准重试便递增，下一轮仍要检查期限。
      recorder.retry()++;
    }

    // 错误分支若携带成功状态码，调用方将无法按状态码正确解释失败。
    if (result.hasError() && result.error().code() == StatusCode::kOK) {
      XLOGF(DFATAL, "Has error but error code is kOK, {}, {}", describe(), result);
      // 将矛盾状态改为内部逻辑错误，避免向客户端报告成功。
      result = makeError(MetaCode::kFoundBug);
    }

    // 循环退出后只结算一次请求，将最后的重放标记交给监控守卫。
    co_return finish(std::move(result), duplicate);
  }

 private:
// 查询失败或命中都提前结束 runAndCommit，外层循环仍按返回的状态码决定是否重试。
#define IDEMPOTENT_CHECK()                                                           \
  do {                                                                               \
    auto idemCheck = co_await Idempotent::load<Rsp>(txn, clientId, requestId, req_); \
    CO_RETURN_ON_ERROR(idemCheck);                                                   \
    duplicate = idemCheck->has_value();                                              \
    if (duplicate) {                                                                 \
      co_return idemCheck->value();                                                  \
    }                                                                                \
  } while (0)

  // 包装一次业务执行，区分正常提交、仅保存失败结果和不提交三种路径。
  template <typename Handler>
  std::invoke_result_t<Handler, IReadWriteTransaction &> runAndCommit(IReadWriteTransaction &txn,
                                                                      Handler &&handler,
                                                                      bool &duplicate) {
    // 仅启用幂等记录的操作需要填充这两个组键标识。
    Uuid clientId, requestId;
    // 保存本次调用的只读属性，后续据此限制查重和提交。
    auto readonly = handler.isReadOnly();
    // 只对写操作询问去重策略，由具体请求决定是否提供一对有效标识。
    auto idem = !readonly && operation_.needIdempotent(clientId, requestId);
    // 启用去重后，读取旧记录必须先于任何业务修改。
    if (idem) {
      // 统计进入幂等路径的尝试次数，实际命中另由完成守卫统计。
      OperationRecorder::server().addIdempotentCount();
      // 查到已提交结果就直接重放，避免重复删除或再次交换两个名字。
      IDEMPOTENT_CHECK();
      // 未命中才调用操作对象，业务修改暂存在查重所用的同一事务。
      auto result = co_await handler(txn);
      // 拿到正常响应时，业务写入和可重放的结果需要一起生效。
      if (result) {
        // 把响应登记在同一事务，登记失败就跳过提交并返回错误。
        CO_RETURN_ON_ERROR(co_await Idempotent::store(txn, clientId, requestId, result));
        // 一并提交元数据和结果，提交状态不明时下一轮可先按原键查证。
        CO_RETURN_ON_ERROR(co_await txn.commit());
      // 预期错误或按业务分类不可重试的错误也可重放，但不能带上失败前的部分修改。
      } else if (ErrorHandling::success(result) || !ErrorHandling::retryable(result.error())) {
        // this is final result, discard other modifications and save result
        // 重置事务丢弃本轮暂存的写入，同时也失去第一次查重的读冲突范围。
        txn.reset();
        // 复查命中时用并发请求的结果替代本轮错误，未命中也会重新登记该键的读冲突。
        IDEMPOTENT_CHECK();
        // 新视图仍未命中时只写入失败结果，避免重做已确定的失败操作。
        CO_RETURN_ON_ERROR(co_await Idempotent::store(txn, clientId, requestId, result));
        // 等待仅含结果记录的事务提交，提交失败优先交给外层策略处理。
        CO_RETURN_ON_ERROR(co_await txn.commit());
      }
      // 其余错误不写记录，例如 kBusy 允许客户端重发，但服务端事务策略会拒绝非事务错误。
      co_return result;
    } else {
      // 未启用持久化去重时直接执行，不额外读取请求键。
      auto result = co_await handler(txn);
      // 仅成功的写操作需要提交，失败尝试的暂存修改不能生效。
      if (!result.hasError() && !readonly) {
        // 提交失败直接传播，不能把尚未确认的业务响应当成成功。
        CO_RETURN_ON_ERROR(co_await txn.commit());
      }
      // 返回业务值或原始执行错误，由外层统一判定是否结束。
      co_return result;
    }
  }

  // 为超时和失败日志构造请求描述，兼容没有具体请求头的批处理。
  std::string describe() const {
    // 编译期判断请求类型是否带有通用元数据请求头。
    if constexpr (std::is_base_of_v<ReqBase, ReqInfo>) {
      // 普通请求同时打印操作名和请求信息，便于定位失败对象。
      return fmt::format("{}{}", operation_.name(), req_);
    } else {
      // 批处理等无请求头的调用只使用操作名，不读取请求内容。
      return std::string(operation_.name());
    }
  }

  // 借用同一操作对象直到收尾完成，重试不会重新调用工厂。
  MetaStore::Op<Rsp> &operation_;
  // 普通请求的诊断和查重日志借用此引用，批处理用空类型占位。
  const ReqInfo &req_;
  // 未设置时跳过轮次间的期限判断，事务自身仍受重试策略约束。
  std::optional<SteadyTime> deadline_;
};

}  // namespace hf3fs::meta::server
