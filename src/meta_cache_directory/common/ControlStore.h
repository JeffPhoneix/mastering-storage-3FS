#pragma once

#include <cstddef>
#include <folly/lang/Bits.h>
#include <folly/logging/xlog.h>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/kv/IKVEngine.h"
#include "common/kv/ITransaction.h"
#include "common/serde/Serde.h"
#include "common/utils/Duration.h"
#include "fdb/FDB.h"
#include "meta_cache_directory/common/Protocol.h"

namespace hf3fs::meta_cache_directory {

// The per-shard control record.
//
// Stored value layout (the key is ControlKeys::control(shard)):
//   [0, n)           serde binary encoding of mode and descriptor
//   [n, n + 8)       floorVersion, big-endian
//   [n + 8, n + 10)  zero; SET_VERSIONSTAMPED_VALUE replaces the trailing ten
//                    bytes with the versionstamp (8-byte commit version
//                    followed by the 2-byte transaction order)
// where n == value.size() - kVersionstampSize. Activation writes the record
// with SET_VERSIONSTAMPED_VALUE at offset n, so the new cache floor is the
// commit version of the write that fences the shard (FDB or MemKV). Every other transition
// writes with SET and preserves the floorVersion it observed.
//
// The descriptor's instance id identifies the serving instance; there is no
// separate generation counter because a retired instance id never serves again.
// 每片一条持久控制记录，客户端从同一条记录取得许可模式、服务目标与缓存版本下限。
struct Control : serde::SerdeHelper<Control> {
  // 仅 Active 允许缓存读，除 Bypass 外的三种模式都要求业务写登记。
  enum class Mode : uint8_t { Active = 0, Drain = 1, Bypass = 2, WriteOnly = 3 };
  // 默认旁路与记录缺失时的许可语义一致，不能据此授权缓存读取。
  SERDE_STRUCT_FIELD(mode, Mode::Bypass);
  // 退出后仍可保留旧实例描述符，以便识别迟到的安装或退役请求。
  SERDE_STRUCT_FIELD(descriptor, ShardDescriptor{});

 public:
  // 尾部十字节中只有前八字节参与下限比较，普通写会把末两字节清零。
  static constexpr size_t kVersionstampSize = 10;

  // The cache floor is a commit version, so it lives in the versionstamp
  // rather than in a serde field.
  // Validator 校验已有读版本时可据此提前判旧，单独观察未锁桶时则取下限与公开字的较大值。
  uint64_t floorVersion = 0;

  // Value for SET; the trailing ten bytes are the versionstamp placeholder.
  // 编码供普通写和激活写共用，是否替换尾部由写事务决定。
  String encode() const {
    // 先序列化模式和描述符，使变长地址列表不影响从末尾定位版本。
    String value = serde::serialize(*this);
    // 按版本戳使用的大端次序保存现有下限。
    const auto floor = folly::Endian::big(floorVersion);
    // 按二进制长度追加八字节，零字节同样属于版本内容。
    value.append(reinterpret_cast<const char *>(&floor), sizeof(floor));
    // 普通写不需要事务次序，补零后激活写也能原位替换完整版本戳。
    value.append(kVersionstampSize - sizeof(floor), '\0');
    // 返回包含占位区的值，版本戳起点由写入方按总长度计算。
    return value;
  }

  // The record stored under ControlKeys::control(shard). A record that cannot
  // be decoded or that contradicts its key is corruption of the shard's
  // lifecycle state; nothing can be served or retired safely from it.
  // 用控制键中的分片号校验记录，损坏不能降级为缺失记录。
  static Control decode(uint32_t shard, std::string_view value) {
    // 先取得可携带具体损坏原因的解析结果。
    auto control = tryDecode(shard, value);
    // 解析失败触发 DFATAL 诊断，此接口没有返回空记录的错误分支。
    XLOGF_IF(DFATAL, !control, "Corrupted cache control record for shard {}: {}", shard, control.error());
    // 将校验后的记录移给点读或全量扫描的调用者。
    return std::move(*control);
  }

 private:
  // 分开解析可变长字段和固定尾部，再检查实例、模式与键的一致性。
  static Result<Control> tryDecode(uint32_t shard, std::string_view value) {
    // 先确认能容纳完整尾部，避免无符号长度相减下溢。
    if (value.size() < kVersionstampSize) {
      // 版本戳截断时不能用默认下限替代丢失的字节。
      return makeError(StatusCode::kDataCorruption, "Truncated cache control versionstamp");
    }
    // 剥离十字节版本戳，只将前部交给字段解码器。
    const auto fields = value.substr(0, value.size() - kVersionstampSize);
    // 以协议默认值初始化，供反序列化补入实际存在的字段。
    Control control;
    // 字段无法还原时原样传出解析错误，不再使用部分描述符。
    RETURN_ON_ERROR(serde::deserialize(control, fields));
    // The versionstamp's first eight bytes are the commit version.
    // 前部长度未必对齐，从尾部非对齐读取大端版本，忽略最后两字节次序。
    control.floorVersion = folly::Endian::big(folly::loadUnaligned<uint64_t>(value.data() + fields.size()));
    // 键后缀决定快照槽位，值内分片必须与它一致。
    if (control.descriptor.shard != shard) {
      // 拒绝让一个分片的许可指向另一个分片的内存。
      return makeError(StatusCode::kDataCorruption, "Cache control shard does not match its key");
    }
    // 只要记录携带实例，即使已旁路也要校验完整描述符。
    if (control.descriptor.instanceId != Uuid::zero()) {
      // 地址、格式或远端区域无效都表明持久记录不可信。
      if (!control.descriptor.valid()) return makeError(StatusCode::kDataCorruption, "Invalid cache shard descriptor");
    // 只有旁路允许完全没有实例，其余模式需要写登记目标。
    } else if (control.mode != Mode::Bypass) {
      // 缺少目标会使业务写无法通知目录，因此按损坏处理。
      return makeError(StatusCode::kDataCorruption, "Non-BYPASS control has no serving instance");
    }
    // Activation writes the floor from the versionstamp, so it is always a
    // nonnegative int64.
    // 可读记录的下限必须能与合法快照版本比较。
    if (control.mode == Mode::Active && !isCacheVersion(control.floorVersion)) {
      // 拒绝将锁定标记等保留值当成激活的提交版本。
      return makeError(StatusCode::kDataCorruption, "ACTIVE control has an invalid floor version");
    }
    // 校验通过后才允许上层根据记录决定是否服务或退出。
    return control;
  }
};

// The control record store. Callers fall into three roles:
//   - client ControlView: permit snapshots (business read conflicts use ControlKeys);
//   - client controller (DirectoryController, on the Meta Server side): retires
//     the shard it owns after probe failures;
//   - directory server: shard lifecycle transitions and Token recovery barriers.
// Owns no RDMA resources. Failed/unknown transitions never authorize releasing
// them. All mutations are single attempts; callers decide when to retry.
// 以控制库事务协调跨进程状态，调用者持有跨轮进度和实际的目录资源。
class ControlStore final {
 public:
  // One creation boundary; every control transaction requires a fresh version. A kv
  // engine never fails to create a transaction: a creation problem surfaces as
  // the error of the first operation on it.
  // 工厂为每次尝试独立创建事务，返回的所有权覆盖协程挂起期间。
  using TransactionFactory = std::function<std::unique_ptr<kv::IReadWriteTransaction>()>;

  // Requires a control engine with safe, uncached read versions. Production
  // callers use HybridKvEngine::controlEngine(), whose FDB handle never enables
  // risky reads; MemKV shares the business store. The engine must support write
  // conflict ranges/versionstamps and must outlive this object.
  // 生产入口借用控制引擎，以固定许可时长与过渡等待期构造存储对象。
  explicit ControlStore(kv::IKVEngine &controlEngine)
      // 工厂只捕获引擎引用，调用者须保证引擎比存储对象活得更久。
      : ControlStore(fromEngine(controlEngine), kPermitTTL, kTransitionWait) {}
  // Shorter timeouts and transaction faults only; no production overrides.
  static ControlStore forTesting(kv::IKVEngine &engine, Duration ttl = 0_ns, Duration wait = 0_ns) {
    return ControlStore(fromEngine(engine), ttl, wait);
  }
  static ControlStore forTesting(kv::fdb::DB &db,
                                 Duration ttl = 0_ns,
                                 Duration wait = 0_ns,
                                 TransactionFactory factory = {}) {
    return ControlStore(factory ? std::move(factory) : fromDatabase(db), ttl, wait);
  }
  // [write path] Permit lifetime used by ControlView.
  // ControlView 按刷新起点加此时长计算许可截止时刻。
  Duration permitTTL() const { return permitTTL_; }

  // Creates the transaction used for a control operation. Versions read from it
  // are native and unchecked: publishers must apply requireCacheVersion() before
  // encoding one into a bucket word.
  // Production control reads must not set an explicit read version or enable
  // risky reads/GRV caching on these transactions.
  // [write path] ControlView::refresh() takes its one-snapshot transaction here.
  // 刷新方用同一新事务取得读版本和全量记录，避免混用不同快照。
  std::unique_ptr<kv::IReadWriteTransaction> newTransaction() const { return factory_(); }

  // [write path] Read every shard's control record in one range scan. The result
  // is indexed by shard: an empty slot is an absent record (implicit BYPASS).
  // ControlView uses this to build one permit snapshot for all shards, and the
  // observed modes are reported as this node's view of the cache shards.
  // Production callers must pass a fresh newTransaction(), never a business
  // transaction. External transactions are accepted for test injection only.
  // 返回按分片号索引的完整快照，扫描失败时不能发布部分许可。
  CoTryTask<std::vector<std::optional<Control>>> readAll(kv::IReadOnlyTransaction &txn);

  // [server] Read one shard's control record for idempotent transition
  // confirmation and for the transitions that need a fresh baseline.
  // The explicit-transaction overload has the same contract as readAll().
  // 在调用方事务内点读，使状态检查与随后写入共享冲突检测。
  CoTryTask<std::optional<Control>> read(kv::IReadWriteTransaction &txn, uint32_t shard);
  // 独立点读使用新事务，供生命周期轮询和提交后确认使用。
  CoTryTask<std::optional<Control>> read(uint32_t shard);

  // One context per incarnation/shard. Retries never acquire a fresh baseline.
  // 每次候选实例保留独立的首次观察结果，跨重试不能追随新占有者更换基线。
  struct Startup {
    // 接管开始即固定候选描述符，后续安装与激活都使用这一身份。
    explicit Startup(ShardDescriptor descriptor)
        : descriptor(std::move(descriptor)) {}
    // 保存本次准备发布的服务地址与远端内存，区别于旧记录中的实例。
    ShardDescriptor descriptor;
    // The instance the record named when this candidate first read it (zero
    // for an absent record). Retired instances never serve again, so any other
    // instance in the record means another candidate installed since.
    // 未赋值表示尚未确定基线，已赋零标识则表示基线没有实例。
    std::optional<Uuid> baseInstance;
    // 一旦被接替或已退役，本候选不能再次安装，重新竞选须换身份。
    bool retired = false;  // terminal: superseded, never re-arms with a new baseline
  };
  // [server] Installs WRITE_ONLY when the shard is BYPASS and still names the
  // baseline instance, and returns nullopt once this instance is installed (a
  // record that already names it is confirmed the same way while it serves).
  // Another instance's ACTIVE/WRITE_ONLY/DRAIN record is returned instead and
  // is preempted, not waited for: the caller drains and retires that instance
  // itself, then retries. The only wait is the transition wait that lets the
  // old instance's ACTIVE read permits expire; cache-read permits issued before
  // this install cannot be invalidated any other way. A record naming a third
  // instance retires this candidate, and so does a BYPASS record that names
  // this instance: a retired instance can never install again.
  // 返回记录表示基线实例仍占用分片，空值表示已安装或已认出本候选，不能据此判定已激活。
  CoTryTask<std::optional<Control>> tryInstall(Startup &startup);
  // Waiting convenience wrapper for tests/setup; lifecycle polling uses
  // tryActivate(). WRITE_ONLY -> ACTIVE after the full transition wait. The
  // control write is the shard's fence and floorVersion is its commit version.
  CoTryTask<Control> activate(ShardDescriptor descriptor);

  // A successful fresh WRITE_ONLY read starts the safety wait. Keep the same
  // continuation across retries and unknown outcomes; the instance never changes.
  // 将首次确认只写状态后的截止时刻保存在调用者持有的激活进度中。
  class Activation {
   public:
    // 绑定本次激活目标，重试不能拿旧实例的等待时间激活新实例。
    explicit Activation(ShardDescriptor descriptor)
        : descriptor_(std::move(descriptor)) {}
    // 未计时可立即尝试首次确认，计时后只有到期才允许进入最终事务。
    bool ready() const { return !readyAt_ || BootClock::now() >= *readyAt_; }

   private:
    // 仅控制存储能根据真实读取结果设置等待期限。
    friend class ControlStore;
    // 复查时必须仍是这份完整描述符，不能只核对分片编号。
    ShardDescriptor descriptor_;
    // 空值表示尚未确认只写，赋值后即使后续提交失败也沿用绝对时刻。
    std::optional<BootTime> readyAt_;
  };
  // Returns nullopt during the confirmed WRITE_ONLY safety wait; never sleeps.
  // The final transaction checks this instance again before writing ACTIVE.
  // 空结果要求稍后再轮询，有记录才可将本地阶段推进到可读。
  CoTryTask<std::optional<Control>> tryActivate(Activation &activation);

  // [server] Stop serving another instance before installing: ACTIVE becomes
  // DRAIN; WRITE_ONLY never issued cache-read permits and retires to BYPASS
  // in one step.
  // [client controller] DirectoryController calls this to stop its own instance
  // after repeated probe failures.
  // 控制器或接管方请求停止新缓存读，返回模式决定是否还须等待旧许可过期。
  CoTryTask<Control> drain(const ShardDescriptor &descriptor);
  // Waiting convenience wrapper for tests; controller/lifecycle polling uses
  // tryDeactivate()/tryRetire(). Completes retirement of `descriptor`: confirms its
  // DRAIN from a fresh read, waits the full transition wait (timed from that
  // confirmation), then writes BYPASS, which fences the shard.
  // Idempotent on BYPASS.
  CoTryTask<Control> deactivate(const ShardDescriptor &descriptor);

  // A retirement continuation bound to one descriptor. Only a successful fresh
  // DRAIN read can arm its deadline; callers cannot manufacture a confirmation.
  // Keep it across retries so the safety wait does not block polling or restart
  // when a later FDB operation fails.
  // 退出进度按实例独立保存，允许控制器在等待期间继续探测其他分片。
  class Deactivation {
   public:
    // 复制待退出目标，避免下一轮观察到接替者后误用相同进度。
    explicit Deactivation(ShardDescriptor descriptor)
        : descriptor_(std::move(descriptor)) {}
    // 首次需要读库确认，已有期限时只在安全等待结束后继续。
    bool ready() const { return !readyAt_ || BootClock::now() >= *readyAt_; }

   private:
    // 限制截止时刻的写入方，避免调用者跳过对排空状态的确认。
    friend class ControlStore;
    // 最终旁路事务必须复核该目标，不能退出后来安装的实例。
    ShardDescriptor descriptor_;
    // 从首次确认排空起计时，后续事务冲突不重置这段等待。
    std::optional<BootTime> readyAt_;
  };
  // Returns nullopt while the confirmed DRAIN is still waiting; never sleeps.
  // An already-BYPASS record completes immediately. The final transaction
  // checks the descriptor and state again before publishing BYPASS.
  // 仅在确认同一实例已旁路后返回记录，等待中返回空值而不阻塞整轮。
  CoTryTask<std::optional<Control>> tryDeactivate(Deactivation &deactivation);
  // Waiting convenience wrapper for tests; lifecycle polling uses tryRetire().
  // Caller must stop issuing installs/activations for descriptor before
  // calling. Fences every earlier control attempt, including ones with unknown
  // results, then completes this instance's own retirement if it is still
  // serving.
  CoTryTask<void> retireUnconfirmed(const ShardDescriptor &descriptor);

  // Includes the barrier for unconfirmed control writes and the subsequent
  // retirement wait. The caller must stop issuing installs/activations for this
  // instance before the first call and retain the continuation across failures.
  // 停止发起安装和激活后，用同一份进度跨轮处理结果未知的控制写。
  class Retirement {
   public:
    // 退役绑定曾尝试发布的候选，即使没有收到安装回执也要处理。
    explicit Retirement(ShardDescriptor descriptor)
        : descriptor_(std::move(descriptor)) {}

   private:
    // 仅控制存储能根据事务结果推进屏障和完成标志。
    friend class ControlStore;
    // 记录需要排除迟到写入的实例，而非下一次点读看到的任意实例。
    ShardDescriptor descriptor_;
    // 提交屏障得到确认后才置位，重试可直接重新观察当前记录。
    bool fenced_ = false;
    // 成功确认本实例不再服务后置位，重复调用直接报告完成。
    bool complete_ = false;
    // 只有需要等待旧读许可时才创建排空进度，跨轮保留截止时刻。
    std::optional<Deactivation> deactivation_;
  };
  // Returns false during the confirmed DRAIN safety wait; never sleeps. Success
  // also covers a missing/replaced record, after the barrier has been confirmed.
  // 返回真表示已排除早期尝试且目标不再服务，错误或等待都不能据此释放资源。
  CoTryTask<bool> tryRetire(Retirement &retirement);
  // Obtains one safe upper bound for all listed recovery tokens by committing
  // a shared write-conflict barrier. Tokens are deduplicated and must be nonempty.
  // The barrier is independent of shard lifecycle state. Errors leave the
  // affected registrations locked so callers can retry later.
  // 返回令牌屏障的提交版本作为整批上界，不要求分片进入排空，也不直接释放桶上的写者。
  CoTryTask<uint64_t> fenceTokens(std::span<const uint32_t> tokens);

 private:
  // 从已有数据库句柄创建原生事务包装，句柄所有权留在调用者。
  static TransactionFactory fromDatabase(kv::fdb::DB &db);
  // 通过控制引擎创建独立读写事务，屏障操作即使不改值也需要写能力。
  static TransactionFactory fromEngine(kv::IKVEngine &engine);
  // 统一检查许可和安全等待期之间的约束，防止旧许可尚有效时完成切换。
  ControlStore(TransactionFactory factory, Duration ttl, Duration wait)
      // 保存客户端许可的最长寿命，刷新重试不会重设起点。
      : permitTTL_(ttl),
        // 激活和排空共用这段安全等待时间。
        transitionWait_(wait),
        // 保存可重复调用的工厂，每个事务尝试单独取得所有权。
        factory_(std::move(factory)) {
    // 以整数纳秒计算许可时长，保留奇数纳秒的舍入信息。
    const auto ttlNs = permitTTL_.count();
    // 将等待时间换成相同单位以便比较差值。
    const auto waitNs = transitionWait_.count();
    // wait >= ceil(3 * ttl / 2), without floating-point rounding or multiplication overflow.
    // 拒绝负许可期，并用差值与向上取整的半个许可期比较，避免直接乘法溢出。
    XLOGF_IF(FATAL,
             ttlNs < 0 || waitNs < ttlNs || waitNs - ttlNs < ttlNs / 2 + ttlNs % 2,
             "cache transition wait {} must cover 1.5 times the permit TTL {}",
             transitionWait_,
             permitTTL_);
  }

  // The transaction of one control attempt. Reads use `native` directly; the
  // writes go through write() and fenceKey() so that withTransaction() knows
  // whether there is anything to commit.
  // 一次尝试只借用外层协程持有的事务，并记录是否需要提交。
  struct Txn {
    // 读操作直接访问原生事务，使读取产生的冲突范围与写入一起提交。
    kv::IReadWriteTransaction &native;
    // 普通写、版本戳写和只声明写冲突都会置位，纯读保持为假。
    bool dirty = false;
  };
  // The value type T of a body returning CoTryTask<T>.
  // 从事务体的协程结果提取成功值类型，供外层与提交版本一并返回。
  template <typename Body>
  using BodyValue = typename std::invoke_result_t<Body &, Txn &>::StorageType::value_type;

  // Runs one control operation inside one fresh transaction. The lambda is the
  // transaction boundary: everything it reads, writes and declares is one
  // attempt, and nothing retries implicitly. The attempt is committed only if
  // the body staged a write; the native committed version is then returned with
  // the body's value and is nullopt for a read-only attempt.
  // 每次调用只执行一次事务体，失败由持有生命周期进度的上层决定是否再试。
  template <typename Body>
  CoTryTask<std::pair<BodyValue<Body>, std::optional<int64_t>>> withTransaction(Body body) const {
    // 新事务不继承业务快照，局部所有权保持到此次协程退出。
    auto native = newTransaction();
    // 初始化为只读尝试，事务体通过写辅助函数标记需要提交。
    Txn txn{*native};
    // 等待所有读取、状态检查与写入准备完成，此时尚未得到提交确认。
    auto value = co_await body(txn);
    // 事务体失败直接结束，先前暂存的写入不会在这里提交。
    CO_RETURN_ON_ERROR(value);
    // 空版本区分只读确认与实际产生了新版本的变更。
    std::optional<int64_t> version;
    // 即使仅添加写冲突范围，也必须提交才能形成屏障。
    if (txn.dirty) {
      // 提交错误包括结果未知，不能把事务体计算的目标状态当成已生效。
      CO_RETURN_ON_ERROR(co_await native->commit());
      // 只有提交成功后才向引擎索取本次实际提交版本。
      auto committed = native->getCommittedVersionResult();
      // 取版本失败仍向上报错，此时写入可能已经生效。
      CO_RETURN_ON_ERROR(committed);
      // 保存原生版本，发布到缓存协议前还需检查取值范围。
      version = *committed;
    }
    // 同时交还业务结果与可选提交版本，激活据此区分重读确认和本次写入。
    co_return std::pair{std::move(*value), version};
  }
  // Stages the control record of `shard`. Writing the control key is the
  // shard's lifecycle fence: it conflicts with every business write that
  // declared its read conflict at an older version. The versionstamped form
  // lets the engine replace the floor with this attempt's commit version.
  // 普通写照存传入的下限，安装时为零，排空和旁路时沿用旧值，只有激活才由引擎填入提交版本。
  static CoTryTask<void> write(Txn &txn, uint32_t shard, const Control &control, bool versionstamped = false);
  // Declares the exact-key write conflict that turns the commit of the attempt
  // into a barrier for `key`: every transaction that read it (or declared a
  // read conflict on it) at an older version is rejected after the barrier.
  // 在事务中登记单键写冲突而不修改键值，须等外层提交成功才生效。
  static CoTryTask<void> fenceKey(Txn &txn, const String &key);
  // 将已核实可退役的记录副本改为旁路，保留身份供迟到请求辨认。
  static CoTryTask<Control> retireToBypass(Txn &txn, Control next, uint32_t shard);

  // 刷新许可使用的时长，与事务自身的超时无关。
  Duration permitTTL_;
  // 两种模式切换从成功确认中间状态开始等待的时长。
  Duration transitionWait_;
  // 存储事务创建方式，不跨请求持有已选定读版本的事务。
  TransactionFactory factory_;
};

}  // namespace hf3fs::meta_cache_directory
