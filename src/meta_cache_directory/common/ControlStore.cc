#include "ControlStore.h"

#include <memory>
#include <set>

#include "common/monitor/Recorder.h"
#include "common/utils/MagicEnum.hpp"
#include "fdb/FDBTransaction.h"

namespace hf3fs::meta_cache_directory {
namespace {

// This node's latest view of the whole shard set, refreshed by every readAll():
// the mode of each shard as instance = shard, tag = Control::Mode name, value 1.
// The gauge resets on collection, so a mode that is no longer observed simply
// stops being reported; per-mode totals are a sum over the tag.
monitor::ValueRecorder observedShardMode("meta_cache_directory.control.shard_mode");

void reportObserved(const std::vector<std::optional<Control>> &controls) {
  for (uint32_t shard = 0; shard < controls.size(); ++shard) {
    // An absent record is implicit BYPASS.
    const auto mode = controls[shard] ? controls[shard]->mode : Control::Mode::Bypass;
    observedShardMode.set(1,
                          monitor::TagSet{{monitor::TagKey::kInstance, std::to_string(shard)},
                                          {monitor::TagKey::kTag, String(magic_enum::enum_name(mode))}});
  }
}

// 只核对本次读到的完整描述符，后续写回还要靠同一事务的读冲突防止覆盖接替者。
Result<Void> sameInstance(const std::optional<Control> &control, const ShardDescriptor &descriptor) {
  // 缺记录或任一描述符字段变化都意味着原请求的前提不再成立。
  if (!control || control->descriptor != descriptor) {
    // 即使分片号相同，也不能沿用原实例的等待期限。
    return makeError(StatusCode::kInvalidArg, "Cache control instance or descriptor changed");
  }
  // 通过检查后调用者可以安全解引用本次读取的记录。
  return Void{};
}

// 这里只判断是否还需发起排空，已在排空的实例仍可接收业务写登记。
bool serving(Control::Mode mode) { return mode == Control::Mode::Active || mode == Control::Mode::WriteOnly; }

}  // namespace

// ControlView 在取得读版本的同一事务中加载全部分片，构建一代许可。
CoTryTask<std::vector<std::optional<Control>>> ControlStore::readAll(kv::IReadOnlyTransaction &txn) {
  // 由前缀扫描助手在同一快照内取完各页，避免分片间读版本不同。
  auto listed = co_await kv::TransactionHelper::listByPrefix(txn, kControlPrefix, {});
  // 任一页失败都放弃整次扫描，刷新方可重试而不会发布残缺结果。
  CO_RETURN_ON_ERROR(listed);
  // 按布局预留所有槽位，未出现的键保持为空并按旁路解释。
  std::vector<std::optional<Control>> controls(Layout::shardCount());
  // 逐个检查前缀下的键，只有合法分片才进入快照。
  for (auto &kv : *listed) {
    // Only exact control keys carry records; foreign keys under the prefix are
    // ignored, exactly as per-shard point reads would.
    // 排除前缀本身和带额外后缀的键，使扫描结果与精确点读一致。
    if (kv.key.size() != kControlPrefix.size() + 1) continue;
    // 末字节按无符号编号解释，避免受平台字符符号位影响。
    const auto shard = static_cast<uint8_t>(kv.key.back());
    // 布局外的编号没有许可槽位，跳过以免越界。
    if (shard >= Layout::shardCount()) continue;
    // 将键中分片号交给解码器核对，防止错误描述符被放入有效槽位。
    controls[shard] = Control::decode(shard, kv.value);
  }
  // 这里统计扫描所见的模式，即使稍后因快照较旧而未发布也会计入。
  reportObserved(controls);
  // 刷新方在发布锁内比较读版本和刷新起点，避免迟到的旧快照覆盖新许可。
  co_return controls;
}

// 在传入的控制事务内读取目标分片，供同一事务后续有条件地写回。
CoTryTask<std::optional<Control>> ControlStore::read(kv::IReadWriteTransaction &txn, uint32_t shard) {
  // ControlKeys::control rejects a shard outside the layout.
  // 使用普通点读，使并发控制写能与基于旧记录的提交发生冲突。
  auto value = co_await txn.get(ControlKeys::control(shard));
  // 读取错误必须上报，不能误判为空闲分片。
  CO_RETURN_ON_ERROR(value);
  // 只有成功读到键不存在时，安装方才可按隐式旁路处理。
  if (!value->has_value()) co_return std::nullopt;
  // 对存在的值校验分片身份并还原尾部的版本下限。
  co_return Control::decode(shard, value->value());
}

// 生命周期轮询借独立事务确认最新状态，不沿用先前提交的快照。
CoTryTask<std::optional<Control>> ControlStore::read(uint32_t shard) {
  // 将点读绑定到本轮新事务，未标脏时外层不会发起提交。
  auto result = co_await withTransaction([&](Txn &txn) { return read(txn.native, shard); });
  // 读失败不产生可用观察结果，由上层决定下一轮时机。
  CO_RETURN_ON_ERROR(result);
  // 调用者只需区分有无记录，纯读没有可返回的提交版本。
  co_return std::move(result->first);
}

// 把已打开的 FDB 句柄适配成按次创建控制事务的工厂。
ControlStore::TransactionFactory ControlStore::fromDatabase(kv::fdb::DB &db) {
  // 无效数据库句柄不能作为后续事务的创建来源。
  XLOGF_IF(FATAL, !db, "Cache control database is unavailable: {}", kv::fdb::DB::errorMsg(db.error()));
  // A native creation error is reported by the first operation on the wrapper.
  // 闭包借用数据库，每次调用都重新创建并包装原生事务。
  return [&db] { return std::make_unique<kv::FDBTransaction>(kv::fdb::Transaction(db)); };
}

// 生产路径通过控制引擎取得事务，使用引擎自身的读版本策略。
ControlStore::TransactionFactory ControlStore::fromEngine(kv::IKVEngine &engine) {
  // 按引用捕获以复用同一引擎，每次操作仍独占新事务。
  return [&engine] { return engine.createReadWriteTransaction(); };
}

// 在当前事务暂存分片状态，只有外层提交成功才对其他事务生效。
CoTryTask<void> ControlStore::write(Txn &txn, uint32_t shard, const Control &control, bool versionstamped) {
  // 写入业务事务声明读冲突的同一控制键，使状态切换隔离旧写入。
  const auto key = ControlKeys::control(shard);
  // 先编码模式、描述符和固定尾部，两种写法共享相同记录布局。
  const auto encoded = control.encode();
  // 通知外层成功返回时必须提交，若暂存失败则事务体直接报错。
  txn.dirty = true;
  // 普通写沿用传入记录的版本下限，不让每次切换都产生新下限。
  if (!versionstamped) co_return co_await txn.native.set(key, encoded);
  // The versionstamp occupies the last ten bytes of the encoded value.
  // 激活写让引擎在提交时把版本戳填入值内，避免另开事务补写。
  co_return co_await txn.native.setVersionstampedValue(
      key,
      encoded,
      // 从总字节数扣除固定尾部，得到变长描述符之后的替换起点。
      static_cast<uint32_t>(encoded.size() - Control::kVersionstampSize));
}

// 屏障提交后，读版本早于屏障且在此键上有读冲突的写事务不能再提交。
CoTryTask<void> ControlStore::fenceKey(Txn &txn, const String &key) {
  // 不能按纯读跳过提交，否则声明的冲突范围不会生效。
  txn.dirty = true;
  // 以原键追加零字节为排他上界，半开区间只覆盖该键本身。
  co_return co_await txn.native.addWriteConflictRange(key, kv::TransactionHelper::keyAfter(key));
}

// 若返回仍占用分片的旧记录，ShardLifecycle::install 仅在初次接管时排空旧实例，否则退役本候选。
CoTryTask<std::optional<Control>> ControlStore::tryInstall(Startup &startup) {
  // 整次尝试都引用启动上下文中的候选，不能随当前控制记录改变身份。
  const auto &descriptor = startup.descriptor;
  // 在访问控制键前确认候选具备可发布的布局、地址和内存。
  descriptor.check();
  // 退役是本候选的终态，即使分片后来空闲也不能复用该身份。
  if (startup.retired) co_return makeError(StatusCode::kInvalidArg, "candidate is retired");

  // 把判断旧记录与安装只写状态放入同一事务，竞争写入由引擎检测。
  auto installed = co_await withTransaction([&](Txn &txn) -> CoTryTask<std::optional<Control>> {
    // 读取候选要占用的分片，已存在的记录也可能是上次提交丢失的回执。
    auto old = co_await read(txn.native, descriptor.shard);
    // 读失败时不能建立基线或推断上次安装是否成功。
    CO_RETURN_ON_ERROR(old);
    // 先构造键缺失时的等价记录，实例标识保持为零。
    Control current;
    // 缺失记录按旁路处理，此时没有可供排空的服务实例。
    current.mode = Control::Mode::Bypass;
    // 补入请求的分片号，避免非零分片沿用描述符的默认编号。
    current.descriptor.shard = descriptor.shard;
    // 有持久记录时以实际模式、身份和下限覆盖缺省值。
    if (*old) current = **old;

    // The record already names this instance. Whatever context asks, it is a
    // confirmation after a lost response, never a reinitialization: a serving
    // record is simply confirmed, and a BYPASS record means the instance was
    // retired, which burns its identity for good (its earlier read permits may
    // still be in flight, so a fresh generation under the same id is unsafe).
    // 优先识别已经写成本候选的记录，避免将自己的成功提交误判为竞争者。
    if (*old && current.descriptor.instanceId == descriptor.instanceId) {
      // 同一标识必须对应同一完整描述符，不能借重试更换内存区域。
      if (current.descriptor != descriptor)
        // 报告身份复用错误，保留控制库中的原记录。
        co_return makeError(StatusCode::kInvalidArg, "Cache instance identity was reused with another descriptor");
      // 已经旁路且仍指向本候选，说明该身份此前已经退役。
      if (current.mode == Control::Mode::Bypass) {
        // 在跨轮上下文中记住退役，即使当前事务报错也不会撤销此标记。
        startup.retired = true;
        // 通知生命周期进入退役收尾，不能再次安装这个候选。
        co_return makeError(StatusCode::kInvalidArg, "candidate was retired");
      }
      // 同一描述符只要尚未旁路就返回空值，不重写模式，后续轮询仍要核实实际状态。
      co_return std::nullopt;
    }

    // The baseline is the instance observed first. Any other instance means a
    // competing candidate installed since: it owns the shard now, or it was
    // retired after serving, and either way this candidate stands down.
    // reconcileOnce 通常已在进入 Installing 前记下基线，缺省时才用本次观察补齐。
    if (!startup.baseInstance) startup.baseInstance = current.descriptor.instanceId;
    // 与基线不同且又非本候选，说明竞争者已安装过，即便现在旁路也不能抢回。
    if (current.descriptor.instanceId != *startup.baseInstance) {
      // 固定失败结论，下一轮必须先处理本候选可能仍在途的尝试。
      startup.retired = true;
      // 返回被接替错误，让调用方根据退役标志切换流程。
      co_return makeError(StatusCode::kInvalidArg, "candidate was superseded");
    }

    // Another instance serves or drains: the caller retires it first.
    // 原实例仍占用分片时返回其记录，不在安装事务中等待排空。
    if (current.mode != Control::Mode::Bypass) co_return current;

    // 刷新到只写模式的客户端开始登记，仍持旁路许可的写者可以暂时跳过登记。
    current.mode = Control::Mode::WriteOnly;
    // 一并发布候选的身份和可访问区域，供下一次许可刷新使用。
    current.descriptor = descriptor;
    // 新实例尚未激活，不能继承前一实例的缓存下限。
    current.floorVersion = 0;
    // 暂存只写记录，普通写使旧版本业务事务在控制键上产生冲突。
    CO_RETURN_ON_ERROR(co_await write(txn, descriptor.shard, current));
    // 事务体无旧实例要交回，实际安装仍须外层提交成功。
    co_return std::nullopt;
  });
  // 提交冲突或回执未知时保留原基线，让下一轮重新读取确认。
  CO_RETURN_ON_ERROR(installed);
  // 返回空值或待处理的旧记录，安装阶段不用提交版本作为缓存下限。
  co_return std::move(installed->first);
}

CoTryTask<Control> ControlStore::activate(ShardDescriptor descriptor) {
  Activation activation(std::move(descriptor));
  while (true) {
    auto result = co_await tryActivate(activation);
    CO_RETURN_ON_ERROR(result);
    if (*result) co_return std::move(**result);
    co_await waitTransition(*activation.readyAt_, 0_ns);
  }
}

// 生命周期轮询只推进一步，安全期内直接返回空值，不跨轮保留事务。
CoTryTask<std::optional<Control>> ControlStore::tryActivate(Activation &activation) {
  // 跨等待复用同一份候选描述符，防止用旧期限激活另一个实例。
  const auto &descriptor = activation.descriptor_;
  // 在进入确认流程前检查本地目标是否满足协议。
  descriptor.check();
  // 尚未开始计时才需要首次确认，失败重试不会重复延长已确定的期限。
  if (!activation.readyAt_) {
    // 用新事务观察只写状态，不能从安装请求发出时开始计时。
    auto initial = co_await read(descriptor.shard);
    // 读取失败不设置期限，下轮必须重新确认。
    CO_RETURN_ON_ERROR(initial);
    // 防止目标在安装后已被替换，别的实例的只写状态不能开始本次等待。
    CO_RETURN_ON_ERROR(sameInstance(*initial, descriptor));
    // 若上次激活实际已成功，直接返回持久化下限，无需再发起写入。
    if ((*initial)->mode == Control::Mode::Active) co_return **initial;
    // 只有只写状态能进入激活等待，排空和旁路都不允许逆转。
    if ((*initial)->mode != Control::Mode::WriteOnly)
      // 状态不满足时返回参数错误，交由生命周期重新协调。
      co_return makeError(StatusCode::kInvalidArg, "activation requires WRITE_ONLY");
    // Drain every BYPASS permit issued before this WRITE_ONLY was observed.
    // 从确认时刻起等待完整安全期，让此前发出的旁路许可自然到期。
    activation.readyAt_ = BootClock::now() + std::chrono::nanoseconds(transitionWait_);
  }
  // 截止前返回空值，调用方保持只写阶段并在后续轮询重入。
  if (!activation.ready()) co_return std::nullopt;

  // 等待结束后另开事务复查，避免跨整个安全期持有陈旧快照。
  auto activated = co_await withTransaction([&](Txn &txn) -> CoTryTask<Control> {
    // 重读同一控制键，把此次检查纳入激活写的冲突检测。
    auto current = co_await read(txn.native, descriptor.shard);
    // 复查失败保留原截止时刻，但不能据首次观察发布可读状态。
    CO_RETURN_ON_ERROR(current);
    // 等待期间可能已有接替者，必须再次匹配完整目标。
    CO_RETURN_ON_ERROR(sameInstance(*current, descriptor));
    // 前次结果未知但已生效时只读返回，避免再次推进版本下限。
    if ((*current)->mode == Control::Mode::Active) co_return **current;
    // 若等待期间已开始排空或退役，拒绝把该实例重新改为可读。
    if ((*current)->mode != Control::Mode::WriteOnly)
      // 返回状态已变，当前事务不产生写入。
      co_return makeError(StatusCode::kInvalidArg, "WRITE_ONLY changed while waiting");
    // 复制刚核实的记录，保留同一轮服务使用的地址和内存。
    Control next = **current;
    // 新许可观察到该模式后才可以验证缓存读。
    next.mode = Control::Mode::Active;
    // 暂填零值，真正下限由同一激活写的提交版本决定。
    next.floorVersion = 0;
    // The engine fills the floor with the commit version of this same attempt.
    // 使用版本戳写，使隔离旧业务写和确定新缓存下限在一次提交中完成。
    CO_RETURN_ON_ERROR(co_await write(txn, descriptor.shard, next, /*versionstamped=*/true));
    // 返回待确认的记录副本，其中的占位值尚不能对外使用。
    co_return next;
  });
  // 提交或取版本失败都不能报告激活完成，后续可通过新读确认。
  CO_RETURN_ON_ERROR(activated);
  // 分离预期记录与可选的提交版本，以区分本次写入和幂等确认。
  auto &[next, version] = *activated;
  // No version: the record was already ACTIVE and nothing was written.
  // 纯读路径已取得真实下限，直接使用读取的可读记录。
  if (!version) co_return next;
  // 将本次提交版本转换为协议值，作为回读所期望的下限。
  next.floorVersion = requireCacheVersion(*version);

  // 再开新事务确认写入后的实际记录，提交后仍可能发生排空。
  auto confirmed = co_await read(descriptor.shard);
  // 确认失败不能断言写入已回滚，保留进度供轮询再查。
  CO_RETURN_ON_ERROR(confirmed);
  // 排除已接替本实例的描述符，即便接替者也已可读。
  CO_RETURN_ON_ERROR(sameInstance(*confirmed, descriptor));
  // 同时核对可读模式和本次提交形成的下限，防止返回过时的激活结果。
  if ((*confirmed)->mode != Control::Mode::Active || (*confirmed)->floorVersion != next.floorVersion)
    // 模式或下限已变化时不向调用者确认本轮激活。
    co_return makeError(StatusCode::kInvalidArg, "activation changed before confirmation");
  // 交还从控制库重新读取的记录，生命周期据此推进到可读阶段。
  co_return **confirmed;
}

// 将允许退役的记录转为旁路，保留旧身份以拒绝同一实例再次安装。
CoTryTask<Control> ControlStore::retireToBypass(Txn &txn, Control next, uint32_t shard) {
  // 读到旁路记录的新许可不再要求登记，已发出的许可仍按原截止时刻失效。
  next.mode = Control::Mode::Bypass;
  // 用普通写保留版本下限，同时以控制键隔离旧许可下的业务写。
  CO_RETURN_ON_ERROR(co_await write(txn, shard, next));
  // 返回拟写入的状态，提交结果由外层事务统一检查。
  co_return next;
}

// 接管方和故障控制器共用此入口，先阻止新许可读取旧实例的缓存。
CoTryTask<Control> ControlStore::drain(const ShardDescriptor &descriptor) {
  // 先校验要停止的目标，避免使用缺失实例的旁路描述符发起排空。
  descriptor.check();
  // 将目标核验与模式写回放在一个事务内，防止覆盖并发安装。
  auto drained = co_await withTransaction([&](Txn &txn) -> CoTryTask<Control> {
    // 以新读取得当前模式，不能直接依据探测失败时保存的快照写回。
    auto current = co_await read(txn.native, descriptor.shard);
    // 读库失败不能推断目标已经退出。
    CO_RETURN_ON_ERROR(current);
    // 要求仍是被探测或待接管的实例，避免误停新服务。
    CO_RETURN_ON_ERROR(sameInstance(*current, descriptor));
    // 以当前记录为基础保留原地址、身份和版本下限。
    auto next = current->value();
    // 已在排空或旁路时直接返回，让调用方按现状继续而不重复提交。
    if (!serving(next.mode)) co_return next;
    // WRITE_ONLY never issued cache-read permits: nothing to drain.
    // 只写实例从未发出可读许可，可直接旁路，无需等待读许可过期。
    if (next.mode == Control::Mode::WriteOnly) co_return co_await retireToBypass(txn, next, descriptor.shard);
    // 可读实例先进入排空，新许可停止缓存读但业务写仍需登记。
    next.mode = Control::Mode::Drain;
    // 提交该模式变更后，新刷新才能观察到排空状态。
    CO_RETURN_ON_ERROR(co_await write(txn, descriptor.shard, next));
    // 事务体返回排空记录，尚不表示旧读许可已全部失效。
    co_return next;
  });
  // 提交失败交由控制器或生命周期下轮重新确认。
  CO_RETURN_ON_ERROR(drained);
  // 调用者依返回模式决定是否还需推进排空等待。
  co_return std::move(drained->first);
}

CoTryTask<Control> ControlStore::deactivate(const ShardDescriptor &descriptor) {
  Deactivation deactivation(descriptor);
  while (true) {
    auto result = co_await tryDeactivate(deactivation);
    CO_RETURN_ON_ERROR(result);
    if (*result) co_return std::move(**result);
    // The nonblocking step arms this deadline only after confirming DRAIN.
    co_await waitTransition(*deactivation.readyAt_, 0_ns);
  }
}

// 在确认排空并等待旧读许可失效后，尝试把同一实例切到旁路。
CoTryTask<std::optional<Control>> ControlStore::tryDeactivate(Deactivation &deactivation) {
  // 延续上轮锁定的退役目标，不能改用最新快照中的其他实例。
  const auto &descriptor = deactivation.descriptor_;
  // 描述符须可唯一指向要退役的分片实例。
  descriptor.check();
  // 仅尚未计时的退出请求需要首次确认排空。
  if (!deactivation.readyAt_) {
    // 从新的控制事务获取起算依据，不把提交排空请求的时刻当作确认。
    auto current = co_await read(descriptor.shard);
    // 首次读失败保持未计时状态，重试仍需等待完整周期。
    CO_RETURN_ON_ERROR(current);
    // 键缺失或实例不同都不能作为这个目标已排空的证明。
    CO_RETURN_ON_ERROR(sameInstance(*current, descriptor));
    // 其他协助方已经完成旁路时直接返回，避免重复等待。
    if ((*current)->mode == Control::Mode::Bypass) co_return **current;
    // 仍可读或只写说明尚未确认排空，不能直接进入最终事务。
    if ((*current)->mode != Control::Mode::Drain)
      // 将状态不符交还调用方重新观察，不启动等待。
      co_return makeError(StatusCode::kInvalidArg, "expected matching DRAIN");
    // A fresh confirmation starts this instance's full safety wait. DRAIN is
    // irreversible for an instance, so retries can retain the confirmation.
    // 记住确认后的绝对截止时刻，后续读写失败不延长同一实例的等待。
    deactivation.readyAt_ = BootClock::now() + std::chrono::nanoseconds(transitionWait_);
  }
  // 等待期间用空结果通知轮询方保留进度，不占用控制事务。
  if (!deactivation.ready()) co_return std::nullopt;

  // 到期后在新的读写事务内核实退役前提并尝试旁路。
  auto retired = co_await withTransaction([&](Txn &txn) -> CoTryTask<Control> {
    // 读取最新控制记录，后续写入受这次读冲突保护。
    auto latest = co_await read(txn.native, descriptor.shard);
    // 复查失败直接退出事务，不依据旧观察修改模式。
    CO_RETURN_ON_ERROR(latest);
    // 即使新实例也在排空，旧实例的计时也不能替它完成退役。
    CO_RETURN_ON_ERROR(sameInstance(*latest, descriptor));
    // 复制复查结果，后续仅变更模式。
    auto next = latest->value();
    // 并发协助方已完成退出时走只读成功路径。
    if (next.mode == Control::Mode::Bypass) co_return next;
    // 排空是本次写入的必要前提，其他模式不能被旧决定覆盖。
    if (next.mode != Control::Mode::Drain)
      // 让调用方获知等待期间状态改变，避免错误确认退役。
      co_return makeError(StatusCode::kInvalidArg, "Cache drain state changed before deactivation");
    // 等待和复查均满足后，暂存保留原身份的旁路记录。
    co_return co_await retireToBypass(txn, next, descriptor.shard);
  });
  // 已确认旁路或本轮提交成功，都将记录交给轮询方结束等待。
  if (retired) co_return std::move(retired->first);
  // 只有事务冲突才立即检查是否被其他协助方抢先完成，其余错误原样返回。
  if (retired.error().code() != TransactionCode::kConflict) co_return makeError(std::move(retired.error()));
  // Several helpers (meta controllers, the directory itself) may complete the
  // same retirement; the one that lost the race confirms the other's result.
  // 冲突本身不能证明别人已完成退役，另开事务确认当前模式。
  auto after = co_await read(descriptor.shard);
  // 无法回读就无法确认并发退出是否完成。
  CO_RETURN_ON_ERROR(after);
  // 即使回读到旁路也必须确认仍然指向同一实例。
  CO_RETURN_ON_ERROR(sameInstance(*after, descriptor));
  // 同一目标确已旁路才把本次冲突转为幂等成功。
  if ((*after)->mode == Control::Mode::Bypass) co_return **after;
  // 未观察到退出结果则保留原冲突，交给外层调度重试。
  co_return makeError(std::move(retired.error()));
}

CoTryTask<void> ControlStore::retireUnconfirmed(const ShardDescriptor &descriptor) {
  Retirement retirement(descriptor);
  while (true) {
    auto result = co_await tryRetire(retirement);
    CO_RETURN_ON_ERROR(result);
    if (*result) co_return Void{};
    co_await waitTransition(*retirement.deactivation_->readyAt_, 0_ns);
  }
}

// 停止安装和激活后，先隔离结果未知的旧事务，再按当前记录完成本实例退役。
CoTryTask<bool> ControlStore::tryRetire(Retirement &retirement) {
  // 屏障与后续排空都绑定这次曾尝试发布的实例。
  const auto &descriptor = retirement.descriptor_;
  // 退役前仍需合法目标，不能仅凭分片号退出当前服务者。
  descriptor.check();
  // 已有终态无需再次写屏障，也不会干扰后来安装的实例。
  if (retirement.complete_) co_return true;
  // Install/activation read this control key. This path may not need to change
  // the control value, so it declares the exact-key write conflict explicitly:
  // the commit is a barrier that fences every such earlier attempt still in
  // flight, including ones with unknown results. The record is read in the
  // same transaction so that its read conflict joins the barrier commit, and a
  // failure (including an unknown commit) never authorizes retiring anything.
  // 保存与首次屏障同一快照或后续轮询重新取得的记录。
  std::optional<Control> current;
  // 只有尚未确认屏障时才提交写冲突，未知结果仍需再做一次。
  if (!retirement.fenced_) {
    // 同一事务既读取目标又声明写冲突，防止观察与屏障之间漏掉并发安装。
    auto fenced = co_await withTransaction([&](Txn &txn) -> CoTryTask<std::optional<Control>> {
      // 读取曾参与安装和激活的控制键，缺记录也必须继续建立屏障。
      auto record = co_await read(txn.native, descriptor.shard);
      // 读失败则整次屏障尝试作废，不能据此释放服务资源。
      CO_RETURN_ON_ERROR(record);
      // 相同身份却绑定不同描述符时无法认定是自己的旧操作。
      if (*record && (*record)->descriptor.instanceId == descriptor.instanceId && (*record)->descriptor != descriptor) {
        // 报告身份复用并停止，避免把错误目标当作可退役实例。
        co_return makeError(StatusCode::kInvalidArg, "Cache instance identity was reused with another descriptor");
      }
      // 即使无须改值也要声明单键写冲突，挡住使用旧读版本的在途尝试。
      CO_RETURN_ON_ERROR(co_await fenceKey(txn, ControlKeys::control(descriptor.shard)));
      // 先交还屏障事务内的观察值，外层确认提交后才能据此判断。
      co_return record;
    });
    // 提交失败或结果未知时保持未确认状态，下一轮重新建立屏障。
    CO_RETURN_ON_ERROR(fenced);
    // 只有成功提交并取到版本后才允许后续轮询跳过屏障。
    retirement.fenced_ = true;
    // 使用与屏障一起核验的记录决定是否还需要主动排空。
    current = std::move(fenced->first);
  } else {
    // 屏障已确认的重试只需重新读取状态，其他控制器可能已经完成退出。
    auto observed = co_await read(descriptor.shard);
    // 读失败保留已确认的屏障，下次继续观察。
    CO_RETURN_ON_ERROR(observed);
    // 使用最新观察替代上轮记录，不能缓存尚未完成的模式判断。
    current = std::move(*observed);
  }

  // 记录仍指向本实例时才有必要核对全部服务字段。
  if (current && current->descriptor.instanceId == descriptor.instanceId)
    // 防止后续轮询中出现同一标识对应不同描述符的异常。
    CO_RETURN_ON_ERROR(sameInstance(current, descriptor));
  // 屏障已排除迟到安装，缺失、被替换或已旁路都说明本目标不再服务。
  if (!current || current->descriptor.instanceId != descriptor.instanceId || current->mode == Control::Mode::Bypass) {
    // 记下确定终态，允许生命周期结束本轮退役。
    retirement.complete_ = true;
    // 此时无需写入其他实例的控制记录。
    co_return true;
  }
  // 若本实例尚未排空，先根据当前模式停止新读许可。
  if (current->mode != Control::Mode::Drain) {
    // 独立事务重新核对目标，只写可直接退出，可读则先排空。
    auto drained = co_await drain(descriptor);
    // 模式变更失败不能视为完成，下轮在已确认的屏障之后重新观察。
    CO_RETURN_ON_ERROR(drained);
    // 只写直接退出或其他协助方已旁路时，都不再启动排空计时。
    if (drained->mode == Control::Mode::Bypass) {
      // 保留已确认旁路的终态，防止重复操作。
      retirement.complete_ = true;
      // 通知生命周期本实例退役已经完成。
      co_return true;
    }
  }
  // 首次需要等待时才创建进度，重试复用已确认的排空期限。
  if (!retirement.deactivation_) retirement.deactivation_.emplace(descriptor);
  // 让退出步骤自行新读确认排空，不能直接从上面的写请求开始计时。
  auto retired = co_await tryDeactivate(*retirement.deactivation_);
  // 失败保留屏障和已有等待进度，下轮仍可继续。
  CO_RETURN_ON_ERROR(retired);
  // 有旁路记录才算完成，空结果表示安全等待尚在进行。
  retirement.complete_ = retired->has_value();
  // 生命周期收到假值时保持排空阶段，收到真值才可待命或停止。
  co_return retirement.complete_;
}

// 目录恢复任务在表锁外为一批过期登记取得共同的安全提交上界。
CoTryTask<uint64_t> ControlStore::fenceTokens(std::span<const uint32_t> tokens) {
  // 空集合无法产生有效写冲突屏障，直接拒绝。
  if (tokens.empty()) co_return makeError(StatusCode::kInvalidArg, "empty recovery token batch");
  // 先收集唯一键，防止多个登记抽到同一令牌时重复声明冲突。
  std::set<String> keys;
  // 在创建事务之前逐个验证整批令牌，避免只隔离部分登记。
  for (auto token : tokens) {
    // 非法令牌作为参数错误返回，不能交给会触发致命检查的构键函数。
    if (token >= kFenceTokenCount) co_return makeError(StatusCode::kInvalidArg, "invalid recovery token");
    // 与业务写声明读冲突时使用完全相同的大端令牌键。
    keys.insert(ControlKeys::fence(token));
  }

  // The barrier commit bounds all attempts that declared a read conflict on
  // these keys at an older version.
  // 所有令牌放在同一次提交中，成功后一个版本即可覆盖整批。
  auto barrier = co_await withTransaction([&](Txn &txn) -> CoTryTask<void> {
    // 先从控制引擎取得本次屏障事务的读版本。
    auto readVersion = co_await txn.native.getReadVersion();
    // 无法取得读版本时不再声明冲突，登记留待后续扫描。
    CO_RETURN_ON_ERROR(readVersion);
    // 检查引擎版本能否编码，此处的读版本不能作为最终上界。
    (void)requireCacheVersion(*readVersion);
    // 为每个唯一键添加写冲突，任一失败都不提交这批屏障。
    for (const auto &key : keys) CO_RETURN_ON_ERROR(co_await fenceKey(txn, key));
    // 所有冲突已暂存，外层仍须等待引擎确认提交。
    co_return Void{};
  });
  // 屏障失败不结算令牌登记，recover 退出时会把仍活动的登记放回过期索引。
  CO_RETURN_ON_ERROR(barrier);
  // 非空批次应当标脏并提交，缺少版本说明事务结果不符合预期。
  if (!barrier->second)
    // 将缺失的提交版本报告为数据损坏，禁止以零值替代。
    co_return makeError(StatusCode::kDataCorruption, "token fence barrier has no committed version");
  // recoverBatch 重新加表锁，只对仍活动且起始时刻、恢复依据均未变的登记应用此上界。
  co_return requireCacheVersion(*barrier->second);
}

}  // namespace hf3fs::meta_cache_directory
