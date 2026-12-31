#pragma once

#include <algorithm>
#include <cassert>
#include <folly/Likely.h>
#include <folly/Synchronized.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/logging/xlog.h>
#include <functional>
#include <iostream>
#include <limits>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/kv/ITransaction.h"
#include "common/kv/mem/MemKV.h"
#include "common/utils/Coroutine.h"
#include "common/utils/FaultInjection.h"
#include "common/utils/RandomUtils.h"
#include "common/utils/Result.h"
#include "common/utils/Status.h"
#include "common/utils/String.h"

// 读操作命中故障注入时先挂起再返回限流或版本过旧错误，不进入实际读取。
#define FAULT_INJECTION_ON_GET(op_name)                                                                              \
  do {                                                                                                               \
    if (FAULT_INJECTION()) {                                                                                         \
      auto delayMs = folly::Random::rand32(10, 100);                                                                 \
      auto errCode =                                                                                                 \
          hf3fs::RandomUtils::randomSelect(std::vector<int>{TransactionCode::kThrottled, TransactionCode::kTooOld}); \
      XLOGF(WARN, "Inject fault on " #op_name ", errCode: {}, delayMs: {}.", errCode, delayMs);                      \
      co_await folly::coro::sleep(std::chrono::milliseconds(delayMs));                                               \
      co_return makeError(errCode, "Inject fault on " #op_name);                                                     \
    }                                                                                                                \
  } while (0)

// 提交注入可直接报错，也可标记为继续尝试提交后对调用方隐藏真实结果。
#define FAULT_INJECTION_ON_COMMIT(db_name, injectMaybeCommitted)                                                     \
  do {                                                                                                               \
    if (FAULT_INJECTION()) {                                                                                         \
      auto delayMs = folly::Random::rand32(10, 100);                                                                 \
      auto errCode = hf3fs::RandomUtils::randomSelect(                                                               \
          std::vector<int>{TransactionCode::kConflict, TransactionCode::kTooOld, TransactionCode::kMaybeCommitted}); \
      XLOGF(WARN, "Inject fault on commit, errCode: {}, delayMs: {}.", errCode, delayMs);                            \
      if (errCode == TransactionCode::kMaybeCommitted && folly::Random::oneIn(2)) {                                  \
        injectMaybeCommitted = true;                                                                                 \
        XLOGF(WARN, "Inject maybeCommitted on commit, commit transaction in " #db_name ".");                         \
      } else {                                                                                                       \
        co_return makeError(errCode, "Inject fault on commit.");                                                     \
      }                                                                                                              \
    }                                                                                                                \
  } while (0)

namespace hf3fs::kv {

// 每个事务独立维护读版本、冲突依赖和待写项，提交时才交给共享内存表。
class MemTransaction : public IReadWriteTransaction {
 public:
  // 从引擎借用表并立即选取初始快照，构造之后的并发提交不会主动刷新读版本。
  MemTransaction(mem::MemKV &mem)
      // 表由引擎持有，事务销毁不会删除其他事务可见的历史。
      : mem_(mem),
        // 通过表的共享锁取得已完成的提交版本。
        readVersion_(mem.version()) {}

  // 快照点读能看见本事务的普通修改，但不为读取新增冲突依赖。
  CoTryTask<std::optional<String>> snapshotGet(std::string_view key) override {
    // 已通过提交前检查的事务须先重置才能继续读。
    CO_RETURN_ON_ERROR(checkUsable());
    // 注入延迟发生在取事务锁前，失败时不会访问共享表。
    FAULT_INJECTION_ON_GET(snapshotGet);
    // 传入真值跳过点读登记，仍由公共实现检查取消状态。
    co_return getImpl(key, true);
  }

  // 快照范围读按两端的包含标志和页长返回归并结果，不登记范围冲突。
  CoTryTask<GetRangeResult> snapshotGetRange(const KeySelector &begin, const KeySelector &end, int32_t limit) override {
    // 拒绝复用已经进入提交阶段的事务。
    CO_RETURN_ON_ERROR(checkUsable());
    // 读故障在扫描前返回，挂起期间不占用事务锁。
    FAULT_INJECTION_ON_GET(snapshotGetRange);
    // 快照标志只控制读集登记，普通待写项仍参与分页。
    co_return getRangeImpl(begin, end, limit, true);
  }

  // 取消后读写和提交会检查取消标志，已记录的提交版本仍可查询，待写项留到重置或销毁时清理。
  CoTryTask<void> cancel() override {
    // 与实际读写和提交串行，已写入共享表的结果不会被取消撤销。
    std::scoped_lock<std::mutex> guard(mutex_);
    // 后续操作取得同一把锁后会观察到取消状态。
    canceled_ = true;
    // 清除基类提交和拒写标记，并通过重置钩子让跟踪层遗忘本次依赖。
    resetMutationGuard();
    // 返回成功表示本地取消标记已设置。
    co_return Void{};
  }

  // 显式登记单键依赖，允许调用方在未读取底层值时也要求提交校验。
  CoTryTask<void> addReadConflict(std::string_view key) override {
    // 基类已封闭本次提交尝试时禁止继续扩充读集。
    CO_RETURN_ON_ERROR(checkUsable());
    // 在同一临界区内判断本地覆盖并更新读集。
    std::scoped_lock<std::mutex> guard(mutex_);
    // 已取消时拒绝登记，避免给失效尝试增加依赖。
    if (canceled_) {
      co_return makeError(TransactionCode::kCanceled, "Canceled transaction!");
    }
    // 先写或删除再登记会跳过这个键，若要检测并发覆盖，须在普通修改之前登记。
    if (changes_.contains(key)) {
      // 此处只跳过新增，先前读过该键所留下的依赖仍保留。
      co_return Void{};
    }
    // 复制调用方的键并由集合去重，提交时按键检查更新与屏障。
    readKeys_.insert(String(key));
    co_return Void{};
  }

  // 显式保存左闭右开的读区间，提交时也能发现区间内新增的键。
  CoTryTask<void> addReadConflictRange(std::string_view begin, std::string_view end) override {
    // 提交尝试开始后不能追加范围依赖。
    CO_RETURN_ON_ERROR(checkUsable());
    // 保护区间数组，避免与提交复制读集或重置清空交错。
    std::scoped_lock<std::mutex> guard(mutex_);
    // 已取消的事务不再接收读区间。
    if (canceled_) {
      co_return makeError(TransactionCode::kCanceled, "Canceled transaction!");
    }
    // 原样复制两端，调用方负责提供有序边界，此处不按本地写集裁剪。
    readRanges_.push_back({std::string(begin), std::string(end)});
    co_return Void{};
  }

  // 声明只影响其他事务冲突判断的写区间，无需改变区间内的值。
  CoTryTask<void> addWriteConflictRange(std::string_view begin, std::string_view end) override {
    // 先确认本轮事务仍允许追加提交内容。
    CO_RETURN_ON_ERROR(checkUsable());
    // 将取消检查与写区间入队放在同一把事务锁内。
    std::scoped_lock<std::mutex> guard(mutex_);
    // 取消后不能再排入待发布的屏障。
    if (canceled_) {
      co_return makeError(TransactionCode::kCanceled, "Canceled transaction!");
    }
    // 半开区间必须至少包含起点，空区间和逆序区间都无效。
    if (begin >= end) {
      // 参数错误直接返回，当前区间不会进入提交批次。
      co_return makeError(StatusCode::kInvalidArg, "Write conflict range must be nonempty and ordered");
    }
    // 保存端点副本，直到共享表提交时才为屏障赋版本。
    writeRanges_.emplace_back(String(begin), String(end));
    // 此时仅完成事务内登记，其他事务尚不受此屏障影响。
    co_return Void{};
  }

  // 普通点读优先读本地修改，从共享表读取时为提交登记依赖。
  CoTryTask<std::optional<String>> get(std::string_view key) override {
    // 在可能挂起的注入逻辑前排除已进入提交阶段的尝试。
    CO_RETURN_ON_ERROR(checkUsable());
    // 命中注入时直接向等待方返回读错误，不产生新的点读依赖。
    FAULT_INJECTION_ON_GET(get);
    // 传入假值使未被本地覆盖的键进入冲突检查。
    co_return getImpl(key, false);
  }

  // 普通范围读对本页覆盖的键区间登记冲突，包含可见键之间的空隙。
  CoTryTask<GetRangeResult> getRange(const KeySelector &begin, const KeySelector &end, int32_t limit) override {
    // 先检查基类的提交状态，避免已封闭的事务再次扫描。
    CO_RETURN_ON_ERROR(checkUsable());
    // 读故障发生在归并和登记区间之前。
    FAULT_INJECTION_ON_GET(getRange);
    // 由公共实现按归并后的末键决定本页的保护范围。
    co_return getRangeImpl(begin, end, limit, false);
  }

  // 获取本次尝试使用的快照版本，重置后首次取版可能访问共享表。
  CoTryTask<int64_t> getReadVersion() override {
    // 提交检查通过后不再允许通过此接口取读版本。
    CO_RETURN_ON_ERROR(checkUsable());
    // 序列化取版、显式设版与重置，避免并发首次取版各选一个快照。
    std::scoped_lock<std::mutex> guard(mutex_);
    // 已取消时不为本次尝试重新选版。
    if (canceled_) {
      co_return makeError(TransactionCode::kCanceled, "Canceled transaction!");
    }
    // 返回缓存版本，尚未选版时才读取表的当前版本。
    co_return readVersion();
  }

  // 暂存普通写入，同键多次普通修改只保留最后一次。
  CoTryTask<void> set(std::string_view key, std::string_view value) override {
    // 基类检查可用性并调用写入钩子，未跟踪的 INOD 或 DENT 修改会使本轮提交被拒。
    CO_RETURN_ON_ERROR(checkMutation(key));
    // 更新待写表期间禁止点读、范围归并和提交同时读取该表。
    std::scoped_lock<std::mutex> guard(mutex_);
    // 取得事务锁后复查取消状态，取消则不改待写表。
    if (canceled_) {
      co_return makeError(TransactionCode::kCanceled, "Canceled transaction!");
    }
    // 复制键值并覆盖同键的先前写入或删除，空字符串也代表有效值。
    changes_[String(key)] = value;
    // 写入成功只表示本事务可读到该值，其他事务要等提交。
    co_return Void{};
  }

  // 暂存含十字节占位区的键，最终键由提交版本与批内序号确定。
  CoTryTask<void> setVersionstampedKey(std::string_view key, uint32_t offset, std::string_view value) override {
    // 拒绝已属或可能通过替换前缀变成 INOD 或 DENT 的键，避免漏记最终键的依赖。
    CO_RETURN_ON_ERROR(beforeVersionstampedKey(key, offset));
    // 用事务锁固定版本戳写入的排队顺序。
    std::scoped_lock<std::mutex> guard(mutex_);
    // 取消后不能留下待生成的键。
    if (canceled_) {
      co_return makeError(TransactionCode::kCanceled, "Canceled transaction!");
    }
    // 先排除偏移超出键长，再用剩余字节数判断能否完整覆盖版本戳。
    if (offset > key.size() || key.size() - offset < 10) {
      // 占位空间不足直接报参数错误，本次模板不会入队。
      co_return makeError(StatusCode::kInvalidArg,
                          fmt::format("setVersionstampedKey: {} + 10 > key.size {}", offset, key.size()));
    }
    // 键模板和值模板共用批内序号，顺序由持锁入队的先后决定。
    versionstampedChanges_.push_back(
        // 复制键和值并标明替换键，调用方无需让字符串视图存活到提交。
        mem::MemKV::VersionstampedKV::versionstampedKey(std::string(key), offset, std::string(value)));
    // 返回时最终键尚未生成，普通读路径不会归并这条模板。
    co_return Void{};
  }

  // 固定索引键并延迟填充值中的版本戳，控制记录可据此保存激活版本。
  CoTryTask<void> setVersionstampedValue(std::string_view key, std::string_view value, uint32_t offset) override {
    // 键在提交前已经确定，可沿普通写入路径检查元数据跟踪要求。
    CO_RETURN_ON_ERROR(checkMutation(key));
    // 键模板和值模板共用一个队列，持锁追加才能确定两者的相对顺序。
    std::scoped_lock<std::mutex> guard(mutex_);
    // 若取消已生效，拒绝加入本轮的版本戳修改。
    if (canceled_) {
      co_return makeError(TransactionCode::kCanceled, "Canceled transaction!");
    }
    // 偏移相对值首字节，先检查起点再判断余量是否至少十字节。
    if (offset > value.size() || value.size() - offset < 10) {
      // 偏移错误不会像元数据拒写那样封闭提交，调用方须检查返回值，避免只提交其余修改。
      co_return makeError(StatusCode::kInvalidArg,
                          fmt::format("setVersionstampedValue: {} + 10 > value.size {}", offset, value.size()));
    }
    // 值模板独立排队，不覆盖普通待写表中的同键记录。
    versionstampedChanges_.push_back(
        // 复制固定键和值模板，标记提交时只替换值内的占位区。
        mem::MemKV::VersionstampedKV::versionstampedValue(std::string(key), std::string(value), offset));
    // 此时只完成暂存，提交版本要等共享表通过冲突检查后才确定。
    co_return Void{};
  }

  // Check given keys are in transaction's conflict set.
  bool checkConflictSet(const std::vector<String> &readConflict,
                        const std::vector<String> &writeConflict,
                        bool exactly = false) {
    std::scoped_lock<std::mutex> guard(mutex_);
    for (auto &key : readConflict) {
      if (!readKeys_.contains(key)) {
        XLOGF(ERR, "Read conflict set doesn't contains key {}", key);
        return false;
      }
    }
    for (auto &key : writeConflict) {
      auto iter = std::find_if(changes_.begin(), changes_.end(), [&](auto &iter) -> bool { return iter.first == key; });
      if (iter == changes_.end()) {
        XLOGF(ERR, "Write conflict set doesn't contains key {}", key);
        return false;
      }
    }
    if (!exactly) {
      return true;
    }

    // transaction's conflict set should only given keys
    for (auto &key : readKeys_) {
      if (std::find(readConflict.begin(), readConflict.end(), key) == readConflict.end()) {
        XLOGF(ERR, "Read conflict contains unexpected key {}", key);
        return false;
      }
    }
    for (auto &change : changes_) {
      if (std::find(writeConflict.begin(), writeConflict.end(), change.first) == writeConflict.end()) {
        XLOGF(ERR, "Write conflict contains unexpected key {}", change.first);
        return false;
      }
    }
    return true;
  }

  // 暂存单键删除，让事务内读取立即看见缺失，旧快照仍由共享表提供。
  CoTryTask<void> clear(std::string_view key) override {
    // 删除与写值遵守相同的元数据保护规则，拒绝的修改会阻止本轮提交。
    CO_RETURN_ON_ERROR(checkMutation(key));
    // 持锁替换本地记录，防止归并过程同时使用该键的旧值。
    std::scoped_lock<std::mutex> guard(mutex_);
    // 已取消则保留原有缓冲，不追加删除操作。
    if (canceled_) {
      co_return makeError(TransactionCode::kCanceled, "Canceled transaction!");
    }
    // 空可选值遮住底层历史及先前普通写入，与写入空字符串不同。
    changes_[String(key)] = std::optional<String>();
    // 删除标记要到提交成功后才进入共享版本链。
    co_return Void{};
  }

  // 提交本次尝试的读依赖和三类写入，只有得到确定成功结果才记录返回版本。
  CoTryTask<void> commit() override {
    // 基类先检查拒写标记和提交授权，通过即封闭本次尝试，后续失败重用前也须重置。
    CO_RETURN_ON_ERROR(checkCommit());
    // 默认向调用方传递真实结果，注入逻辑可要求隐藏本次结果。
    bool injectMaybeCommitted = false;
    // 注入可能在取锁前直接返回错误，也可能让下方照常尝试提交。
    FAULT_INJECTION_ON_COMMIT(MemKV, injectMaybeCommitted);

    // 持事务锁固定整个批次，再进入共享表的临界区，期间取消和重置无法改动缓冲。
    std::scoped_lock<std::mutex> guard(mutex_);
    // 若取消先取得锁并生效，本次不再调用共享表。
    if (canceled_) {
      co_return makeError(TransactionCode::kCanceled, "Canceled transaction!");
    }

    // 将有序待写表转换成共享表接收的键与可选值序列。
    std::vector<std::pair<String, std::optional<String>>> vec;
    // 每个普通修改键只占一项，按去重后的键数预留空间。
    vec.reserve(changes_.size());
    // 按键序取出每个键的最终普通修改。
    for (auto iter : changes_) {
      // 保留空可选值，让底层区分删除和写入空字符串。
      vec.emplace_back(iter.first, iter.second);
    }
    // 以本轮读版本校验点和范围依赖，连同版本戳修改及显式写屏障一次提交。
    auto result = mem_.commit(readVersion(), readKeys_, readRanges_, vec, versionstampedChanges_, writeRanges_);
    // 此注入分支覆盖真实成功或失败结果，共享表若已写入也不会回滚。
    if (UNLIKELY(injectMaybeCommitted)) {
      XLOGF(ERR,
            "Inject mayebeCommitted error after commit, MemKV commit result is {}.",
            result.hasError() ? result.error().describe() : "OK");
      // 返回结果未知且不登记提交版本，上层须考虑写入已生效的可能。
      co_return makeError(TransactionCode::kMaybeCommitted, "Fault injection commit unknown result.");
    }
    // 冲突原样返回，元数据驱动的 defaultBackoff 获准重试后才会重置事务并等待。
    CO_RETURN_ON_ERROR(result);
    // 确认成功后缓存底层返回值，无写入的成功提交仍为负一。
    commitVersion_ = *result;
    // 协程完成后调用方可另取提交版本，成功仅涉及进程内状态。
    co_return Void{};
  }

  // 显式指定后续读取使用的快照，此处不检查版本是否已在表中出现。
  void setReadVersion(int64_t version) override {
    // 与读路径共用事务锁，避免在一次范围归并中途切换版本。
    std::scoped_lock<std::mutex> guard(mutex_);
    // 接受版本零，负数被忽略且不会撤销原有选择。
    if (version >= 0) {
      // 只替换读版本，已有读集和待写项不会随之清空。
      readVersion_ = version;
    }
  }

  // 供提交方取回已确认的版本，负值表示没有可用的提交版本。
  int64_t getCommittedVersion() override {
    // 在提交取得事务锁之前查询仍可能读到负一，调用方应先等待 commit 成功返回。
    std::scoped_lock<std::mutex> guard(mutex_);
    // 基类的结果接口会把负值转换成取版本失败。
    return commitVersion_;
  };

  // 丢弃本轮尝试的全部本地状态，复用同一张共享表开启下一轮。
  void reset() override {
    // 重新允许基类接收修改和提交，同时通知派生跟踪层清理依赖。
    resetMutationGuard();
    // 在事务锁内统一清空版本、取消状态、读集和写集。
    std::scoped_lock<std::mutex> guard(mutex_);
    // 延迟到下次需要快照时再选版，以便重试看到更新。
    readVersion_ = -1;
    // 禁止下一轮误用上一轮已确认的版本。
    commitVersion_ = -1;
    // 解除本地取消状态，使后续操作可再次访问共享表。
    canceled_ = false;
    // 旧的点读依赖只适用于上一轮快照。
    readKeys_.clear();
    // 清除显式读区间及分页扫描生成的读依赖。
    readRanges_.clear();
    // 未提交的写屏障不能随下一轮操作发布。
    writeRanges_.clear();
    // 同时丢弃普通写值和删除标记。
    changes_.clear();
    // 清空尚待填入提交版本的键值模板。
    versionstampedChanges_.clear();
  }

  // check txn1 updated txn2's read set
  static bool checkConflict(MemTransaction &txn1, MemTransaction &txn2) {
    std::scoped_lock<std::mutex> guard1(txn1.mutex_);
    std::scoped_lock<std::mutex> guard2(txn2.mutex_);

    for (auto &change : txn1.changes_) {
      auto &key = change.first;
      if (std::find(txn2.readKeys_.begin(), txn2.readKeys_.end(), key) != txn2.readKeys_.end()) {
        return true;
      }
      for (auto &range : txn2.readRanges_) {
        if (key >= range.first && key < range.second) {
          return true;
        }
      }
    }
    return false;
  }

  // trackTransaction 只借走表引用，新建的跟踪事务重新取版，不继承原事务的读集或待写项。
  mem::MemKV &kv() { return mem_; }

 private:
  // 由持有事务锁的调用方选定快照，首次选定后复用到重置或显式改版。
  int64_t readVersion() {
    // 负值表示重置后尚未选版，版本零已经是合法快照。
    if (readVersion_ < 0) {
      // 在事务锁内短暂取得表的共享锁，缓存此刻的提交版本。
      readVersion_ = mem_.version();
    }
    // 后续读取沿用缓存值，避免并发提交改变同一轮的默认快照。
    return readVersion_;
  }

  // 统一点读路径，快照标志只影响是否记录来自共享表的读依赖。
  Result<std::optional<String>> getImpl(std::string_view key, bool snapshot) {
    // 将取消检查、本地查找和读集登记与并发写入串行化。
    std::scoped_lock<std::mutex> guard(mutex_);
    // 即使读入口已通过可用性检查，取锁时仍可能发现事务已取消。
    if (canceled_) {
      return makeError(TransactionCode::kCanceled, "Canceled transaction!");
    }

    // 只查普通修改，版本戳模板在提交前不参与本地读取。
    if (changes_.count(key)) {
      // 直接返回本地值或删除标记，跳过底层查询和新增依赖。
      return changes_.at(String(key));
    }
    // Idempotent::load 用普通读查同一回执，两笔事务都读空时，先写入回执的一方会使另一方提交冲突。
    if (!snapshot) {
      // 在查询之前登记键，读到缺失也能检测随后发生的插入。
      readKeys_.insert(String(key));
    }
    // 按本轮快照读取历史，保留缺失与读取失败的区别。
    return mem_.get(key, readVersion());
  }

  // 将已提交快照和本地普通修改按键归并，再分页并确定实际读区间。
  Result<GetRangeResult> getRangeImpl(const KeySelector &begin, const KeySelector &end, int32_t limit, bool snapshot) {
    // 扫描和归并期间持有事务锁，防止待写表迭代器失效或读集被重置。
    std::scoped_lock<std::mutex> guard(mutex_);
    // 取消生效后无需再扫描底层历史。
    if (canceled_) {
      return makeError(TransactionCode::kCanceled, "Canceled transaction!");
    }
    // always get all kvs in range
    // 底层先取最多 INT32_MAX 个可见键，本地删除可能抵消整页，所以归并后才按请求条数截断。
    auto result = mem_.getRange(begin, end, std::numeric_limits<int32_t>::max(), readVersion());
    // 底层失败时不归并，也不留下本次范围读依赖。
    RETURN_ON_ERROR(result);

    // 从首个不小于起点的待写键开始，与底层扫描对齐。
    auto changeIt = changes_.lower_bound(begin.key);
    // 开放左端点时跳过恰好同名的本地修改。
    if (changeIt != changes_.end() && !begin.inclusive && changeIt->first == begin.key) ++changeIt;

    // 起点之后若没有本地修改，就直接沿用底层结果。
    if (changeIt != changes_.end()) {
      // 单独构造归并结果，避免追加时破坏原快照迭代器。
      std::vector<KeyValue> newKvs;
      // 原始游标从本次快照的最小可见键起步。
      auto originIt = result->kvs.begin();
      // 判断快照候选是否耗尽，耗尽后只需处理本地尾段。
      auto originEnded = [&] { return originIt == result->kvs.end(); };
      // 本地游标既受用户右端点限制，也不能跨过底层尚未扫描的部分。
      auto changeEnded = [&] {
        // 待写表已耗尽时先停止，避免解引用尾迭代器。
        if (changeIt == changes_.end()) return true;
        // 闭右端允许同名修改，只有严格越过端点才停止。
        if (end.inclusive && changeIt->first > end.key) return true;
        // 开右端从等于端点的键起就不再接收修改。
        if (!end.inclusive && changeIt->first >= end.key) return true;
        // 若底层仍有候选键，当前归并只能覆盖底层已返回的前缀。
        if (result->hasMore) {
          // 下方用底层末键界定前缀，因此要求该页非空。
          assert(!result->kvs.empty());
          // 更晚的本地键可能与下一页的历史交错，不能提前输出。
          if (changeIt->first > result->kvs.back().key) return true;
        }
        // 当前修改仍在本次归并区间内。
        return false;
      };
      // 本地插入和同键覆盖共用此步骤，删除操作不产生输出。
      auto pushChange = [&] {
        // 只复制有值的修改，空字符串仍是需要返回的值。
        if (changeIt->second.has_value()) newKvs.emplace_back(changeIt->first, *changeIt->second);
      };
      // 两路都有候选时每轮消费较小键，同键时同时消费两路。
      for (;;) {
        // 任一路到达边界后改由后面的尾段循环收尾。
        if (originEnded() || changeEnded()) break;
        // 快照键更小意味着没有本地修改覆盖它。
        if (originIt->key < changeIt->first) {
          // 保留这个已提交的键值对。
          newKvs.push_back(*originIt);
          // 只推进快照游标，较大的待写键留待下一轮比较。
          ++originIt;
        // 本地键更小，当前快照中没有同名可见值。
        } else if (originIt->key > changeIt->first) {
          // 输出本地新增值，若是删除不存在的键则不输出。
          pushChange();
          // 只消费这条修改，保留当前快照键继续比较。
          ++changeIt;
        // 两路同键时由本地修改决定最终是否可见。
        } else {
          // 写值替换原值，删除则让这个键从结果消失。
          pushChange();
          // 当前修改已经生效，下一轮从更大的待写键开始。
          ++changeIt;
          // 同时跳过已被遮住的快照记录，防止旧值再次出现。
          ++originIt;
        }
      }
      // 本地候选用尽后按原序接上尚未消费的快照尾段。
      for (; !originEnded(); ++originIt) {
        // 剩余快照键不再有本页内的本地覆盖。
        newKvs.push_back(*originIt);
      }
      // 快照候选用尽后仅处理仍在本次边界内的待写项。
      for (; !changeEnded(); ++changeIt) {
        // 尾段也只输出写值，避免将删除标记作为键值返回。
        pushChange();
      }
      // 用归并后的可见序列替换原页，保留底层已有的续页标志。
      result->kvs = std::move(newKvs);
    }

    // 非正页长沿用共享表的默认限制，作用于归并后的可见键数。
    if (limit < 1) {
      limit = mem::memKvDefaultLimit;
    }
    // 本地插入也可能使原本能一次读完的区间需要分页。
    if (result->kvs.size() > (size_t)limit) {
      // 保留按键排序的前若干项，索引为页长的元素是首个被排除的键。
      result->kvs = std::vector(&result->kvs[0], &result->kvs[(size_t)limit]);
      // 通知调用方可从本页末键之后继续扫描。
      result->hasMore = true;
      // 截断后条目数应恰好等于请求的正页长。
      assert(result->kvs.size() == (size_t)limit);
    }

    // 统一转换成左闭区间，开放起点通过追加零字节排除起点本身。
    String rangeBegin = begin.inclusive ? String(begin.key) : TransactionHelper::keyAfter(begin.key);
    // 排他上界由是否读完整个区间决定。
    String rangeEnd;
    // 还有后续页时只保护已返回的前缀，依赖本页存在末键。
    if (result->hasMore) {
      // 取归并并截断后的末键后继，确保末键本身也参与冲突检查。
      rangeEnd = TransactionHelper::keyAfter(result->kvs.end()[-1].key);
    // 读到区间末尾时，最后一个可见键之后的空隙也属于读集。
    } else {
      // 闭右端转为其后继，开右端直接作为排他上界。
      rangeEnd = end.inclusive ? TransactionHelper::keyAfter(end.key) : String(end.key);
    }
    // 快照扫描只返回数据，普通扫描才要求提交时验证区间。
    if (!snapshot) {
      // 没有匹配项也要检测并发插入，此处不筛掉换算后起止相等或逆序的区间。
      readRanges_.push_back({rangeBegin, rangeEnd});
    }

    // listByPrefix 在仍有额度且 hasMore 为真时，用本页末键作为下一页的开区间起点。
    return result;
  }

  // 保护本事务的版本、取消标志和读写集合，访问共享表时先取此锁再取表锁。
  std::mutex mutex_;
  // 引擎持有的多版本表引用，重置只丢弃事务状态，不替换底层表。
  mem::MemKV &mem_;
  // 取消后保持为真，直到重置才允许新一轮读写。
  bool canceled_ = false;
  // 本轮选定的快照版本，重置后的负一表示下次按需取版。
  int64_t readVersion_ = -1;
  // 仅保存收到确定成功结果的提交版本，负一也用于成功但无写入的情况。
  int64_t commitVersion_ = -1;
  // 去重保存普通点读及显式依赖的键，包括读取时尚不存在的键。
  std::unordered_set<String> readKeys_;
  // 按登记顺序保存左闭右开的读依赖，分页读只加入本页覆盖的区间。
  std::vector<std::pair<String, String>> readRanges_;
  // 仅在本次提交成功后才生效的半开写屏障区间。
  std::vector<std::pair<String, String>> writeRanges_;
  // 按键排序保存最后一次普通修改，空可选值表示删除，供点查和范围归并使用。
  std::map<String, std::optional<String>, std::less<>> changes_;
  // 按追加顺序保存键或值模板，批内序号由共享表提交时依次分配。
  std::vector<mem::MemKV::VersionstampedKV> versionstampedChanges_;
};

}  // namespace hf3fs::kv
