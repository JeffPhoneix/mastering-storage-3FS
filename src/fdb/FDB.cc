#include "FDB.h"

#include <atomic>
#include <folly/CancellationToken.h>
#include <folly/Likely.h>
#include <folly/experimental/coro/Baton.h>
#include <folly/experimental/coro/CurrentExecutor.h>
#include <folly/experimental/coro/SharedPromise.h>
#include <folly/logging/xlog.h>

#include "foundationdb/fdb_c_types.h"

namespace hf3fs::kv::fdb {

// 将字符串视图展开为字节地址和长度，二进制键值不依赖零结尾。
#define TOU8(str) reinterpret_cast<const uint8_t *>(str.data()), str.length()
// 按原生字段及配套长度借用结果缓冲区，保存到字符串时才复制。
#define VIEW(name) std::string_view(reinterpret_cast<const char *>(name), name##_length)
// 原样传递参照键、相等规则和位移，保留上层换算出的区间边界。
#define SELECTOR(selector) TOU8(selector.key), selector.orEqual, selector.offset

// 读版本和大小估算共用原生整数提取接口。
template <>
void Result<Int64Result, int64_t>::extractValue() {
  // 将取值状态与整数分开保存，数值为零本身不代表失败。
  error_ = fdb_future_get_int64(future_.get(), &value_);
}

// 从原生请求复制键字节，使结果可以移出请求对象。
template <>
void Result<KeyResult, String>::extractValue() {
  // 原生地址和长度只在提取成功后有效。
  const uint8_t *data;
  int data_length;
  // 用键接口读取二进制内容，版本戳也走这条路径。
  error_ = fdb_future_get_key(future_.get(), &data, &data_length);
  // 只有成功时才可解引用客户端返回的地址。
  if (error_ == 0) {
    // 按长度复制，键中间的零字节也会保留。
    value_ = VIEW(data);
  }
}

// 点读同时返回操作状态和键是否存在，调用方需分开判断。
template <>
void Result<ValueResult, std::optional<String>>::extractValue() {
  // 先按缺失处理，由客户端填写存在标志。
  fdb_bool_t present = false;
  const uint8_t *data;
  int data_length;
  // 一次取得存在标志及借用的数据地址和长度。
  error_ = fdb_future_get_value(future_.get(), &present, &data, &data_length);
  // 出错或键不存在时都不读缓冲区，前者另有非零错误码。
  if (error_ == 0 && present) {
    // 即使长度为零也构造已赋值的可选字符串，区别于键缺失。
    value_ = VIEW(data);
  }
}

// 将切分点数组转换成独立于原生请求的有序键列表。
template <>
void Result<KeyArrayResult, std::vector<String>>::extractValue() {
  const FDBKey *keys;
  int count = 0;
  // 客户端提供数组首地址和有效元素个数。
  error_ = fdb_future_get_key_array(future_.get(), &keys, &count);
  // 提取失败或没有切分点时保留空列表。
  if (error_ == 0 && count) {
    // 已知元素数，复制各键前一次预留容量。
    value_.reserve(count);
    // 按原生顺序遍历，保留相邻分段的边界顺序。
    for (int i = 0; i < count; ++i) {
      // 每个键使用自己的长度复制，不能按普通文本截断。
      value_.emplace_back(VIEW(keys[i].key));
    }
  }
}

// 地址查询返回以零结尾的字符串数组，逐项转为自有存储。
template <>
void Result<StringArrayResult, std::vector<String>>::extractValue() {
  const char **strings;
  int count = 0;
  // 先取得指针数组及数量，数据仍归原生请求持有。
  error_ = fdb_future_get_string_array(future_.get(), &strings, &count);
  // 成功且有地址时才访问数组。
  if (error_ == 0 && count) {
    // 按地址数预留空间，避免填充过程中反复扩容。
    value_.reserve(count);
    // 依次保留所有返回地址，不在这里挑选单个副本。
    for (int i = 0; i < count; ++i) {
      // 构造自有字符串，原生请求释放后仍可使用。
      value_.emplace_back(strings[i]);
    }
  }
}

// 把范围读取的一批数据与续读标志成对交给通用事务层。
template <>
void Result<KeyValueArrayResult, std::pair<std::vector<KeyValue>, bool>>::extractValue() {
  const FDBKeyValue *kv;
  int count;
  // 未填充结果时默认没有后续批次。
  fdb_bool_t more = false;
  // 同时取得本批记录数和客户端给出的后续数据标志。
  error_ = fdb_future_get_keyvalue_array(future_.get(), &kv, &count, &more);
  // 只有成功且非空的批次才复制记录并更新续读标志。
  if (error_ == 0 && count) {
    // 直接填充结果中的向量，方便上层整体移走。
    auto &vec = value_.first;
    // 按本批实际条数分配容量，不按请求的行数上限分配。
    vec.reserve(count);
    // 保留客户端返回顺序，反向查询也无需再次翻转。
    for (int i = 0; i < count; ++i) {
      // 将两个借用视图复制进通用 KeyValue，解除对原生缓冲区的依赖。
      vec.emplace_back(VIEW(kv[i].key), VIEW(kv[i].value));
    }
    // 上层将此位转成 hasMore，用来决定是否从末键之后继续读。
    value_.second = more;
  }
}

// 将原生分片区间转换为各自拥有边界字节的结果数组。
template <>
void Result<KeyRangeArrayResult, std::vector<KeyRange>>::extractValue() {
  const FDBKeyRange *ranges;
  int count;
  // 取回区间数组和实际个数，数组本身无需调用方释放。
  error_ = fdb_future_get_keyrange_array(future_.get(), &ranges, &count);
  // 空结果和失败都不遍历数组，由错误码区分两种情况。
  if (error_ == 0 && count) {
    // 按返回的分片数一次预留空间。
    value_.reserve(count);
    // 每轮复制一个分片的两端，保持原有区间次序。
    for (int i = 0; i < count; ++i) {
      KeyRange range;
      // 起点按对应的 begin_key_length 复制。
      range.beginKey = VIEW(ranges[i].begin_key);
      // 终点使用独立长度，不能沿用起点的字节数。
      range.endKey = VIEW(ranges[i].end_key);
      // 把已复制的两个字符串随区间一起移交结果。
      value_.push_back(std::move(range));
    }
  }
}

// 提交等操作只检查请求错误码，成功后没有额外载荷要提取。
template <>
void Result<EmptyResult, EmptyValue>::extractValue() {}

// 原生完成回调只负责通知，具体错误和载荷由恢复的协程读取。
static void coroCallback(FDBFuture *, void *para) {
  // 取回注册时借出的协程帧内信号对象，回调不负责释放它。
  auto baton = static_cast<folly::coro::Baton *>(para);
  // 即使回调先于挂起执行，后续等待也能观察到该信号。
  baton->post();
}

// 将单个原生异步请求接入协程的完成和取消路径。
template <class T, class V>
Task<T> Result<T, V>::toTask(FDBFuture *f) {
  T result;
  // 注册回调前先接管请求，注册失败时也能随结果释放。
  result.future_.reset(f);

  // 信号保存在协程帧中，直到回调通知后才结束等待。
  folly::coro::Baton baton;
  // 把信号地址作为上下文传给客户端，请求已就绪时回调可能同步执行。
  result.error_ = fdb_future_set_callback(f, coroCallback, &baton);
  // 注册失败就没有可等待的回调，不能再挂起。
  if (result.error()) {
    // 将注册错误连同句柄交还调用者，跳过载荷提取。
    co_return result;
  }
  // 取消回调和恢复后的协程可处于不同线程，用原子标志记录取消。
  std::atomic_bool cancel = false;
  // 取得当前任务的取消令牌，让上游超时或取消能触及这个请求。
  auto token = co_await folly::coro::co_current_cancellation_token;
  // 回调注册对象在等待期间存活，离开作用域时解除注册。
  folly::CancellationCallback cb(token, [&]() {
    // 先标记取消，以便原生取消同步触发完成时也能识别原因。
    cancel = true;
    // 只请求取消这个原生操作，回调仍须通知等待方。
    fdb_future_cancel(f);
  });
  // 正常完成和取消都等同一个信号，避免提前销毁回调借用的地址。
  co_await baton;
  // 此次检查若已看到取消，即使请求同时完成也不读取其结果，不能据此推断提交未生效。
  if (cancel.load()) {
    // 以已有的协程取消异常向上传播，跳过普通 FDB 错误转换。
    throw folly::OperationCancelled();
  }

  // 回调到达只说明请求就绪，还需检查操作本身是否成功。
  result.error_ = fdb_future_get_error(f);
  // 原生操作失败时没有可供提取的正常载荷。
  if (result.error()) {
    // 保留原始错误码，事务适配层据此分类并决定能否重试。
    co_return result;
  }

  // 派生类型按对应的 C 接口取值，取值错误也写入结果。
  result.extractValue();
  // 交付拥有请求引用的结果，调用方可在检查状态后移走载荷。
  co_return result;
}

// Global
// 由上下文的一次性初始化入口调用，返回版本选择状态。
fdb_error_t DB::selectAPIVersion(int version) { return fdb_select_api_version(version); }
// 将原生错误码转为客户端持有的说明文本，供上层组装错误。
std::string_view DB::errorMsg(fdb_error_t code) { return fdb_get_error(code); }
// 按传入的谓词检测错误类别，非零结果转换为真。
bool DB::evaluatePredicate(int predicate_test, fdb_error_t code) { return fdb_error_predicate(predicate_test, code); }

// Network
// 网络参数由进程共享，调用方负责按选项选择编码。
fdb_error_t DB::setNetworkOption(FDBNetworkOption option, std::string_view value /* = {} */) {
  // 同时传递地址和字节数，二进制整数中的零不会截断参数。
  return fdb_network_set_option(option, TOU8(value));
}
// 在创建网络线程前让原生客户端完成准备工作。
fdb_error_t DB::setupNetwork() { return fdb_setup_network(); }
// 网络线程阻塞运行事件循环，返回后守卫可完成线程回收。
fdb_error_t DB::runNetwork() { return fdb_run_network(); }
// 向客户端发出停网请求，等待线程退出由守卫另行完成。
fdb_error_t DB::stopNetwork() { return fdb_stop_network(); }

// DB
// 只对当前数据库句柄设置选项，控制库与业务库可分别配置。
fdb_error_t DB::setOption(FDBDatabaseOption option, std::string_view value) {
  // 按实际字节数提交选项，原生错误交由建库入口检查。
  return fdb_database_set_option(db_.get(), option, TOU8(value));
}

Task<Int64Result> DB::rebootWorker(std::string_view address, bool check /* = false */, int duration /* = 0 */) {
  co_return co_await Int64Result::toTask(fdb_database_reboot_worker(db_.get(), TOU8(address), check, duration));
}

Task<EmptyResult> DB::forceRecoveryWithDataLoss(std::string_view dcid) {
  co_return co_await EmptyResult::toTask(fdb_database_force_recovery_with_data_loss(db_.get(), TOU8(dcid)));
}

Task<EmptyResult> DB::createSnapshot(std::string_view uid, std::string_view snapCommand) {
  co_return co_await EmptyResult::toTask(fdb_database_create_snapshot(db_.get(), TOU8(uid), TOU8(snapCommand)));
}

Task<KeyResult> DB::purgeBlobGranules(const KeyRangeView &range, int64_t purgeVersion, fdb_bool_t force) {
  co_return co_await KeyResult::toTask(
      fdb_database_purge_blob_granules(db_.get(), TOU8(range.beginKey), TOU8(range.endKey), purgeVersion, force));
}

Task<EmptyResult> DB::waitPurgeGranulesComplete(std::string_view purgeKey) {
  co_return co_await EmptyResult::toTask(fdb_database_wait_purge_granules_complete(db_.get(), TOU8(purgeKey)));
}

// 新建、显式重置和错误恢复都通过此处重放事务专用标志。
fdb_error_t Transaction::applyDefaultOptions() {
  // 没有额外标志时无需调用原生设置接口。
  if (transactionOptions_) {
    // 按建库时保存的顺序遍历，同一尝试共用这份不可变选项。
    for (auto option : *transactionOptions_) {
      // 这些标志不带参数值，直接按选项编号启用。
      auto err = setOption(option);
      // 首项失败立即返回，之前成功的设置不会在这里回滚。
      if (err) return err;
    }
  }
  // 空表或全部设置成功都以零告知调用方。
  return 0;
}

// 每次尝试独享一个状态，原生回调只发布到发起请求时的那一份。
struct Transaction::ReadVersionState {
  // 成功和失败共用同一份可复制结果，多个等待者能分别取走副本。
  struct Value {
    // 原生取值或回调注册失败时保存非零错误码。
    fdb_error_t error = 0;
    // 只有错误码为零时才能把该数值用作快照版本。
    int64_t version = 0;
  };

  // 就绪后重复读取直接访问此副本，不再创建新的等待对象。
  Value result;
  // 发布标志保护上面的普通字段，读取端以获取语义配对。
  std::atomic_bool ready{false};
  // 未看到 ready 的调用者各取一个 Future，由同一次 setValue 唤醒。
  folly::coro::SharedPromise<Value> promise;

  // 由完成回调或注册失败分支发布一次结果。
  void setResult(Value value) {
    // 先同时写好版本与错误码，再允许其他线程读取。
    result = value;
    // Publish both successful and failed results before waking any waiter.
    // Repeated calls can then bypass SharedPromise's lock and allocations,
    // including an inline continuation that immediately requests the version.
    // 以释放语义发布副本，回调唤醒后立即重入也能读到完整值。
    ready.store(true, std::memory_order_release);
    // 唤醒已在等待的协程，稍晚取得等待对象的调用者也能得到相同值。
    promise.setValue(value);
  }

  // 原生请求完成时取回本次尝试的共享状态，不解引用事务对象。
  static void complete(FDBFuture *future, void *context) {
    // Only this attempt's state survives with the callback. It never accesses
    // the transaction, which may already have been moved, reset or destroyed.
    // FDB 7.1's doOnMainThread retains the result reference through send/sendError,
    // including this callback. fdb_future_destroy cancels/releases the caller's
    // reference; cancellation also delivers the callback before releasing the
    // producer reference (flow/ThreadHelper.actor.h). Inline callbacks finish
    // before prefetchReadVersion publishes the future to the transaction.
    // 重新接管注册时交出的堆对象，退出回调时释放这份共享引用。
    std::unique_ptr<std::shared_ptr<ReadVersionState>> state(static_cast<std::shared_ptr<ReadVersionState> *>(context));
    // 先用局部值接收输出，避免等待者看到尚未填完的字段。
    Value value;
    // 一次读取版本和取值错误，请求失败也必须完成通知。
    value.error = fdb_future_get_int64(future, &value.version);
    // 发布给本轮所有等待者，旧回调无法覆盖新尝试的缓存。
    (*state)->setResult(value);
  }
};

// 在没有在途业务操作时移动事务，保留原生句柄与当前版本请求的对应关系。
Transaction::Transaction(Transaction &&other) noexcept
    // 转移默认标志，移动后的事务仍可恢复原有配置。
    : transactionOptions_(std::move(other.transactionOptions_)),
      // 交出原生事务的唯一所有权，源对象不再负责销毁。
      tr_(std::move(other.tr_)),
      // 连同正在预取或已完成的请求引用一起移交。
      readVersionFuture_(std::move(other.readVersionFuture_)),
      // 保留回调指向的同一份状态，避免丢失已发布的结果。
      readVersion_(std::move(other.readVersion_)),
      // 复制原子取消标记，防止移动后重新暴露已取消的快照。
      cancelled_(other.cancelled_.load()),
      // 保留以后各轮首读是否顺带获取版本的策略。
      prefetchOnRead_(other.prefetchOnRead_),
      // 移动不能放宽建库时继承的提交权限。
      readonly_(other.readonly_),
      // 让初始化失败的事务在移动后仍报告原错误。
      error_(other.error_) {
  // 已有请求时补设新对象的一次性标记，避免再次发起或覆盖当前请求。
  if (readVersionFuture_) folly::set_once(readVersionStarted_);
}

// 预取和显式取版本共用入口，同一轮并发调用只启动一个请求。
void Transaction::prefetchReadVersion() {
  // 其他调用者等初始化完成后再访问两个成员，无需等网络结果就绪。
  folly::call_once(readVersionStarted_, [&] {
    // 为当前尝试分配新的结果槽和共享通知对象。
    auto state = std::make_shared<ReadVersionState>();
    // 单独给 C 回调准备一份共享引用，即使事务先释放也能完成发布。
    auto context = std::make_unique<std::shared_ptr<ReadVersionState>>(state);
    // 立即用独占指针接住原生请求，注册完成后再移入事务。
    decltype(readVersionFuture_) future(fdb_transaction_get_read_version(tr_.get()));
    // The callback may run synchronously. With no waiter, fulfilling the
    // shared promise only stores the result and does not enqueue application work.
    // 注册前交出堆对象所有权，防止同步回调已经释放它后再次释放。
    auto *callbackContext = context.release();
    // 将本次状态而非事务地址交给回调，兼容同步完成和稍后完成。
    auto error = fdb_future_set_callback(future.get(), ReadVersionState::complete, callbackContext);
    // 注册失败时客户端不会代为执行清理和通知。
    if (error) {
      // 收回未被回调接管的那份引用，局部 state 仍然有效。
      delete callbackContext;
      // 缓存注册错误，使本次所有取版本操作都能结束且看到相同失败。
      state->setResult({.error = error});
    }
    // 保存结果槽，即便同步回调已执行也能取得其发布值。
    readVersion_ = std::move(state);
    // 保留请求引用直至清理或移动，一次性初始化至此才完成。
    readVersionFuture_ = std::move(future);
  });
}

// 在业务操作结束后切断本次尝试与后续快照的联系。
void Transaction::clearReadVersion() {
  // 先释放请求引用，取消引发的回调仍握有自己的状态引用。
  readVersionFuture_.reset();
  // 放弃事务侧的缓存，旧回调即使晚到也只发布到旧对象。
  readVersion_.reset();
  // 最后重开一次性入口，允许下一轮首读重新请求版本。
  folly::reset_once(readVersionStarted_);
}

// 显式重置放弃当前尝试，原生事务对象本身继续复用。
void Transaction::reset() {
  // 丢弃旧读版本，下一次读取不能命中旧快照。
  clearReadVersion();
  // 清除本地取消标记，重置要求没有并发操作。
  cancelled_.store(false, std::memory_order_relaxed);
  // 让客户端清空这一轮的变更并恢复数据库默认设置。
  fdb_transaction_reset(tr_.get());
  // 补回数据库级选项无法表达的约束，包括控制读绕过版本缓存。
  auto err = applyDefaultOptions();
  // 此重置接口没有错误返回值，恢复失败会触发致命日志。
  XLOGF_IF(FATAL, err != 0, "Failed to restore FDB transaction options: {}", DB::errorMsg(err));
}

// 取消整个事务，已通过取消检查的版本读取不会在返回前再次检查此标志。
void Transaction::cancel() {
  // 先记录本地取消，缓存命中路径无需再询问客户端。
  cancelled_.store(true, std::memory_order_relaxed);
  // 通知原生层取消事务，等待中的操作各自通过完成回调收尾。
  fdb_transaction_cancel(tr_.get());
}

// 设置当前原生事务的单项参数，返回码由默认选项或重试策略检查。
[[nodiscard]] fdb_error_t Transaction::setOption(FDBTransactionOption option, std::string_view value /* = {} */) {
  // 用长度传递原始参数，兼容无值标志和二进制退避毫秒数。
  return fdb_transaction_set_option(tr_.get(), option, TOU8(value));
}

// 直接指定原生快照版本，已存在的本地读版本缓存不会随之刷新。
void Transaction::setReadVersion(int64_t version) { fdb_transaction_set_read_version(tr_.get(), version); }

// 取得本轮共享的快照版本，先区分协程取消和事务取消。
Task<Int64Result> Transaction::getReadVersion() {
  // 当前等待者有自己的取消令牌，与其他共享快照的调用者分开。
  auto token = co_await folly::coro::co_current_cancellation_token;
  // 已取消的协程直接退出，不因本次调用再启动版本读取。
  if (token.isCancellationRequested()) throw folly::OperationCancelled();

  // 为当前调用构造独立结果，无需移走共享请求的句柄。
  Int64Result result;
  // 事务已取消时即使版本曾经成功发布也不能直接返回它。
  if (cancelled_.load(std::memory_order_relaxed)) {
    // 使用原生事务取消码，外层会映射为 kCanceled。
    result.error_ = 1025;  // transaction_cancelled
    // 在访问共享缓存之前结束本次调用。
    co_return result;
  }
  // 如果首读未预取就在此启动，否则复用已有请求。
  prefetchReadVersion();
  // 一次性初始化已完成，此处引用本轮状态，等待期间不能重置事务。
  auto &state = *readVersion_;
  // 读到 ready 即可取副本，即使回调在检查后、取得 Future 前发布结果，等待者也能收到。
  const auto value = state.ready.load(std::memory_order_acquire) ? state.result : co_await state.promise.getFuture();
  // 无论走缓存还是等待路径，都保留同一个原生错误码。
  result.error_ = value.error;
  // 版本值随状态一起复制，调用者须先确认无错误。
  result.value_ = value.version;
  // 返回的是本次尝试的快照信息，不能据此判断原生事务是否仍未超时。
  co_return result;
}

// 异步查询事务估算大小，返回值与请求错误分开保存。
Task<Int64Result> Transaction::getApproximateSize() {
  // 交给整数结果包装等待完成并提取估算值。
  co_return co_await Int64Result::toTask(fdb_transaction_get_approximate_size(tr_.get()));
}

// 获取提交生成的版本戳，调用方需安排对应事务的提交。
Task<KeyResult> Transaction::getVersionstamp() {
  // 按键字节提取版本戳，保留二进制内容。
  co_return co_await KeyResult::toTask(fdb_transaction_get_versionstamp(tr_.get()));
}

// 普通点读和快照点读共用此入口，调用者选择是否登记读冲突。
Task<ValueResult> Transaction::get(std::string_view key, fdb_bool_t snapshot /* = false */) {
  // 启用预取时顺带启动本轮版本请求，不等待其完成再读数据。
  if (prefetchOnRead_) prefetchReadVersion();
  // 将键和快照标志交给客户端，结果区分缺失、空值和读取失败。
  co_return co_await ValueResult::toTask(fdb_transaction_get(tr_.get(), TOU8(key), snapshot));
}

// 按选择器定位实际键，返回键本身而非对应的值。
Task<KeyResult> Transaction::getKey(const KeySelector &selector, fdb_bool_t snapshot /* = false */) {
  // 定位键也可能是本轮首次数据读，按开关触发共享预取。
  if (prefetchOnRead_) prefetchReadVersion();
  // 展开相等规则和位移并传递快照标志，等待定位结果。
  co_return co_await KeyResult::toTask(fdb_transaction_get_key(tr_.get(), SELECTOR(selector), snapshot));
}

// 根据键查询负责该位置的地址列表。
Task<StringArrayResult> Transaction::getAddressesForKey(std::string_view key) {
  // 地址按字符串数组提取，调用者无需持有原生数组。
  co_return co_await StringArrayResult::toTask(fdb_transaction_get_addresses_for_key(tr_.get(), TOU8(key)));
}

// 将上层换算过的两端选择器和分批策略交给一次原生范围读取。
Task<KeyValueArrayResult> Transaction::getRange(const KeySelector &begin,
                                                const KeySelector &end,
                                                GetRangeLimits limits /* = GetRangeLimits() */,
                                                int iteration /* = 0 */,
                                                bool snapshot /* = false */,
                                                bool reverse /* = false */,
                                                FDBStreamingMode streamingMode /* = FDB_STREAMING_MODE_SERIAL */) {
  // 首次范围读也能启动读版本请求，后续批次复用本轮状态。
  if (prefetchOnRead_) prefetchReadVersion();
  // 等待本批完成，结果同时携带记录和是否还有后续数据的标志。
  co_return co_await KeyValueArrayResult::toTask(fdb_transaction_get_range(tr_.get(),
                                                                           // 起点选择器已由上层按下界是否包含换算。
                                                                           SELECTOR(begin),
                                                                           // 终点选择器定位到不应纳入结果的第一个位置。
                                                                           SELECTOR(end),
                                                                           // 前缀扫描用零表示不限行数，只有未传行数时才走缺省分支。
                                                                           limits.rows.value_or(-1),
                                                                           // 字节限制独立取缺省值，不由行数推算。
                                                                           limits.bytes.value_or(-1),
                                                                           // 原生客户端根据流式模式决定如何分批。
                                                                           streamingMode,
                                                                           // 迭代序号由调用者维护，此处只发出一次请求。
                                                                           iteration,
                                                                           // 快照模式跳过该范围的自动读冲突登记。
                                                                           snapshot,
                                                                           // 反向标志改变输出次序，无需交换两个边界。
                                                                           reverse));
}

// 用原生估算接口取得指定区间的数据字节数。
Task<Int64Result> Transaction::getEstimatedRangeSizeBytes(const KeyRangeView &range) {
  // 通过整数结果等待估算完成，失败时保留客户端错误。
  co_return co_await Int64Result::toTask(
      // 两端都按实际键长传入，无需在本地遍历记录。
      fdb_transaction_get_estimated_range_size_bytes(tr_.get(), TOU8(range.beginKey), TOU8(range.endKey)));
}

// 按目标分块大小请求区间切分点。
Task<KeyArrayResult> Transaction::getRangeSplitPoints(const KeyRangeView &range, int64_t chunkSize) {
  // 结果包装复制返回的各个边界键。
  co_return co_await KeyArrayResult::toTask(
      // 同时提供起止键和目标字节数，实际边界由客户端决定。
      fdb_transaction_get_range_split_points(tr_.get(), TOU8(range.beginKey), TOU8(range.endKey), chunkSize));
}

// 为指定键建立观察请求，等待原生通知或错误。
Task<EmptyResult> Transaction::watch(std::string_view key) {
  // 只等待观察结果，此处不会代替调用方提交所属事务。
  co_return co_await EmptyResult::toTask(fdb_transaction_watch(tr_.get(), TOU8(key)));
}

// 在进入原生提交流程之前执行库级只读限制。
Task<EmptyResult> Transaction::commit() {
  // 只读标志来自建事务时的数据库，先前暂存的写操作不会在这里发送。
  if (UNLIKELY(readonly_)) {
    // Prevent tools like admin_cli from mistakenly modifying data
    XLOGF(CRITICAL, "disallow call commit on a read-only FDBContext!!!");
    // 构造本地失败结果，无需申请原生异步句柄。
    EmptyResult result;
    // 外层 convertError 将本地返回的 1000 映射为 TransactionCode::kFailed。
    result.error_ = 1000; /* operation failed */
    // 直接交还错误，跳过下面的原生提交。
    co_return result;
  }
  // 等待客户端报告提交状态，结果未知时上层不能推断变更一定未生效。
  co_return co_await EmptyResult::toTask(fdb_transaction_commit(tr_.get()));
}

// 用原始错误码请求客户端退避和恢复，业务重放由外层重试循环负责。
Task<EmptyResult> Transaction::onError(fdb_error_t err) {
  // FDBRetryStrategy 已用客户端谓词检查原始码，进入恢复就丢弃旧版本，无需等退避成功。
  clearReadVersion();
  // 等待原生错误处理结束，保留客户端拒绝重试等失败结果。
  auto result = co_await EmptyResult::toTask(fdb_transaction_on_error(tr_.get(), err));
  // 只有原生恢复成功后才准备下一次尝试。
  if (!result.error()) {
    // 恢复后的事务可以再次取版本，不再沿用先前的取消标记。
    cancelled_.store(false, std::memory_order_relaxed);
    // 将默认标志恢复失败也记为本轮恢复失败，避免缺少控制读约束仍继续。
    result.error_ = applyDefaultOptions();
  }
  // 非零时 FDBTransaction::onError 返回 false，重试策略向业务层返回触发恢复的原始错误。
  co_return result;
}

// 按完整键字节暂存单键删除，最终效果取决于事务提交。
void Transaction::clear(std::string_view key) { return fdb_transaction_clear(tr_.get(), TOU8(key)); }

// 将连续键区间的删除作为一项变更交给原生事务。
void Transaction::clearRange(const KeyRangeView &range) {
  // 传入包含的起点和排除的终点，无需逐键发出删除。
  fdb_transaction_clear_range(tr_.get(), TOU8(range.beginKey), TOU8(range.endKey));
}

// 在当前事务中暂存键值覆盖，外层另行等待提交。
void Transaction::set(std::string_view key, std::string_view value) {
  // 键和值分别按长度传递，空值仍然是写入操作。
  fdb_transaction_set(tr_.get(), TOU8(key), TOU8(value));
}

// 追加由操作类型指定的原子变更，版本戳写入也走此入口。
void Transaction::atomicOp(std::string_view key, std::string_view param, FDBMutationType operationType) {
  // 上层已把版本戳偏移附到对应键或值，此处原样传递两段字节。
  return fdb_transaction_atomic_op(tr_.get(), TOU8(key), TOU8(param), operationType);
}

// 外层先确认提交成功，再来读取这个原生事务的提交版本。
[[nodiscard]] fdb_error_t Transaction::getCommittedVersion(int64_t *outVersion) {
  // 客户端通过指针写回版本，外层还会拒绝没有实际提交版本的负值。
  return fdb_transaction_get_committed_version(tr_.get(), outVersion);
}

// 在已有读写之外显式声明参与冲突检测的区间。
fdb_error_t Transaction::addConflictRange(const KeyRangeView &range, FDBConflictRangeType type) {
  // 类型决定登记读冲突还是写冲突，失败码同步交回事务适配层。
  return fdb_transaction_add_conflict_range(tr_.get(), TOU8(range.beginKey), TOU8(range.endKey), type);
}

// 查询给定区间覆盖的 Blob 分片边界，两个平台共用结果提取方式。
Task<KeyRangeArrayResult> Transaction::getBlobGranuleRanges(const KeyRangeView &range) {
// 按目标架构选择配套客户端头文件提供的函数签名。
#if defined(__x86_64__) || defined(__i386__)
  // x86 版本直接传递事务及两个边界。
  co_return co_await KeyRangeArrayResult::toTask(
      fdb_transaction_get_blob_granule_ranges(tr_.get(), TOU8(range.beginKey), TOU8(range.endKey)));
#else
  // 其他架构的调用还需为末尾参数提供零值。
  co_return co_await KeyRangeArrayResult::toTask(
      fdb_transaction_get_blob_granule_ranges(tr_.get(), TOU8(range.beginKey), TOU8(range.endKey), 0));
#endif
}

}  // namespace hf3fs::kv::fdb
