#include "kv/LevelDBStore.h"

#include <folly/logging/xlog.h>
#include <utility>
#include <variant>

#include "common/utils/ObjectPool.h"
#include "common/utils/Size.h"
#include "leveldb/cache.h"
#include "leveldb/iterator.h"
#include "leveldb/options.h"
#include "leveldb/slice.h"
#include "leveldb/status.h"
#include "leveldb/write_batch.h"

namespace hf3fs::kv {
namespace {

// 按地址和长度借用输入，二进制键值中的零字节不会截断内容。
inline leveldb::Slice slice(std::string_view v) { return leveldb::Slice{v.data(), v.length()}; }
// 将引擎字节区借给接口层，转换本身不延长数据寿命。
inline std::string_view view(leveldb::Slice s) { return std::string_view{s.data(), s.size()}; }

// 批次池复用包装对象的存储，每次领取都重新构造写批次。
using LevelDBBatchOperationsPool = ObjectPool<LevelDBStore::LevelDBBatchOperations>;
// 游标池只缓存对象内存，不保留上次扫描的位置。
using LevelDBIteratorPool = ObjectPool<LevelDBStore::LevelDBIterator>;

// 为选择共享模式的库提供同一块读取缓存。
leveldb::Cache *sharedBlockCache(size_t capacity) {
  // 首次调用的容量决定静态缓存大小，后续请求不会调整它。
  static std::unique_ptr<leveldb::Cache> cache{leveldb::NewLRUCache(capacity)};
  // 只交出借用指针，所有权留在函数静态对象中。
  return cache.get();
}

}  // namespace

// get value corresponding to key.
// 将一次精确查找转换成自有字符串或可区分的读错误。
Result<std::string> LevelDBStore::get(std::string_view key) {
  // 点查使用默认读选项，扫描的填充开关不参与此次读取。
  leveldb::ReadOptions options;
  // 单独接收引擎复制出的值，避免向调用方暴露内部缓冲。
  std::string value;
  // 以完整键查询并同时取得执行状态。
  auto status = db_->Get(options, slice(key), &value);
  // 先排除读取失败，避免把未填充的字符串当作空值返回。
  if (UNLIKELY(!status.ok())) {
    // 只有引擎明确报告不存在时才走缺键路径。
    if (status.IsNotFound()) {
      // 缺键没有可返回的值，与成功读到空字符串分开表示。
      return makeError(StatusCode::kKVStoreNotFound);
    }
    // 把其他引擎故障的描述带入统一错误。
    auto msg = fmt::format("LevelDB get error: {}", status.ToString());
    XLOG(ERR, msg);
    // 读失败直接向上传递，此处不进行重试。
    return makeError(StatusCode::kKVStoreGetError, std::move(msg));
  }
  // 将命中的值移交结果，空字符串也能表示有效记录。
  return Result<std::string>(std::move(value));
}

// 限量遍历连续的匹配键，并在需要时复制下一个未消费键。
Result<Void> LevelDBStore::iterateKeysWithPrefix(std::string_view prefix,
                                                 uint32_t limit,
                                                 IterateFunc func,
                                                 std::optional<std::string> *nextValidKey /* = nullptr */) {
  // 为这一次扫描创建独立读选项。
  leveldb::ReadOptions options;
  // 在扫描开始时采样是否允许新读入的块占用缓存。
  options.fill_cache = config_.leveldb_iterator_fill_cache();
  // 扫描直接使用原生游标，未经过 createIterator 的判空和池化包装。
  std::unique_ptr<leveldb::Iterator> iterator{db_->NewIterator(options)};
  // 从大于等于前缀的首项开始，精确相等也应回调。
  iterator->Seek(slice(prefix));
  // 记录循环是否因越出前缀区间而停止。
  bool prefixBreak = false;
  // 每轮成功调用后计数并前移，使限额耗尽时游标指向下一项。
  for (uint32_t i = 0; iterator->Valid() && i < limit; ++i, iterator->Next()) {
    // 当前键切片只在游标停留于本项时使用。
    auto key = iterator->key();
    // 下界查找可能直接落到其他前缀，交给回调前必须验证。
    if (key.starts_with(slice(prefix))) {
      // 同步借出键值，回调报错立即返回并跳过续读键与状态检查。
      RETURN_ON_ERROR(func(view(key), view(iterator->value())));
    } else {
      // 标记已越界，避免把下一组的首键作为续读位置。
      prefixBreak = true;
      // 同前缀记录连续，越界后无需继续扫描。
      break;
    }
  }
  // 仅在提供输出地址且当前位置仍属该组时写出，零限额也可取得首键。
  if (nextValidKey && !prefixBreak && iterator->Valid() && iterator->key().starts_with(slice(prefix))) {
    // 可选字符串复制当前键，使其在局部游标销毁后仍有效。
    *nextValidKey = view(iterator->key());
  }
  // 位置失效也可能源于读取故障，结束前单独检查状态。
  if (UNLIKELY(!iterator->status().ok())) {
    auto msg = fmt::format("LevelDB iterate error: {}", iterator->status().ToString());
    XLOG(ERR, msg);
    // 返回遍历错误，已经执行的回调不会撤回。
    return makeError(StatusCode::kKVStoreGetError, std::move(msg));
  }
  // 到尾、达到限额或离开前缀区间都可正常结束。
  return Void{};
}

// put a key-value pair.
// 将单键覆盖直接提交到已打开的库。
Result<Void> LevelDBStore::put(std::string_view key, std::string_view value, bool sync /* = false */) {
  // 每次写入单独设置选项，避免同步要求影响下一次调用。
  leveldb::WriteOptions options;
  // 本次传入 false 仍沿用所属库的同步要求，传入 true 则强制同步。
  options.sync = config_.sync_when_write() || sync;
  // 在输入视图仍有效时调用引擎并等待本次写入返回。
  auto status = db_->Put(options, slice(key), slice(value));
  // 引擎报告失败时保留错误描述，这里不会回读该键确认最终值。
  if (UNLIKELY(!status.ok())) {
    auto msg = fmt::format("LevelDB put error: {}", status.ToString());
    XLOG(ERR, msg);
    // 统一报告设置失败，不在此处自动重写。
    return makeError(StatusCode::kKVStoreSetError, std::move(msg));
  }
  // 成功表示本次 Put 按所选同步策略返回。
  return Void{};
}

// remove a key-value pair.
// 通过一次删除调用移除指定键，无需先读取原值。
Result<Void> LevelDBStore::remove(std::string_view key) {
  // 删除使用本次调用自己的写参数。
  leveldb::WriteOptions options;
  // 接口没有单次删除的同步覆盖项，直接采用热更新值。
  options.sync = config_.sync_when_write();
  // 以引擎删除结果作为完成依据，不返回删除行数。
  auto status = db_->Delete(options, slice(key));
  // 删除异常沿写错误路径上报。
  if (UNLIKELY(!status.ok())) {
    auto msg = fmt::format("LevelDB delete error: {}", status.ToString());
    XLOG(ERR, msg);
    // 向调用方交回带引擎说明的失败结果。
    return makeError(StatusCode::kKVStoreSetError, std::move(msg));
  }
  // 成功不区分此前是否存在该键。
  return Void{};
}

// batch operations.
// 把覆盖记录编码到批次中，暂不提交给数据库。
void LevelDBStore::LevelDBBatchOperations::put(std::string_view key, std::string_view value) {
  // 同时保存键和值，追加后调用方可复用输入缓冲。
  writeBatch_.Put(slice(key), slice(value));
}

// 删除也按顺序写入同一批次，保留与覆盖操作的相对次序。
void LevelDBStore::LevelDBBatchOperations::remove(std::string_view key) { writeBatch_.Delete(slice(key)); }

// 以所属库的同步策略提交整个操作序列。
Result<Void> LevelDBStore::LevelDBBatchOperations::commit() {
  // 快速路径判断的是估算字节数，不能据此推断所有空批次都会命中。
  if (writeBatch_.ApproximateSize() == 0) {
    // 估算为零时直接成功，不调用引擎。
    return Void{};
  }
  // 为整批操作共用一份写参数。
  leveldb::WriteOptions options;
  // 在提交时读取配置，追加时的同步设置不决定本次写入。
  options.sync = db_.config_.sync_when_write();
  // 把累计的操作一次交给目标库并等待 Write 返回。
  auto status = db_.db_->Write(options, &writeBatch_);
  // 批量写失败时保留批次内容和引擎状态。
  if (UNLIKELY(!status.ok())) {
    auto msg = fmt::format("LevelDB write error: {}", status.ToString());
    XLOG(ERR, msg);
    // 返回整批写错误，由调用方决定如何处置原列表。
    return makeError(StatusCode::kKVStoreSetError, std::move(msg));
  }
  // 成功后也未清空批次，继续追加前应考虑旧操作会被重放。
  return Void{};
}

// 临时池指针析构时先销毁写批次，再缓存其存储空间。
void LevelDBStore::LevelDBBatchOperations::destroy() { LevelDBBatchOperationsPool::Ptr{this}; }

// 为当前实例借出独占批次，生命周期由接口指针管理。
KVStore::BatchOptionsPtr LevelDBStore::createBatchOps() {
  // 在池内构造绑定本库的对象，再把销毁责任交给接口删除器。
  return BatchOptionsPtr{LevelDBBatchOperationsPool::get(*this).release()};
}

// 按完整二进制键查找首个不小于它的位置。
void LevelDBStore::LevelDBIterator::seek(std::string_view key) { iterator_->Seek(slice(key)); }
// 从最小键开始扫描，空库会使当前位置无效。
void LevelDBStore::LevelDBIterator::seekToFirst() { iterator_->SeekToFirst(); }
// 将位置移至最大键，后续读取仍以有效性为前提。
void LevelDBStore::LevelDBIterator::seekToLast() { iterator_->SeekToLast(); }
// 推进原生迭代器，之前借出的切片不能继续依赖。
void LevelDBStore::LevelDBIterator::next() { iterator_->Next(); }
// 查询独立于当前位置的遍历状态。
Result<Void> LevelDBStore::LevelDBIterator::status() const {
  // 引擎报错时提取具体原因，避免把故障当作自然到尾。
  if (UNLIKELY(!iterator_->status().ok())) {
    auto msg = fmt::format("LevelDB iterate error: {}", iterator_->status().ToString());
    XLOG(ERR, msg);
    // 游标读失败与前缀扫描使用同一错误码。
    return makeError(StatusCode::kKVStoreGetError, std::move(msg));
  }
  // 状态正常仍需检查是否还有记录。
  return Void{};
}
// 直接查询原生位置，未定位时不能读取键值。
bool LevelDBStore::LevelDBIterator::valid() const { return iterator_->Valid(); }
// 用视图暴露当前键，跨步保存需要复制。
std::string_view LevelDBStore::LevelDBIterator::key() const { return view(iterator_->key()); }
// 返回值借用引擎缓冲区，游标析构后不可访问。
std::string_view LevelDBStore::LevelDBIterator::value() const { return view(iterator_->value()); }
// 池删除器析构包装对象，随之释放底层游标并回收外层内存。
void LevelDBStore::LevelDBIterator::destroy() { LevelDBIteratorPool::Ptr{this}; }
// 创建供调用方自行定位的游标，区别于函数内消费的前缀扫描。
KVStore::IteratorPtr LevelDBStore::createIterator() {
  // 为新游标独立构造读取参数。
  leveldb::ReadOptions options;
  // 只在创建时读取填充策略，后续移动不再重新配置。
  options.fill_cache = config_.leveldb_iterator_fill_cache();
  // 先接管引擎返回的迭代器，再准备池内包装。
  std::unique_ptr<leveldb::Iterator> it(db_->NewIterator(options));
  // 缺少底层迭代器时不能构造可用的包装对象。
  if (UNLIKELY(it == nullptr)) {
    // 以空指针通知调用方本次创建失败。
    return nullptr;
  }
  // 将原生游标移入池内对象，接口指针负责最终调用销毁入口。
  return IteratorPtr{LevelDBIteratorPool::get(std::move(it)).release()};
}

// initialize leveldb.
// 设置表文件大小、缓存和日志选项后打开指定目录，成功才接管句柄。
Result<Void> LevelDBStore::init(const Options &optionsIn) {
  // 从引擎默认选项开始覆盖本库配置。
  leveldb::Options options;
  // 只有本次请求允许时，缺库才可触发创建。
  options.create_if_missing = optionsIn.createIfMissing;
  // 设置有序表文件的目标字节大小。
  options.max_file_size = config_.leveldb_sst_file_size();
  // 将写缓冲预算传给内存表配置。
  options.write_buffer_size = config_.leveldb_write_buffer_size();
  // 按共享开关决定缓存归静态对象还是本实例持有。
  if (config_.leveldb_shared_block_cache()) {
    // 复用首次初始化的缓存，当前实例只借用指针。
    options.block_cache = sharedBlockCache(config_.leveldb_block_cache_size());
  } else {
    // 私有模式下同时保存拥有者和引擎需要的裸指针。
    cache_.reset(options.block_cache = leveldb::NewLRUCache(config_.leveldb_block_cache_size()));
  }
  // 仅在要求接入项目日志时替换默认日志实现。
  if (config_.integrate_leveldb_log()) {
    // 将适配器保存在实例中，避免打开函数返回时就销毁。
    logger_ = std::make_unique<LevelDBLogger>();
    // 引擎通过借用指针回调 Logv。
    options.info_log = logger_.get();
  }
  // 以空句柄接收打开结果，在状态检查前不发布给读写路径。
  leveldb::DB *db = nullptr;
  // 将本次目录与已组装的选项一并交给 LevelDB。
  auto status = leveldb::DB::Open(options, optionsIn.path.string(), &db);
  // 打开失败时实例仍未取得可用数据库。
  if (UNLIKELY(!status.ok())) {
    auto msg = fmt::format("LevelDB init error: {}", status.ToString());
    XLOG(ERR, msg);
    // 将引擎原因包装为打开失败，交由工厂记录请求上下文。
    return makeError(StatusCode::kKVStoreOpenFailed, std::move(msg));
  }
  // 打开成功后由成员独占指针负责最终关闭。
  db_.reset(db);
  // 至此实例才能交给上层使用。
  return Void{};
}

// create a leveldb chunk meta store object.
// 将构造和打开合为一次对外创建操作。
std::unique_ptr<LevelDBStore> LevelDBStore::create(const Config &config, const Options &options) {
  // 先建立持有配置引用的实例以承接初始化资源。
  auto store = std::make_unique<LevelDBStore>(config);
  // 传入本次打开请求，等待句柄安装完成。
  auto result = store->init(options);
  // 初始化失败时记录路径、配置和引擎错误。
  if (UNLIKELY(!result)) {
    XLOGF(ERR, "create leveldb at {} failed: {}, config: {}", options, result.error(), config.toString());
    // 局部实例随早退销毁，调用方仅收到空指针。
    return nullptr;
  }
  // 把已打开的数据库连同实例资源移交调用方。
  return store;
}

}  // namespace hf3fs::kv
