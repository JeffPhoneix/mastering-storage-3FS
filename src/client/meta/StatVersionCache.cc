#include "StatVersionCache.h"

#include <cstring>

#include "common/serde/Serde.h"

namespace hf3fs::meta::client {

namespace {
// 同一进程中的客户端缓存共用这组容量、占用字节和条目数统计。
ValueCache::Metrics metrics("meta_client.stat_cache");
}  // namespace

// 把客户端配置的字节上限、分片数和淘汰策略交给底层缓存。
StatVersionCache::StatVersionCache(size_t capacityBytes, size_t shards, ValueCache::Eviction eviction)
    // 容量为零时跳过前台查写，避免构造键和序列化副本。
    : enabled_(capacityBytes > 0),
      // 底层将分片数向上取到至少为一的二次幂，并在各片间分配预算。
      values_(capacityBytes, shards, &metrics, eviction) {}

// 为单次或批量条件查询取得指定 inode 的原始副本。
ValueCache::Handle StatVersionCache::inode(InodeId id) {
  // 未配置容量时返回空句柄，调用者仍会向 Meta 请求属性。
  if (!enabled_) return {};
  // 底层在片锁内登记命中并取得引用，出锁后即使条目被替换也能读取原版本。
  return values_.get(ValueCache::Key::inode(id));
}

// 服务端回显版本后，从本次请求一直持有的副本恢复属性。
Result<Inode> StatVersionCache::decode(InodeId id, const ValueCache::Entry &copy) {
  // 在调用者持有句柄期间借用条目内的序列化字节。
  const auto value = copy.value();
  // 已获确认却没有属性载荷时报告数据损坏，避免把默认属性交给调用者。
  if (!value) return makeError(StatusCode::kDataCorruption, "inode copy without a value");
  // 编号只存于键中，先用请求对应的目标编号构造外层 inode。
  Inode inode{id};
  // 只反序列化写入时保存的 InodeData 部分，格式错误直接传给查询方。
  RETURN_ON_ERROR(serde::deserialize(static_cast<InodeData &>(inode), *value));
  // 返回独立对象，后续解析延迟文件长度不会改动共享副本。
  return inode;
}

// 按服务端返回的编号和版本保存属性，供后续查询带上版本请求确认。
void StatVersionCache::putInode(const Inode &inode, uint64_t version) {
  // 禁用时连零版本清理也跳过，因为本实例不会接纳副本。
  if (!enabled_) return;
  // 直接查询和经目录项定位到同一目标的查询共用这个编号键。
  const auto key = ValueCache::Key::inode(inode.id);
  // 零版本表示应答无法用于条件验证，按键删除当前条目而不做新旧比较。
  if (!version) return values_.erase(key);
  // 仅序列化属性部分，底层复制字节后在片锁内比较版本，拒绝以较旧应答覆盖较新副本。
  values_.put(key, version, serde::serialize(static_cast<const InodeData &>(inode)));
}

// 按编号查询未找到目标或批量应答中目标不可见时，撤下对应属性副本。
void StatVersionCache::eraseInode(InodeId id) {
  // 仅移除缓存索引的引用，其他在途查询仍可按各自的应答验证旧句柄。
  if (enabled_) values_.erase(ValueCache::Key::inode(id));
}

// 为不跟随末尾链接的单名查询取出目标编号和目录项版本。
std::optional<StatVersionCache::Entry> StatVersionCache::entry(InodeId parent, std::string_view name) {
  // 容量为零时不提供映射，调用者无法据此选取目标副本。
  if (!enabled_) return std::nullopt;
  // 父目录编号限定名字的作用域，局部句柄在读取编号和版本期间固定同一条目。
  auto copy = values_.get(ValueCache::Key::entry(parent, name));
  // 索引未命中或条目没有值时都拿不到可用的目标编号。
  const auto value = copy ? copy->value() : std::nullopt;
  // 只接受完整的 64 位编号，长度不符时让调用者走不带副本的查询。
  if (!value || value->size() != sizeof(uint64_t)) return std::nullopt;
  // 用本地整数接收写入时保存的原生字节。
  uint64_t id;
  // 按字节复制，避免把条目内可能未对齐的地址当作整数指针解引用。
  std::memcpy(&id, value->data(), sizeof(id));
  // 将同一条目的编号和版本一起交回，调用者还需命中目标 inode 才会同时发送两份版本。
  return Entry{InodeId(id), copy->readVersion()};
}

// 将单个名字到目标编号的映射与服务端给出的目录项版本一起保存。
void StatVersionCache::putEntry(InodeId parent, std::string_view name, InodeId id, uint64_t version) {
  // 禁用时忽略回填，不影响本次查询交付已取得的属性。
  if (!enabled_) return;
  // 与读取端使用相同的父目录和名字构键，目标变更时仍更新同一位置。
  const auto key = ValueCache::Key::entry(parent, name);
  // 无目录项标签时按键撤下映射，目标 inode 的版本由另一条写入路径管理。
  if (!version) return values_.erase(key);
  // 只保留目标编号的原生 64 位表示，属性变化无需重写这份载荷。
  const auto raw = id.u64();
  // 底层在返回前复制栈上编号的字节，按目录项版本决定是否替换现有映射。
  values_.put(key, version, std::string_view(reinterpret_cast<const char *>(&raw), sizeof(raw)));
}

// 单名查询返回未找到时，清除该名字先前指向的目标。
void StatVersionCache::eraseEntry(InodeId parent, std::string_view name) {
  // 用父目录和名字构造目录项键，不连带删除目标的属性副本。
  if (enabled_) values_.erase(ValueCache::Key::entry(parent, name));
}

}  // namespace hf3fs::meta::client
