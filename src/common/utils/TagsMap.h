#pragma once

#include <algorithm>
#include <iterator>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/utils/TypeTraits.h"

namespace hf3fs {

/// TagsMap — a flat, cache-friendly replacement for `std::map<std::string, std::string>` used for
/// the small user-attribute sets carried on each object (e.g. kvcache blob metadata).
///
/// Storage is a plain `std::vector<std::pair<...>>` (insertion-ordered, contiguous, no per-element
/// node allocation), so building/deserializing and scanning a handful of tags is much cheaper than
/// building and probing a red-black tree. Lookup is a linear scan by design — it is only intended
/// for tiny tag sets.
///
/// It keeps std::map-like semantics: keys are unique, `emplace`/`insert` ignore duplicates, and the
/// usual lookup API (find/at/contains/operator[]) is provided. The underlying `items` vector is
/// PUBLIC so callers that only need to look up a few known keys can do a single linear scan over
/// contiguous memory instead of repeated method calls.
///
/// # Unique-key contract
/// This type performs **no validation of its own** — it is a thin wrapper that only *states* the
/// invariant "the contained (key, value) pairs have unique keys". The guarantee always lives on the
/// producer side:
///   - methods that insert one pair at a time (`emplace`/`insert`) enforce it (dedup, keep first);
///   - constructing from a whole `std::vector<value_type>` copies/moves the pairs in **without**
///     checking or deduplicating — that is the "unsafe" trust boundary, and callers using it MUST
///     already hold a normalized list with unique keys (e.g. the tags of a kvcache-lib WriteRequest,
///     or tags deserialized from on-disk data that was always a unique-keyed map).
///
/// NOTE: unlike std::map, TagsMap is vector-backed, so insertion (`emplace`/`insert`/`operator[]` on
/// a missing key) can reallocate and invalidate existing references and iterators — do not hold them
/// across an insertion.
///
/// Serde note: the type satisfies both the generic `Container` concept and `hf3fs::is_map_v`
/// (specialized at the bottom of this header), so binary serialization goes through the exact same
/// path as std::map (identical on-disk format, so previously written data keeps round-tripping)
/// while readable (JSON/TOML) serialization emits a key->value table. Serialized bytes are NOT
/// canonical: std::map always emits ascending order, whereas TagsMap emits insertion order, so
/// byte-for-byte identity with a std::map only holds when the tags happened to be inserted already
/// sorted. Do not compare or deduplicate content by its serialized bytes.
// 用连续键值对保存少量用户属性，整批接收时由写入方保证键唯一。
class TagsMap {
 public:
  // 标签名持有自身字符，查询时才借用字符串视图。
  using key_type = std::string;
  // 标签值同样拥有存储，空字符串也是合法的已存在值。
  using mapped_type = std::string;
  // 键和值相邻存放，通用反序列化按这两个成员分别读入。
  using value_type = std::pair<key_type, mapped_type>;
  // 元素个数与底层向量使用相同的无符号类型。
  using size_type = std::vector<value_type>::size_type;
  // 迭代器距离沿用向量的有符号差值类型。
  using difference_type = std::vector<value_type>::difference_type;
  // 可写遍历直接访问键值对，修改键时须自行维持唯一性。
  using iterator = std::vector<value_type>::iterator;
  // 只读遍历可查看标签而不复制其中的字符串。
  using const_iterator = std::vector<value_type>::const_iterator;
  // 从最后追加的标签开始反向访问可写元素。
  using reverse_iterator = std::vector<value_type>::reverse_iterator;
  // 二进制写出时通过只读反向迭代器访问原对象。
  using const_reverse_iterator = std::vector<value_type>::const_reverse_iterator;

  /// Flat backing storage, exposed to allow cache-friendly linear scans over the tags.
  // 缓存库返回元数据时可整体移出此向量，扩容可能使旧引用失效。
  std::vector<value_type> items;

  // 默认元数据没有用户属性，可直接作为反序列化目标。
  TagsMap() = default;

  /// Construct from an existing flat vector of (key, value) pairs. The vector is moved in when
  /// passed as an rvalue and copied when passed as an lvalue — so passing an lvalue (as the kvcache
  /// write path does) leaves the caller's vector intact. No validation/dedup happens here: the
  /// caller must guarantee unique keys (unique-key contract above).
  // 按值接收已去重的标签，缓存写请求传入左值时保留原请求内容。
  explicit TagsMap(std::vector<value_type> items)
      // 将参数持有的整段存储转入对象，跳过逐项查重。
      : items(std::move(items)) {}

  // 用一批已保证键唯一的标签替换现有内容。
  TagsMap &operator=(std::vector<value_type> init) {
    // 整体移入新序列，旧标签及其引用不再可用。
    items = std::move(init);
    // 返回当前对象以支持连续赋值。
    return *this;
  }

  // ---- container basics (range-for / serde Container handling) ----
  // 从最早插入的标签开始，允许就地修改属性值。
  iterator begin() { return items.begin(); }
  // 只读遍历保持插入顺序，供可读格式按键值输出。
  const_iterator begin() const { return items.begin(); }
  // 未命中查询返回这个尾后位置，调用方不能解引用它。
  iterator end() { return items.end(); }
  // 只读查找使用同一向量的尾后位置判断缺失。
  const_iterator end() const { return items.end(); }
  // 即使对象可写也能显式取得只读起点。
  const_iterator cbegin() const { return items.cbegin(); }
  // 与只读起点配对，限定本次正向扫描范围。
  const_iterator cend() const { return items.cend(); }
  // rbegin/rend are required by serde's generic-Container binary write path (Serde.h), which emits
  // containers in reverse to match std::map's descending iteration order — keep them, removing them
  // would flip the on-disk byte order.
  // 从最新插入项开始逆向遍历，空表直接到达反向终点。
  reverse_iterator rbegin() { return items.rbegin(); }
  // 二进制序列化从末项开始逐对往缓冲区前端写，读端仍按插入顺序取到标签。
  const_reverse_iterator rbegin() const { return items.rbegin(); }
  // 标记反向遍历已经越过首个标签。
  reverse_iterator rend() { return items.rend(); }
  // 序列化循环到这里停止，避免访问首项之前的位置。
  const_reverse_iterator rend() const { return items.rend(); }

  // 序列化记录的是键值对数，无需另计每个字符串。
  size_type size() const { return items.size(); }
  // 暴露底层向量可容纳的理论元素上限。
  size_type max_size() const { return items.max_size(); }
  // 只判断标签数，含有空值的标签仍算一项。
  bool empty() const { return items.empty(); }
  // 二进制读入项数失败时旧表仍在，读到项数后才清空，后续失败可能留下部分新标签。
  void clear() { items.clear(); }
  // 按预计键值对数预留空间，不提前创建标签。
  void reserve(size_type n) { items.reserve(n); }

  // ---- lookups (linear scan) ----
  // 在原向量中定位可写元素，查找期间只借用查询键。
  iterator find(std::string_view key) {
    // 按插入顺序比较键名，首个相等项即命中，否则返回尾后位置。
    return std::find_if(items.begin(), items.end(), [&](const value_type &p) { return p.first == key; });
  }
  // 对只读表提供相同的线性查找语义。
  const_iterator find(std::string_view key) const {
    // 使用常量迭代器扫描，调用方不能通过结果修改标签。
    return std::find_if(items.begin(), items.end(), [&](const value_type &p) { return p.first == key; });
  }

  // 以是否找到键判断存在性，避免把空值误判为缺失。
  bool contains(std::string_view key) const { return find(key) != end(); }

  // 要求键已存在，成功时允许调用方修改原值。
  mapped_type &at(std::string_view key) {
    // 先定位键值对，查找本身不会插入新项。
    auto it = find(key);
    // 到达末尾说明不能返回有效的值引用。
    if (it == end()) {
      // 沿用容器的越界异常约定，缺键不会自动创建标签。
      throw std::out_of_range("TagsMap::at: key not found");
    }
    // 返回向量内的值引用，后续扩容可能使其失效。
    return it->second;
  }
  // 在只读元数据上按键取值，仍要求该键存在。
  const mapped_type &at(std::string_view key) const {
    // 通过只读重载取得原始键值对的位置。
    auto it = find(key);
    // 未命中时不能用空字符串代替真实属性值。
    if (it == end()) {
      // 只读访问也以越界异常报告键不存在。
      throw std::out_of_range("TagsMap::at: key not found");
    }
    // 借用命中项的值，引用寿命受原容器约束。
    return it->second;
  }

  // 为赋值提供可写引用，只有缺键时才创建空值。
  mapped_type &operator[](std::string_view key) {
    // 在可能扩容之前先检查已有属性。
    auto it = find(key);
    // 已有键无需追加，保持原来的位置和内容。
    if (it != end()) {
      // 将原值直接交给调用方读取或覆盖。
      return it->second;
    }
    // 复制视图中的键名并追加空字符串，避免持有调用方的临时存储。
    items.emplace_back(std::string(key), std::string());
    // 从追加后的向量重新取得末项的值引用。
    return items.back().second;
  }

  // ---- mutation (unique keys, keep the first value on duplicates, like std::map) ----
  // 逐项插入时保留同名标签的首个值，布尔结果表示本次是否新增。
  std::pair<iterator, bool> emplace(key_type key, mapped_type value) {
    // 在移动参数前用完整键名扫描已有项。
    auto it = find(key);
    // 相同键即视为重复，无需再比较两个值。
    if (it != end()) {
      // 交回已有位置并报告未插入，原值不受影响。
      return {it, false};
    }
    // 新键和值移入尾部，维持首次插入顺序。
    items.emplace_back(std::move(key), std::move(value));
    // 扩容后重新从末尾定位新元素，不能复用旧迭代器。
    return {std::prev(items.end()), true};
  }

  // 从调用方仍要保留的键值对复制插入。
  std::pair<iterator, bool> insert(const value_type &value) {
    // 只用第一成员查重，值不影响键的唯一性。
    auto it = find(value.first);
    // 命中时直接复用原项，避免复制两段字符串。
    if (it != end()) {
      // 返回已有迭代器，调用方可据假值识别重复。
      return {it, false};
    }
    // 确认缺键后才复制整对内容。
    items.push_back(value);
    // 尾后位置回退一项即为本次新增的标签。
    return {std::prev(items.end()), true};
  }
  // 接收可转移的键值对，反序列化可直接交出临时对象。
  std::pair<iterator, bool> insert(value_type &&value) {
    // 先读取键名再决定是否移动，避免以移走后的键查询。
    auto it = find(value.first);
    // 发现重复时不消费传入的右值。
    if (it != end()) {
      // 维持首次写入的值，告知调用方此次没有追加。
      return {it, false};
    }
    // 新键才把整对字符串的所有权转入向量。
    items.push_back(std::move(value));
    // 返回移动后存储的位置及成功标记。
    return {std::prev(items.end()), true};
  }
  // Hint-taking overloads for std::inserter (serde deserialization). The hint is ignored; lookups
  // are linear scans anyway.
  // 忽略位置提示，复制插入后只返回插入迭代器需要的位置。
  iterator insert(const_iterator, const value_type &value) { return insert(value).first; }
  // 二进制读端解完一整对才插入，重复键仍消耗一项输入，表中只保留首值。
  iterator insert(const_iterator, value_type &&value) { return insert(std::move(value)).first; }

  /// Map-like equality: same keys with the same values, regardless of insertion order.
  // 键唯一时只比较映射内容，插入顺序不同的两张表可以相等，序列化字节却可能不同。
  bool operator==(const TagsMap &o) const {
    // 键数不同就不可能包含完全相同的映射。
    if (items.size() != o.items.size()) {
      // 提前结束，省去随后逐项的线性查找。
      return false;
    }
    // 遍历左表的每一项，按键在右表定位对应值。
    for (const auto &p : items) {
      // 每轮从右表起点扫描，因而只适合少量标签。
      auto it = o.find(p.first);
      // 缺键时短路以免解引用尾后位置，命中后才比较值。
      if (it == o.end() || it->second != p.second) {
        // 任一键缺失或值不同都足以判定两表不等。
        return false;
      }
    }
    // 键数一致且逐项匹配，在唯一键约束下无需反向再查。
    return true;
  }
  // 复用内容相等判断，避免引入按底层向量顺序比较的语义。
  bool operator!=(const TagsMap &o) const { return !(*this == o); }
};

// Register TagsMap with the map trait so serde treats it like std::map (readable key->value tables)
// while the generic `Container` handling keeps its binary format identical to std::map.
// 将可读格式引向键值表分支，二进制仍优先走通用容器分支。
template <>
inline constexpr bool is_map_v<TagsMap> = true;

}  // namespace hf3fs
