#pragma once

#include <cstddef>
#include <map>
#include <string>
#include <string_view>
#include <vector>

namespace hf3fs::fuse {

// A reverse trie lets a lookup stop at the first matching suffix or missing byte.
// 按文件名末尾的字节匹配无写会话配置，FuseClients 在配置更新时持写锁替换整棵树。
class SessionlessSuffixes {
 public:
  // 默认只有未标记的根节点，尚无任何文件名能命中。
  SessionlessSuffixes() = default;

  // 将配置中的后缀编入反向字典树，构造完成后无需保留配置字符串的引用。
  explicit SessionlessSuffixes(const std::vector<std::string> &suffixes) {
    // 每条规则都从根开始，末尾相同的规则共享已有路径。
    for (const auto &suffix : suffixes) {
      // 忽略空规则，避免把不消耗任何字节的根标为匹配终点。
      if (suffix.empty()) continue;
      // 下标零固定指向根，新规则不从上一条规则的终点续接。
      std::size_t node = 0;
      // 从最后一个字节向前建边，查找时按相同顺序消费文件名。
      for (auto byte = suffix.rbegin(); byte != suffix.rend(); ++byte) {
        // 已有边沿用原下标，缺边时用当前节点数作为即将追加的节点下标。
        auto [edge, inserted] = nodes_[node].children.try_emplace(*byte, nodes_.size());
        // 在扩容前取出下标，后续访问无需依赖旧节点中的迭代器。
        node = edge->second;
        // 只有新边才需要追加节点，重复规则不会复制已有路径。
        if (inserted) nodes_.emplace_back();
      }
      // 完整后缀的终点可以同时有子节点，使较短规则与较长规则共存。
      nodes_[node].matches = true;
    }
  }

  // AsyncFuse 在读锁内按原始字节匹配文件名，结果用于创建、登记或重命名时的无会话标记。
  bool matches(std::string_view name) const {
    // 从根开始检查末尾，匹配不要求文件名带扩展名分隔符。
    std::size_t node = 0;
    // 逐字节向文件名开头回溯，不折叠大小写，也不做字符编码转换。
    for (auto byte = name.rbegin(); byte != name.rend(); ++byte) {
      // 只考察与已匹配尾部相接的下一层候选。
      const auto &children = nodes_[node].children;
      // 按当前字节查询已有边，读取路径不会向索引插入节点。
      auto edge = children.find(*byte);
      // 前面没有遇到终点且当前字节无边，所有更长的后缀也无法命中。
      if (edge == children.end()) return false;
      // 沿边进入代表更长尾部的节点。
      node = edge->second;
      // 命中任意完整规则即可返回，无需继续寻找最长后缀。
      if (nodes_[node].matches) return true;
    }
    // 空名称或耗尽名称仍只匹配到部分规则时均返回未命中。
    return false;
  }

 private:
  // 每个节点表示从根走到此处已经匹配的文件名尾部。
  struct Node {
    // 键为再往前的一个字节，值为子节点在节点数组中的下标。
    std::map<char, std::size_t> children;
    // 仅当此处结束一条完整规则时置真，普通中间节点不能单独命中。
    bool matches = false;
  };
  // 数组初始含一个根节点，节点间以稳定下标连接，扩容后仍可定位。
  std::vector<Node> nodes_{1};
};

}  // namespace hf3fs::fuse
