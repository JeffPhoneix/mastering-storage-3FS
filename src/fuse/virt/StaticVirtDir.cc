#include "fuse/virt/StaticVirtDir.h"

#include "common/utils/StatusCode.h"

namespace hf3fs::fuse {

// 处理直接发给固定目录的属性请求。
CoTryTask<VirtAttrs> StaticVirtDir::getattr(meta::InodeId ino, const meta::UserInfo &ui) {
  // 只有完整编号匹配才可复用目录属性。
  if (ino == self_.id) {
    co_return self_;
  }
  // 未知编号交给基类返回不存在，避免误报目录。
  co_return co_await VirtNode::getattr(ino, ui);
}

// 上层已经选定父目录，这里只解析下一段名称。
CoTryTask<VirtAttrs> StaticVirtDir::lookup(meta::InodeId parent, const std::string &name, const meta::UserInfo &ui) {
  // 按挂载次序扫描固定入口，遇到匹配项立即结束。
  for (const auto &child : children_) {
    // 名称完全相同才向该子节点发起查询。
    if (child.name == name) {
      // 把注册编号和本次用户传给子节点，连同失败状态一起返回。
      co_return co_await child.node->getattr(child.id, ui);
    }
  }
  // 没有匹配名称时由基类返回含名称的未找到错误。
  co_return co_await VirtNode::lookup(parent, name, ui);
}

// 为 READDIRPLUS 的当前页按编号重新取属性，不沿用枚举时的值。
CoTryTask<VirtAttrBatch> StaticVirtDir::getChildrenAttrs(std::span<const meta::InodeId> inos,
                                                         const meta::UserInfo &ui,
                                                         bool) {
  // Registered child ids are permanent, like lookup() above. Attribute
  // synthesis still belongs to each child and must run again for every page.
  // 每个输入预留一个空位，未注册的编号也不会挤掉后续结果。
  VirtAttrBatch batch(inos.size());
  // 逐位置处理本页编号，重复编号分别占位。
  for (size_t i = 0; i < inos.size(); ++i) {
    // 在当前目录的注册表内寻找该编号的服务节点。
    for (const auto &child : children_) {
      // 编号不符就继续扫描，不向无关节点请求属性。
      if (child.id != inos[i]) {
        continue;
      }
      // 使用本次 READDIRPLUS 的用户身份，目录句柄的首读者可能是另一个用户。
      auto attrs = co_await child.node->getattr(child.id, ui);
      // 子节点报告不存在时留下空位，打包时对应的 nodeid 为零。
      if (attrs.hasError() && attrs.error().code() == MetaCode::kNotFound) {
        // 只结束当前编号的搜索，外层继续处理下一项。
        break;
      }
      // 其他错误使整页失败，避免把访问失败伪装成条目消失。
      CO_RETURN_ON_ERROR(attrs);
      // 按原位置移入属性，供上层和快照中的名字配对。
      batch.attrs[i] = std::move(*attrs);
      // 同一位置只采用第一个匹配的注册项。
      break;
    }
  }
  // 交回等长结果，固定入口没有需要撤销的引用。
  co_return std::move(batch);
}

// 按注册顺序构造可跨多次目录读取共享的快照。
CoTryTask<VirtEntries> StaticVirtDir::list(meta::InodeId, const meta::UserInfo &ui) {
  // 快照由目录句柄等持有者共享，最后一个引用释放时销毁。
  auto entries = std::make_shared<std::vector<VirtEntry>>();
  // 已知固定子项总数，预留全部目录项空间。
  entries->reserve(children_.size());
  // 每个注册项贡献一个名字和该用户看到的属性。
  for (const auto &child : children_) {
    // 从子节点取得当前属性，目录不另存属性缓存。
    auto attrs = co_await child.node->getattr(child.id, ui);
    // 首次生成列表时连未找到也会使整次操作失败，不交付部分快照。
    CO_RETURN_ON_ERROR(attrs);
    // 复制注册名并移入属性，让快照独立保存枚举结果。
    entries->push_back(VirtEntry{child.name, std::move(*attrs)});
  }
  // 交给上层尝试安装到目录句柄，竞争失败的快照可直接释放。
  co_return entries;
}

}  // namespace hf3fs::fuse
