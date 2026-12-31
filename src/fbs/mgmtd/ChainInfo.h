#pragma once

#include "ChainTargetInfo.h"

namespace hf3fs::flat {
// 管理服务把一条复制链的当前配置写入存储，再通过路由快照分发给客户端。
struct ChainInfo : public serde::SerdeHelper<ChainInfo> {
  // 链表中的多个位置可以指向同一个链号，查找成员时以此为键。
  SERDE_STRUCT_FIELD(chainId, ChainId(0));
  // 建链从版本一开始，管理服务重排成员或改变公开状态时推进该链的版本。
  SERDE_STRUCT_FIELD(chainVersion, ChainVersion(0));
  // 按复制顺序保留全部成员，存储客户端选取服务目标时遇到首个非 SERVING 成员就停止遍历。
  SERDE_STRUCT_FIELD(targets, std::vector<ChainTargetInfo>{});
  // 单独设置偏好不改实际顺序，也不推进链版本或路由版本。
  // 后台允许调序且重算后的链尾为 SERVING 时，才按非空偏好尝试调整首个错位的成员。
  SERDE_STRUCT_FIELD(preferredTargetOrder, std::vector<TargetId>{});

  // 比较整条链的配置，仅链号和版本相同还不足以判等。
  bool operator==(const ChainInfo &other) const;
};
}  // namespace hf3fs::flat
