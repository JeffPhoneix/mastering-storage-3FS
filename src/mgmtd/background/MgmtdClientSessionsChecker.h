#pragma once

#include "common/utils/Coroutine.h"

namespace hf3fs::mgmtd {
// 会话表与续期请求共用同一服务状态。
struct MgmtdState;
// 主节点周期性回收超过会话有效期的内存会话。
class MgmtdClientSessionsChecker {
 public:
  // 借用由操作入口持有的状态，构造时不扫描会话。
  explicit MgmtdClientSessionsChecker(MgmtdState &state);

  // 仅在入口确认本机为主，逐片复查并删除超时会话，不同时锁住整张表。
  CoTask<void> check();

 private:
  // 提供动态超时配置和按客户端标识分片的会话表。
  MgmtdState &state_;
};
}  // namespace hf3fs::mgmtd
