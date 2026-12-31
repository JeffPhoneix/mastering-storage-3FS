#pragma once

#include "WithTimestamp.h"
#include "fbs/mgmtd/ClientSession.h"

namespace hf3fs::mgmtd {
// 每个客户端在所属分片中保存一份会话，查询只复制其中的协议对象。
class ClientSession : public WithTimestamp<flat::ClientSession> {
 public:
  // 复用单调时间包装器，让清理任务不依赖协议里的 lastExtend。
  using Base = WithTimestamp<flat::ClientSession>;
  // 沿用基类构造方式，分片首次按键插入时自动记下创建时间。
  using Base::Base;

  // 首次插入只填协议记录，版本仍为零，后续续期须版本更大且会话身份字段一致才会写入新版本。
  flat::ClientSessionVersion clientSessionVersion{0};
};
}  // namespace hf3fs::mgmtd
