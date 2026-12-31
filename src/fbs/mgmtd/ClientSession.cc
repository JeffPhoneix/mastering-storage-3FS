#include "ClientSession.h"

#include "Rpc.h"

namespace hf3fs::flat {
// 主节点在持有会话分片写锁且查无此客户端时，用首个续期请求建立可查询的快照。
ClientSession::ClientSession(const mgmtd::ExtendClientSessionReq &req, UtcTime now)
    // 沿用分片查找使用的客户端标识，查询响应也携带这个键。
    : clientId(req.clientId),
      // 记录请求端已知的配置版本，本次响应可能另带更新版本。
      configVersion(req.configVersion),
      // 以管理端接收会话的时间作为起点，后续续期保留此值。
      start(now),
      // 首次建立也算一次续期，两个时间共用同一次取样。
      lastExtend(now),
      // 复制通用标签的查询键，标签本身由管理端另查。
      universalId(req.data.universalId),
      // 保留客户端自报描述，同一会话再次上报时须一致。
      description(req.data.description),
      // 复制服务与端点列表，使请求释放后仍能查询和比对。
      serviceGroups(req.data.serviceGroups),
      // 固定本次会话的程序版本，续期时换版本会触发不匹配。
      releaseVersion(req.data.releaseVersion),
      // 保存本次上报的配置状态，后续有效续期可以刷新它。
      configStatus(req.configStatus),
      // 保留服务端已校验的客户端类别，后续不能借同一标识切换类别。
      type(req.type),
      // 单独保留客户端给出的启动时间，供续期核对进程身份。
      clientStart(req.clientStart) {}
}  // namespace hf3fs::flat
