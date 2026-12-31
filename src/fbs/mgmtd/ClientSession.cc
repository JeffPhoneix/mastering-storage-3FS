#include "ClientSession.h"

#include "Rpc.h"

namespace hf3fs::flat {
// 主节点在分片写锁下首次插入时只给包装类的 base 赋值，续期序号仍为零。
ClientSession::ClientSession(const mgmtd::ExtendClientSessionReq &req, UtcTime now)
    // 沿用分片查找使用的客户端标识，查询响应也携带这个键。
    : clientId(req.clientId),
      // 记录请求端已知的配置版本，本次响应可能另带更新版本。
      configVersion(req.configVersion),
      // 以管理端构造记录的时刻为起点，后续续期保留此值。
      start(now),
      // 首次建立也算一次续期，两个时间共用同一次取样。
      lastExtend(now),
      // 复制通用标签的查询键，标签本身由管理端另查。
      universalId(req.data.universalId),
      // 保留客户端自报描述，同一会话再次上报时须一致。
      description(req.data.description),
      // 复制服务与端点列表，使请求释放后仍能查询和比对。
      serviceGroups(req.data.serviceGroups),
      // 续期按 ReleaseVersion 的判等规则核对首报版本。
      releaseVersion(req.data.releaseVersion),
      // 保存本次上报的配置状态，后续有效续期可以刷新它。
      configStatus(req.configStatus),
      // 保留服务端已校验的客户端类别，后续不能借同一标识切换类别。
      type(req.type),
      // 同一客户端标识下，续期请求携带的实例创建时刻若与首报不同就会被拒绝。
      clientStart(req.clientStart) {}
}  // namespace hf3fs::flat
