#include "ExtendClientSessionOperation.h"

#include "common/utils/StringUtils.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
// 接收客户端首次登记或后续续期，将会话写入主节点内存分片。
CoTryTask<ExtendClientSessionRsp> ExtendClientSessionOperation::handle(MgmtdState &state) {
  // 集群不匹配时直接返回，避免在错误集群建立同名会话。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));

  // 复用请求中的字符串作为分片选择和片内查找的键。
  const auto &clientId = req.clientId;
  // 借用客户端身份资料，稍后逐项与首报内容核对。
  const auto &sessionData = req.data;

  // 无论是否开启严格 UUID 检查，都不允许空标识。
  if (clientId.empty()) {
    // 空标识在进入主节点处理前即判为参数错误。
    CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "Empty clientId");
  }

  // 尝试按十六进制 UUID 解析，失败时先记录原始请求。
  if (auto uuidRes = Uuid::fromHexString(clientId); uuidRes.hasError()) {
    XLOG_OP_ERR(*this, "ClientId not valid hex uuid. req: {}", serde::toJsonString(req));
    // 只有开启严格模式才拒绝非空但格式不合法的客户端标识。
    if (state.config_.only_accept_client_uuid()) {
      // 严格模式下直接返回，现有会话的续期时间不受影响。
      co_return makeError(StatusCode::kInvalidArg, "ClientId not valid hex uuid");
    }
  }

  // 通过主租约检查后准备下发数据，再串行修改对应会话。
  auto handler = [&]() -> CoTryTask<ExtendClientSessionRsp> {
    // 服务端没有更新版本时让可选配置保持为空。
    std::optional<flat::ConfigInfo> config;
    // 若通用标识未绑定标签，响应沿用空列表。
    std::vector<flat::TagPair> tags;
    // 客户端类型既决定配置表，也属于会话创建后不可变的资料。
    auto nodeType = req.type;

    // 只有 CLIENT、FUSE、KVCACHE 和 VECACHE 通过会话续期上报。
    if (!flat::isClientSessionType(nodeType)) {
      // 拒绝其他角色，避免把服务节点记入客户端存活列表。
      CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "Invalid node type: {}", toStringView(nodeType));
    }

    {
      // 从同一份快照取配置和标签，退出本段后再等待会话写锁。
      auto dataPtr = state.loadData();
      // 类型无配置、配置表为空或客户端版本超前时都不续期。
      CO_RETURN_ON_ERROR(dataPtr->checkConfigVersion(*this, nodeType, req.configVersion));
      // 请求版本落后时取最新配置，同版则无需下发内容。
      config = dataPtr->getConfig(nodeType, req.configVersion, /*latest=*/true);
      // 标签以客户端提供的通用标识查找，允许多个会话共享。
      if (dataPtr->universalTagsMap.contains(sessionData.universalId)) {
        // 复制命中的标签，释放数据快照后仍能随应答返回。
        tags = dataPtr->universalTagsMap.at(sessionData.universalId);
      }
    }

    {
      // 按客户端标识哈希独占一个分片，把查找、版本检查和续期置于同一临界区。
      auto clientSessionMap = co_await state.clientSessionMap_.coLock<"ExtendClientSession">(clientId);
      // 对受锁保护的映射就地操作，避免修改临时副本。
      auto &sessionMap = *clientSessionMap;
      // 超时删除或新主任期装载清表后，下一次续期会重新建立会话。
      auto it = sessionMap.find(clientId);
      // 当前没有同名会话时直接登记，无需比较旧身份或旧版本。
      if (it == sessionMap.end()) {
        // 首报用服务端 UTC 初始化 start 和 lastExtend，分片条目另以单调时钟开始计时。
        // 这里只赋给 base，外层序号仍为零，因此默认序号 1 的首报重发一次也能通过判旧。
        sessionMap[clientId].base() = flat::ClientSession(req);
      } else {
        // 包装对象保存服务端续期序号和用于超时判定的单调时间。
        auto &cur = it->second;
        // 基础资料保存首报身份和查询端可见的配置、时间字段。
        auto &base = cur.base();
        // 与服务端已保存的序号比较，相等也拒绝，且优先于下方的身份检查。
        if (cur.clientSessionVersion >= req.clientSessionVersion) {
          XLOG_OP_ERR(*this,
                      "ClientSessoin version stale. clientId:{} client:{} server:{}",
                      clientId,
                      req.clientSessionVersion,
                      cur.clientSessionVersion);

          // MgmtdClient 按 uint32_t 解析这个 64 位序号，解析失败则递增本地值，本轮不立即补发。
          co_return makeError(MgmtdCode::kClientSessionVersionStale, std::to_string(cur.clientSessionVersion));
        }
        // 按固定顺序找出首个与初始资料不符的字段，全部通过后才能改写会话。
        auto unexpectedChange = [&]() -> String {
          // 禁止沿用同一客户端标识改绑通用标签来源。
          if (base.universalId != sessionData.universalId) {
            // 返回原通用标识和本次上报值，便于定位身份冲突。
            return fmt::format("Expected universalId: {}. UniversalId in request: {}",
                               base.universalId,
                               sessionData.universalId);
          }
          // 续期不能覆盖首次登记的客户端描述。
          if (base.description != sessionData.description) {
            // 用原描述和请求描述说明不一致的原因。
            return fmt::format("Expected description: {}. Description in request: {}",
                               base.description,
                               sessionData.description);
          }
          // 服务组列表必须与原会话相符，不能通过续期替换服务地址。
          if (base.serviceGroups != sessionData.serviceGroups) {
            // 此处比较的是服务组，但下方诊断的请求侧实际序列化了描述字段。
            return fmt::format("Expected serviceGroups: {}. ServiceGroups in request: {}",
                               serde::toJsonString(base.serviceGroups),
                               serde::toJsonString(sessionData.description));
          }
          // 同一会话不接受不同的软件发布版本。
          if (base.releaseVersion != sessionData.releaseVersion) {
            // 错误详情中并列两次上报的软件版本。
            return fmt::format("Expected releaseVersion: {}. ReleaseVersion in request: {}",
                               base.releaseVersion,
                               sessionData.releaseVersion);
          }
          // 不允许切换客户端类型后继续使用原会话。
          if (base.type != nodeType) {
            // 将枚举转换为角色名称，标明类型冲突的双方。
            return fmt::format("Expected type: {}. Type in request: {}",
                               toStringView(base.type),
                               toStringView(nodeType));
          }
          // 客户端启动时刻改变会被视为不匹配，即使其他资料相同。
          if (base.clientStart != req.clientStart) {
            // 格式化两次启动时间，区分客户端重启和普通续期。
            return fmt::format("Expected clientStart: {}. Type in request: {}",
                               base.clientStart.YmdHMS(),
                               req.clientStart.YmdHMS());
          }
          // 空字符串表示所有固定资料均与原会话一致。
          return "";
        }();

        // 只要存在一项差异就拒绝整次续期。
        if (!unexpectedChange.empty()) {
          // 报错发生在写序号和刷新时间之前，退出时释放分片锁。
          CO_RETURN_AND_LOG_OP_ERR(*this, MgmtdCode::kExtendClientSessionMismatch, "{}", unexpectedChange);
        }
        // 记录本次通过校验的序号，供同片后续请求判旧。
        cur.clientSessionVersion = req.clientSessionVersion;
        // 保存客户端实际报告的配置版本，下发新配置并不代表客户端已采用。
        cur.base().configVersion = req.configVersion;
        // 同步客户端报告的配置状态，供完整会话查询读取。
        cur.base().configStatus = req.configStatus;
        // 用服务端 UTC 时间更新对外可见的最近续期时刻。
        cur.base().lastExtend = UtcClock::now();
        // 重置单调计时，后台清理在独占分片后会复查此时间再删除。
        cur.updateTs();
      }
    }
    // 解锁后返回配置和标签，MgmtdClient 的续期操作只处理配置，未读取响应里的标签。
    co_return ExtendClientSessionRsp::create(std::move(config), std::move(tags));
  };
  // 仅可信主节点执行续期，主租约不满足时原样返回非主错误。
  co_return co_await doAsPrimary(state, std::move(handler));
}
}  // namespace hf3fs::mgmtd
