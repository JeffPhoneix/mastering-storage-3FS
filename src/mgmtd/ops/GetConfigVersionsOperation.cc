#include "GetConfigVersionsOperation.h"

#include "common/utils/StringUtils.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
// 汇总主节点已发布的配置版本，供列表命令与节点上报的版本比较。
CoTryTask<GetConfigVersionsRsp> GetConfigVersionsOperation::handle(MgmtdState &state) {
  // 先核对集群，失败时不返回本集群的版本摘要。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));

  // 把全表读取放在主节点资格检查之后，避免从旧主残留的数据生成结果。
  auto handler = [&]() -> CoTryTask<GetConfigVersionsRsp> {
    // 持有一次原子加载的快照，遍历中并发发布的版本留到下次查询可见。
    auto dataPtr = state.loadData();
    // 这里汇总各类型可供下发的版本，节点实际采用的版本要从各自的上报记录中取。
    RHStringHashMap<flat::ConfigVersion> versions;
    // 外层每项是一种节点类型及其按版本升序排列的配置历史。
    for (const auto &[k, vm] : dataPtr->configMap) {
      // 将类型转换成客户端用于查表的字符串键。
      auto key = hf3fs::toString(k);
      // onNewLease 已为每种类型预置零版，没有发布过配置也应返回零，空表会触发致命日志。
      XLOGF_IF(FATAL, vm.empty(), "Config version map empty! key: {}", key);
      // 从有序表末端直接取得最大版本，无需扫描历史内容。
      auto vit = vm.rbegin();
      // 只复制版本键，避免把各版配置正文带入响应。
      versions[key] = vit->first;
    }
    // 把汇总表移交给响应，客户端从 versions 字段取走结果。
    co_return GetConfigVersionsRsp::create(std::move(versions));
  };
  // 本机不是可信主节点时跳过遍历并传播主节点提示或无提示的 kNotPrimary。
  co_return co_await doAsPrimary(state, std::move(handler));
}

}  // namespace hf3fs::mgmtd
