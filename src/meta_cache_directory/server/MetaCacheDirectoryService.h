#pragma once

#include <functional>
#include <memory>
#include <unordered_map>
#include <utility>

#include "common/serde/CallContext.h"
#include "meta_cache_directory/common/SerdeService.h"
#include "meta_cache_directory/server/DirectoryShard.h"
#include "meta_cache_directory/server/ReadSessionStore.h"

namespace hf3fs::meta_cache_directory::server {

// Routes the directory RPCs to the locally hosted shards. A node hosts several
// shards, so every request is dispatched by its `shard` field. The service keeps
// each shard's table and state machine alive until sockets have drained.
// 接收序列化目录请求，按项定位本机分片并保留每项独立的执行结果。
class MetaCacheDirectoryService : public serde::ServiceWrapper<MetaCacheDirectoryService, MetaCacheDirectorySerde> {
 public:
  // 键为逻辑分片号，多个键可通过共享指针指向同一张物理表。
  using ShardMap = std::unordered_map<uint32_t, std::shared_ptr<DirectoryShard>>;

  // 缺少健康回调时探测只核对本机身份，缺少会话存储时上报和查询逐项返回未实现。
  explicit MetaCacheDirectoryService(ShardMap shards,
                                     std::function<Result<Void>()> healthCheck = {},
                                     std::shared_ptr<ReadSessionStore> readSessions = {})
      // 服务持有表引用，使请求处理期间底层注册内存保持有效。
      : shards_(std::move(shards)),
        // 保存延迟执行的探测函数，普通写入登记不需要调用它。
        healthCheck_(std::move(healthCheck)),
        // 与后台清扫任务共用同一批会话数据。
        readSessions_(std::move(readSessions)) {}

  // Read-session RPCs go to a dedicated coroutines pool, away from begin/finish.
  // 网络组在分派前用服务号和方法号决定是否转入专用池。
  static bool usesReadSessionPool(uint16_t serviceId, uint16_t methodId) {
    // 用协议生成的常量识别方法，避免依赖方法排列顺序。
    using Serde = MetaCacheDirectorySerde<>;
    // 限定服务号，防止其他服务使用相同方法号时误入会话池。
    return serviceId == Serde::kServiceID &&
           (methodId == Serde::reportReadSessionsMethodId || methodId == Serde::queryReadSessionsMethodId);
  }

  // Batch items are independent: each shard reports its own result, so partial
  // batches succeed. Empty batches fail the whole call.
  // 为同一节点上的多个写入登记逐项返回锁定结果。
  CoTryTask<BeginRsp> begin(serde::CallContext &, const BeginReq &request) {
    // 空批次没有可对应的结果位置，直接以整次调用失败应答。
    CO_RETURN_ON_ERROR(checkBatch(request.items.size()));
    BeginRsp response;
    // 每个输入项恰好对应一个结果，便于客户端按原位置拆回各事务分片。
    response.results.reserve(request.items.size());
    // 按请求顺序登记，前面已发布的锁不会因后项失败而回滚。
    for (const auto &item : request.items) {
      // 先按逻辑编号找表，不能单凭可能共用的实例标识选表。
      auto shard = find(item.shard);
      // 未在本机托管只影响当前项。
      if (!shard) {
        // 在原位置保留路由错误，供写入方判断整笔事务能否继续。
        response.results.emplace_back(makeError(shard.error()));
        // 跳过本项登记，继续尝试其余分片。
        continue;
      }
      // 把实例、尝试身份、桶集和恢复依据一起交给表，成功时桶已发布锁定标记。
      response.results.emplace_back(
          (*shard)->begin(item.shard, item.instanceId, item.attempt, item.buckets, item.commitFence));
    }
    // 任一项失败都会使 Writer 放弃本次准备，并尝试关闭所有可能已发出的登记。
    co_return response;
  }

  // 按分片结束写入尝试，同一批可含不同事务的完成通知。
  CoTryTask<FinishRsp> finish(serde::CallContext &, const FinishReq &request) {
    // 在修改任何桶前拒绝无完成项的请求。
    CO_RETURN_ON_ERROR(checkBatch(request.items.size()));
    FinishRsp response;
    // 预留与请求等长的应答，重复完成也占一个位置。
    response.results.reserve(request.items.size());
    // 每次只释放该项对应的登记，其他分片独立完成。
    for (const auto &item : request.items) {
      // 根据完成项中的分片号定位可能仍持有登记的物理表。
      auto shard = find(item.shard);
      // 本地没有目标表时无法直接清除该登记。
      if (!shard) {
        // 将拒绝状态放回对应槽位，写入端可统计遗留项。
        response.results.emplace_back(makeError(shard.error()));
        // 继续释放同批中仍能定位的登记。
        continue;
      }
      // 空上界表示放弃或确定未提交，结果未知时 Writer 不发 finish，留给后台扫描。
      response.results.emplace_back((*shard)->finish(item.instanceId, item.shard, item.attempt, item.upperBound));
    }
    // Writer 统计失败项后结束前台清理，不重发 finish，也不据此更改业务提交结果。
    co_return response;
  }

  // Readonly liveness check: the controller checks every shard a node hosts in
  // one call and receives one result per item.
  // 控制器按节点批量检查分片身份及近期控制库可达性。
  CoTryTask<ProbeBatchRsp> probeBatch(serde::CallContext &, const ProbeBatchReq &request) {
    // 没有目标分片时直接拒绝，避免空应答被当作健康。
    CO_RETURN_ON_ERROR(checkBatch(request.items.size()));
    ProbeBatchRsp response;
    // All valid shard items share one server-wide FDB health snapshot.
    // 每批只取一次健康快照，未注入回调时仅检查分片身份。
    const auto health = healthCheck_ ? healthCheck_() : Result<Void>(Void{});
    response.results.reserve(request.items.size());
    // 按控制器传入的顺序保留每片的探测结论。
    for (const auto &item : request.items) {
      // 路由检查先于实例和节点健康错误的选择。
      auto shard = find(item.shard);
      // 对不在本机的分片保留独立拒绝原因。
      if (!shard) {
        // 直接写入路由错误，不用节点健康状态覆盖。
        response.results.emplace_back(makeError(shard.error()));
        // 无表可查时跳过实例比对。
        continue;
      }
      // 对照表中当前的分片实例，识别仍指向旧实例的探测。
      auto checked = (*shard)->checkInstance(item.shard, item.instanceId);
      // Keep begin/finish reachable while the controller confirms sustained
      // failure and executes DRAIN -> BYPASS. In particular, refusing finish
      // here would prevent an overloaded directory from recovering.
      // 仅当实例匹配时才用节点级故障替换成功结果。
      if (checked && !health) checked = makeError(health.error());
      // 控制器只采纳描述符仍匹配的结果，连续失败达到阈值才发起排空，成功则清除失败起点。
      response.results.emplace_back(std::move(checked));
    }
    // 这里只反馈观测，后续是否排空由控制器决定。
    co_return response;
  }

  // Read sessions are accepted only for the instance this process serves; a
  // refused item makes Meta retry after refreshing its control records.
  // 接收元数据服务上报的读会话，按项记录受保护的索引节点。
  CoTryTask<ReportReadSessionsRsp> reportReadSessions(serde::CallContext &, const ReportReadSessionsReq &request) {
    // 选择记录操作，由公共路径提供统一接收时间和实例检查。
    co_return serveReadSessions<ReportReadSessionsRsp>(request, &ReadSessionStore::report);
  }

  // 为回收判断查询各索引节点是否仍受读会话保护。
  CoTryTask<QueryReadSessionsRsp> queryReadSessions(serde::CallContext &, const QueryReadSessionsReq &request) {
    // 选择查询操作，新实例收集期不足时保留未就绪错误。
    co_return serveReadSessions<QueryReadSessionsRsp>(request, &ReadSessionStore::query);
  }

 private:
  // 两种会话方法共享批次校验，具体返回值由存储成员函数决定。
  template <typename Rsp, typename Req, typename Op>
  Result<Rsp> serveReadSessions(const Req &request, Op op) const {
    // 空批次在调用任何存储操作前失败。
    RETURN_ON_ERROR(checkBatch(request.items.size()));
    Rsp response;
    // 为每个分片项保留一份独立的回复或错误。
    response.results.reserve(request.items.size());
    // 整批使用同一启动时钟采样，避免依次处理引入不同的过期基准。
    const auto now = BootClock::now();
    // 每项可携带多枚索引节点编号，归属由存储层复核。
    for (const auto &item : request.items) {
      // 先确认会话功能已启用且请求指向本机现有实例。
      auto checked = checkReadSessionInstance(item);
      // 检查失败时本项不进入会话表。
      if (!checked) {
        // 原样保留功能缺失、路由或实例错误。
        response.results.emplace_back(makeError(checked.error()));
        // 后续分片仍可上报或查询。
        continue;
      }
      // 身份检查后可能换代，存储层若发现传入实例与上次观测不同，就从本批采样时刻重计收集期。
      response.results.emplace_back((readSessions_.get()->*op)(item.shard, item.instanceId, item.inodes, now));
    }
    // 客户端按输入顺序关联回复，查询失败的项不能据此判为空闲。
    return response;
  }

  // 在解引用会话存储前检查功能和分片身份。
  Result<Void> checkReadSessionInstance(const ReadSessionItem &item) const {
    // 缺少存储时明确报告未实现，不能返回虚假的空会话结果。
    if (!readSessions_) return makeError(StatusCode::kNotImplemented, "read sessions are not served");
    // 从目录服务的固定路由表取得分片对象。
    auto shard = find(item.shard);
    // 路由拒绝时无需再读取描述符。
    RETURN_ON_ERROR(shard);
    // 校验当前实例标识，此检查不包含控制库健康判断。
    return (*shard)->checkInstance(item.shard, item.instanceId);
  }

  // Older clients may finish attempts from several transactions in one batch.
  // 批次级只检查是否有项，允许不同尝试共用一次请求。
  Result<Void> checkBatch(size_t size) const {
    // 零项属于参数错误，调用者不会收到逐项结果。
    if (size == 0) return makeError(StatusCode::kInvalidArg, "invalid cache directory batch size");
    // 非空时继续由各分片验证具体内容。
    return Void{};
  }

  // 返回借用指针，其有效期由服务内的共享引用维持。
  Result<DirectoryShard *> find(uint32_t shard) const {
    // A shard that moved to another node looks like a refusal to the caller,
    // which retries after refreshing its control records.
    // 路由表在构造时固定，实例轮换不需要替换表对象。
    auto it = shards_.find(shard);
    // 缺少映射或映射为空均视为本节点不提供该分片。
    if (it == shards_.end() || !it->second)
      // 用请求拒绝表示路由不适用，调用方可据新控制记录重新定位。
      return makeError(RPCCode::kRequestRefused, "cache directory shard is not hosted on this node");
    // 在当前服务调用中直接使用已持有的对象。
    return it->second.get();
  }

  // 持有逻辑分片到物理表的映射，跨请求保留登记状态。
  ShardMap shards_;
  // 可选节点级检查，只供批量探测读取。
  std::function<Result<Void>()> healthCheck_;
  // 可选会话存储，由上报和查询路径共同访问。
  std::shared_ptr<ReadSessionStore> readSessions_;
};

}  // namespace hf3fs::meta_cache_directory::server
