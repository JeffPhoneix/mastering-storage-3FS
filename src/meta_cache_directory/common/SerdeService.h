#pragma once

#include <array>
#include <optional>

#include "common/serde/Service.h"
#include "meta_cache_directory/common/Protocol.h"

namespace hf3fs::meta_cache_directory {

// One logical shard inside a batch. Items are independent: the server applies
// them in order and reports one result per item, so a failing shard does not
// roll back the successes.
// Writer 在业务提交前为每个需要登记的分片构造一项，服务端独立锁定其桶。
struct BeginItem {
  // 多个逻辑分片可以共用一张表，服务端仍须逐桶验证所属分片。
  SERDE_STRUCT_FIELD(shard, uint32_t(0));
  // 取自写许可的实例标识使旧请求无法登记到接替者名下。
  SERDE_STRUCT_FIELD(instanceId, Uuid::zero());
  // 服务端按客户端、尝试序号和分片定位登记，重复请求不会重复增加写者数。
  SERDE_STRUCT_FIELD(attempt, AttemptId{});
  // 传递非空的全局桶号集合，目录排序去重后才修改写者计数。
  SERDE_STRUCT_FIELD(buckets, std::vector<uint64_t>{});
  // 固定提交结果不明时的恢复依据，重复登记若换了依据会被拒绝。
  SERDE_STRUCT_FIELD(commitFence, CommitFence{});
};

// RpcDirectory 将同一服务器上的登记合成一次调用。
struct BeginReq {
  // 空批次整批报错，非空批次按输入顺序逐项执行。
  SERDE_STRUCT_FIELD(items, std::vector<BeginItem>{});
};

// 调用成功只说明拿到批量响应，Writer 还须判断每项是否登记成功。
struct BeginRsp {
  // Aligned with BeginReq::items.
  // 回包项数必须匹配请求，丢失应答时客户端仍须收尾可能已登记的项。
  SERDE_STRUCT_FIELD(results, std::vector<Result<Void>>{});
};

// upperBound: the definite commit version or a bound obtained from the
// registration's CommitFence. Empty means the attempt definitely did not commit.
// 业务结果确定后用原登记身份结束一次写入，无需重传桶列表。
struct FinishItem {
  // 与尝试序号一起选中该客户端在指定分片上的登记。
  SERDE_STRUCT_FIELD(shard, uint32_t(0));
  // 沿用开始时的实例，避免迟到的完成请求修改新实例的桶。
  SERDE_STRUCT_FIELD(instanceId, Uuid::zero());
  // 未找到活动登记时也会记下已关闭身份，以拒绝随后到达的登记。
  SERDE_STRUCT_FIELD(attempt, AttemptId{});
  // 空值只释放写者计数，有值还要先合并版本上界，结果未知时 Writer 暂不发送此项。
  SERDE_STRUCT_FIELD(upperBound, std::optional<uint64_t>{});
};

// 将同一目标节点上待结束的登记合并发送。
struct FinishReq {
  // 每项独立结算，失败项不会撤销其他分片已发布的桶版本。
  SERDE_STRUCT_FIELD(items, std::vector<FinishItem>{});
};

// Writer 按响应统计未能正常结束的登记，后续由目录恢复任务检查。
struct FinishRsp {
  // Aligned with FinishReq::items.
  // 各项保留原顺序，客户端按发送前的下标还原跨节点结果。
  SERDE_STRUCT_FIELD(results, std::vector<Result<Void>>{});
};

// 在编译期检查登记请求及其嵌套字段能否通过目录协议传输。
static_assert(serde::Serializable<BeginReq>);
// 登记应答需要能逐项传回错误状态。
static_assert(serde::Serializable<BeginRsp>);
// 检查含可选版本上界的完成请求是否支持序列化。
static_assert(serde::Serializable<FinishReq>);
// 完成应答同样允许一批中同时存在成功和失败。
static_assert(serde::Serializable<FinishRsp>);

// Readonly liveness checks for every shard of one server, so a controller round
// contacts a node once instead of once per shard.
// 控制器以分片和实例为一对探测目标，节点可达仍可能已更换实例。
struct ProbeItem {
  // 服务端先按分片查找本机负责的目录表。
  SERDE_STRUCT_FIELD(shard, uint32_t(0));
  // 表内核对当前身份，防止用替换实例的成功响应证明旧实例健康。
  SERDE_STRUCT_FIELD(instanceId, Uuid::zero());
};

// 同一节点的有效探测项共用一次服务端健康检查结果。
struct ProbeBatchReq {
  // 控制器按节点收集到期目标，服务端拒绝没有目标的调用。
  SERDE_STRUCT_FIELD(items, std::vector<ProbeItem>{});
};

// 控制器逐片消费探测结果，持续失败才会驱动退出流程。
struct ProbeBatchRsp {
  // Aligned with ProbeBatchReq::items.
  // 分片未托管、身份失配或控制库健康检查失败都能单独返回。
  SERDE_STRUCT_FIELD(results, std::vector<Result<Void>>{});
};

// 确认批量探测目标可编码为服务请求。
static_assert(serde::Serializable<ProbeBatchReq>);
// 确认探测错误能随对应分片的应答传回。
static_assert(serde::Serializable<ProbeBatchRsp>);

// Read sessions of one shard, sent to the instance named by its control record.
// Inode ids must not exceed ReadSessionLayout::kMaxId and must map to `shard`.
// 上报和查询共用一组按 inode 归属划分的请求项。
struct ReadSessionItem {
  // 服务端重新计算每个 inode 的分片，任一错投都会拒绝整项。
  SERDE_STRUCT_FIELD(shard, uint32_t(0));
  // 使用控制快照指定的实例，避免向已换代的目录确认会话状态。
  SERDE_STRUCT_FIELD(instanceId, Uuid::zero());
  // 保留组内编号顺序，查询方才能把每个状态放回原请求的位置。
  SERDE_STRUCT_FIELD(inodes, std::vector<uint64_t>{});
};

// Records the receipt time of every inode. Items are independent.
// Meta 代挂载端向目录续报打开的 inode，接收时间由目录侧确定。
struct ReportReadSessionsReq {
  // 同一批各组共用一次取到的本机启动时钟时间，发送方无需传时间戳。
  SERDE_STRUCT_FIELD(items, std::vector<ReadSessionItem>{});
};

// 逐项返回续报结果，成功项已记入内存表，可再次上报。
struct ReportReadSessionsRsp {
  // Aligned with ReportReadSessionsReq::items.
  // 客户端汇总首个失败并向上返回会话未就绪，允许发送端稍后重报。
  SERDE_STRUCT_FIELD(results, std::vector<Result<Void>>{});
};

// Whether an inode has an unexpired report. A reader can renew its reports
// indefinitely, so the remaining TTL predicts nothing and is not returned.
// One byte on the wire; receivers treat any other value as a malformed reply.
// 只有成功查询才产生这两种状态，查询失败不能解释为空闲。
enum class ReadSessionState : uint8_t {
  // 没有匹配记录或最后一次报告已过期，读会话不再阻止普通回收。
  kIdle = 0,
  // 有效报告仍保护该 inode，普通回收应推迟并在以后重新判断。
  kHeld = 1,
};

// The state of every inode. An item fails with kReadSessionNotReady until its
// instance has collected reports for a full TTL.
// Meta 向负责分片查询读会话，目录须先为当前实例积累完整的报告窗口。
struct QueryReadSessionsReq {
  // 分组沿用上报时的定位规则，未取得可用目标的编号由客户端保留为未回答。
  SERDE_STRUCT_FIELD(items, std::vector<ReadSessionItem>{});
};

// 单个分片的成功应答同时携带逐项状态和计算状态所用的有效期。
struct ReadSessionReply {
  // Aligned with the item's inodes.
  // 长度须等于本组 inode 数，未知枚举或长度不符会使整组答案失效。
  SERDE_STRUCT_FIELD(states, std::vector<ReadSessionState>{});
  // The directory's report TTL, rounded up to seconds.
  // 返回向上取整的配置秒数，Meta 与目录设置不一致时客户端拒绝采用该组结果。
  SERDE_STRUCT_FIELD(ttlSeconds, uint32_t(0));
};

// 分片级错误和其他分片的有效答案可以在同一次调用中返回。
struct QueryReadSessionsRsp {
  // Aligned with QueryReadSessionsReq::items.
  // 外层按分组对齐，内层成功值才包含该组每个 inode 的状态。
  SERDE_STRUCT_FIELD(results, std::vector<Result<ReadSessionReply>>{});
};

// 检查上报协议能传递分片、实例和编号列表。
static_assert(serde::Serializable<ReportReadSessionsReq>);
// 检查上报应答能保留各组的独立错误。
static_assert(serde::Serializable<ReportReadSessionsRsp>);
// 检查查询入口接受的分组结构可序列化。
static_assert(serde::Serializable<QueryReadSessionsReq>);
// 检查查询结果能编码逐组错误及成功时的状态数组。
static_assert(serde::Serializable<QueryReadSessionsRsp>);

// The region descriptor is published in the FDB control record together with
// the shard mode; there is no RPC for it.
// 客户端与服务端共用服务号和方法号，分片描述符另由控制记录发布。
SERDE_SERVICE(MetaCacheDirectorySerde, 0xF2) {
  // 仅探测和会话查询标记为只读，上报会更新接收时间。
  static constexpr auto kReadonlyMethodIds = std::array<uint16_t, 2>{3, 5};
  // 方法 1 在业务提交之前登记写者并发布锁定标记。
  SERDE_SERVICE_METHOD(begin, 1, BeginReq, BeginRsp);
  // 方法 2 依据确定的提交结果结束登记，最后一个写者离开才重新公开版本。
  SERDE_SERVICE_METHOD(finish, 2, FinishReq, FinishRsp);
  // 方法 3 只检查托管身份与健康状况，状态切换由控制器另行提交。
  SERDE_SERVICE_METHOD(probeBatch, 3, ProbeBatchReq, ProbeBatchRsp);
  // 方法 4 由读会话协程池接收续报，避免与写登记共用执行队列。
  SERDE_SERVICE_METHOD(reportReadSessions, 4, ReportReadSessionsReq, ReportReadSessionsRsp);
  // 方法 5 在同一读会话池查询各编号是否仍受保护。
  SERDE_SERVICE_METHOD(queryReadSessions, 5, QueryReadSessionsReq, QueryReadSessionsRsp);
};

}  // namespace hf3fs::meta_cache_directory
