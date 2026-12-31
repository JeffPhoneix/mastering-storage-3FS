#include "Directory.h"

#include <algorithm>
#include <cstring>
#include <folly/ScopeGuard.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/small_vector.h>
#include <map>
#include <span>
#include <type_traits>
#include <utility>

#include "common/monitor/Recorder.h"
#include "common/net/Client.h"
#include "common/net/Transport.h"
#include "common/net/ib/IBSocket.h"
#include "meta_cache_directory/common/SerdeService.h"

namespace hf3fs::meta_cache_directory::client {
namespace {
monitor::LatencyRecorder beginLatency("meta_cache_directory.client.begin_latency");
monitor::LatencyRecorder finishLatency("meta_cache_directory.client.finish_latency");

// Shards served by one node share one address list, so items are grouped by the
// descriptor endpoints and each group becomes one batch RPC.
// 用有序地址序列作为分组键，同一节点上的不同分片可共用请求。
using AddressKey = std::vector<uint64_t>;

// 将描述符中的完整端点列表转成可按字典序比较的键。
AddressKey addressKey(const ShardDescriptor &descriptor) {
  AddressKey key;
  // 按实际端点数为键预留容量。
  key.reserve(descriptor.addresses.size());
  // 依次保留地址编码，端点顺序不同的列表会分组发送。
  for (const auto &address : descriptor.addresses) key.push_back(uint64_t(address));
  // 键仅决定网络目标，具体实例仍由各请求项携带。
  return key;
}

// 探测直接以描述符为输入，分组无需额外包装。
const ShardDescriptor &descriptorOf(const ShardDescriptor &descriptor) { return descriptor; }
// 登记、完成和读会话请求则从各自的成员借用描述符。
template <typename Request>
const ShardDescriptor &descriptorOf(const Request &request) {
  // 返回引用以免为分组复制地址和远端内存信息。
  return request.descriptor;
}

// Descriptors come from validated control records, so grouping never fails.
// 为每个目标建立原始下标列表，后续并发发送仍能按位置回填。
template <typename Request>
std::map<AddressKey, std::vector<size_t>> groupByServer(const std::vector<Request> &requests) {
  // 每个键对应一次调用，各组下标互不重叠。
  std::map<AddressKey, std::vector<size_t>> groups;
  // 按输入顺序收集下标，组内重复分片也保留独立结果。
  for (size_t index = 0; index < requests.size(); ++index) {
    // 统一提取裸描述符或业务请求中的目标。
    const auto &descriptor = descriptorOf(requests[index]);
    // 先检查实例、布局、地址和发布区等契约，非法描述符属于致命错误。
    descriptor.check();
    // 只保存下标，组装协议项时仍可移走原请求中的大数组。
    groups[addressKey(descriptor)].push_back(index);
  }
  // 分组在所有发送协程结束前保持不变。
  return groups;
}

// 上报和查询共用相同的读会话协议项。
ReadSessionItem readSessionItem(ReadSessionBatch &batch) {
  ReadSessionItem item;
  // 让接收节点按逻辑分片分派请求。
  item.shard = batch.descriptor.shard;
  // 服务端用实例标识拒绝发往已替换实例的会话操作。
  item.instanceId = batch.descriptor.instanceId;
  // 移交 inode 号数组，查询时按这个顺序匹配会话状态。
  item.inodes = std::move(batch.inodes);
  // 本地地址信息留给分组层，协议项只携带路由身份和负载。
  return item;
}

// Group by server, send once per group, then scatter results to the original
// positions. A failed node never discards another node's send observation.
// 用各接口提供的构造函数和调用函数复用分组发送与回填流程。
template <typename Req, typename ItemResult, typename Request, typename MakeItem, typename Call>
CoTryTask<std::vector<ItemResult>> batchRpc(net::Client &rpc,
                                            Duration timeout,
                                            std::vector<Request> requests,
                                            MakeItem makeItem,
                                            Call call) {
  // 登记应答只携带状态，是否可能已发送由本地调用上下文补充。
  using ItemStatus = std::conditional_t<std::is_same_v<ItemResult, BeginResult>, Result<Void>, ItemResult>;
  // Every slot is assigned below: each request belongs to exactly one group.
  // 预先分配全部输出位置，避免并发回填时扩容或默认报成功。
  std::vector<ItemResult> results(requests.size(), ItemResult{makeError(StatusCode::kUnknown)});
  // 在移动桶号或节点号数组前先确定所有目标。
  const auto groups = groupByServer(requests);
  // 统一接收组错误和逐项应答，下标始终指向原始输入。
  auto assign = [&](size_t index, ItemStatus status, bool mayHaveBeenSent) {
    // 只有登记需要额外保存发送观察供失败清理。
    if constexpr (std::is_same_v<ItemResult, BeginResult>)
      // 即使状态失败，也不能据此排除远端已经登记。
      results[index] = BeginResult{std::move(status), mayHaveBeenSent};
    else
      // 其余接口直接交回状态或读会话答复。
      results[index] = std::move(status);
  };
  // 每组协程独占本组请求项与结果槽，引用的下标由外层保活。
  auto sendGroup = [&](const std::vector<size_t> &indices) -> CoTask<void> {
    // 每个节点独立构造一个批请求。
    Req request;
    // 按组大小预留协议项空间，保持组内相对顺序。
    request.items.reserve(indices.size());
    // 用原下标提取业务负载，描述符地址仍留在原请求中。
    for (auto index : indices) request.items.push_back(makeItem(requests[index]));

    // 同组端点一致，用首项地址列表创建本组调用上下文。
    auto context = rpc.serdeCtx(net::AddressList::from(descriptorOf(requests[indices.front()]).addresses));
    // Only a context that explicitly observes the pre-send path may prove this
    // false. A context without that observation must remain conservative.
    // 初值保守，只有能观察发送边界的上下文才可证明未发出。
    bool mayHaveBeenSent = true;
    // 调用选项及其指向的发送标记都跨本次等待存活。
    net::UserRequestOptions options;
    // 连接获取和应答等待分别使用传入的超时预算。
    options.timeout = timeout;
    // 禁止传输层自动重发，让写方依据这次结果决定清理范围。
    options.sendRetryTimes = 0;
    // ClientContext 在取连接前清零，调用 send 前置真，之后即使发送报错也不再清零。
    options.mayHaveBeenSent = &mayHaveBeenSent;
    // 等待具体接口返回整组应答或调用错误。
    auto response = co_await call(context, request, &options);
    // 只有组级失败才需要向所有成员分发同一个错误。
    std::optional<Status> groupError;
    // 没有有效应答时无法分别判断各项是否执行。
    if (!response) {
      // 保留原始调用错误，登记还需结合发送标记判断。
      groupError = response.error();
    // 数量不符时不能把应答前缀当作可靠的逐项结果。
    } else if (response->results.size() != indices.size()) {
      // 标为数据损坏，避免把错位的成功交给另一项。
      groupError = Status(StatusCode::kDataCorruption, "cache directory batch size mismatch");
    }
    // 整组不可用时只改写当前地址对应的槽位。
    if (groupError) {
      // 所有组员经过同一次传输，共用是否可能发出的判断。
      for (auto index : indices) assign(index, makeError(*groupError), mayHaveBeenSent);
      // 本组已经全部回填，其他组仍独立完成。
      co_return;
    }
    // 按组内偏移对应请求与答复，保留部分成功。
    for (size_t offset = 0; offset < indices.size(); ++offset)
      // 收到匹配应答即按已发送处理，包括服务端拒绝项。
      assign(indices[offset], std::move(response->results[offset]), true);
  };

  // Groups own disjoint result slots. Join every call before request/result
  // storage is destroyed, including failed mutations and partially sent batches.
  // 单节点无需建立并发任务数组。
  if (groups.size() == 1) {
    // 等本组完成再将结果交给调用方。
    co_await sendGroup(groups.begin()->second);
  } else {
    // 多节点任务共享外层请求和结果数组，各自写入不同下标。
    std::vector<CoTask<void>> tasks;
    tasks.reserve(groups.size());
    // 每个非空地址组创建一个发送协程，空输入不会发出请求。
    for (const auto &[address, indices] : groups) tasks.push_back(sendGroup(indices));
    // 等所有协程退出后才可销毁分组及其借用的存储。
    co_await folly::coro::collectAllRange(std::move(tasks));
  }
  // 组级错误已写入对应元素，调用方可保留其他节点的成功。
  co_return results;
}

// 每个租约占一个 128 字节的槽，可连续接收 16 个八字节发布字。
constexpr size_t kWordsPerSlot = ReadBufferPool::kWordsPerSlot;

// A bucket outside the layout or of another shard fails that read only:
// descriptor.bucket() treats it as a fatal contract violation.
// 在计算远端子区间之前将桶归属错误转为单项失败。
bool owns(const ShardDescriptor &descriptor, uint64_t bucket) {
  // 先限制全局范围，再用布局核对逻辑分片号。
  return bucket < Layout::bucketCount() && Layout::shardFor(bucket) == descriptor.shard;
}

// Shards served by one node share one address list, so their reads share one
// connection and one batch.
// 多桶读按端点列表排序，使同节点读取连续排列。
bool serverBefore(const ShardDescriptor &a, const ShardDescriptor &b) {
  // 同一描述符无需逐地址比较，直接判定无先后。
  return &a != &b &&
         // 不同描述符只按地址序列排序，分片号不拆分连接。
         std::lexicographical_compare(a.addresses.begin(), a.addresses.end(), b.addresses.begin(), b.addresses.end());
}
// 扫描排序结果时以同一对象或相等端点序列确定组边界。
bool sameServer(const ShardDescriptor &a, const ShardDescriptor &b) { return &a == &b || a.addresses == b.addresses; }

// 读操作同时保存传输所有权和借用的网卡套接字。
struct ReadConnection {
  // 在整组读取期间保持连接存活，提交失败时也用它标记失效。
  net::TransportPtr transport;
  // 套接字隶属传输对象，仅供创建本组远端读批次。
  net::IBSocket *socket = nullptr;
};

// Never waits for a connection. A ready connection without RDMA bypasses the
// cache and stays usable for RPCs.
// 缓存校验只尝试取得现成连接，不等待网络建连。
Result<ReadConnection> connect(net::Client &rpc, const ShardDescriptor &descriptor) {
  // 使用描述符全部候选地址从网络客户端的连接池取连接。
  auto transport = rpc.ioWorker().tryAcquireTransport(net::AddressList::from(descriptor.addresses));
  // 连接尚未就绪时交给校验器按本地旁路处理。
  if (!transport) return makeError(RPCCode::kConnectRetryable);
  // 已有连接还须支持直接读取远端内存。
  auto *socket = transport->ibSocket();
  // 普通连接仍可用于目录调用，缺少网卡套接字时不将它作废。
  if (!socket) {
    XLOGF_EVERY_MS(WARN,
                   60000,
                   "Cache directory connection has no RDMA socket; reads bypass the cache. "
                   "Check directory addresses and force_use_tcp: {}",
                   transport->describe());
    // 返回可重试的连接状态，本次校验不再等候。
    return makeError(RPCCode::kConnectRetryable, "directory has no ready RDMA connection");
  }
  // 将传输所有权和其内部套接字一起交给读取协程。
  return ReadConnection{std::move(transport), socket};
}

// Posts one wave of a server group; the i-th added word is staged in one of the
// fixed 128-byte leases, which the caller holds across waves. add() can fail
// even when the descriptor itself validates (the remote rkey for this
// connection's device may be missing), so an add failure is confined to its
// read. post() consumes all terminal completions before returning, including
// error draining, so the slots can be reused afterwards.
// 把一波原始下标映射到连续的本地槽位，完成后再按原下标分发。
CoTryTask<void> postWave(net::IBSocket &socket,
                         std::span<const ReadBufferPool::Lease> buffers,
                         std::span<const WordRead> reads,
                         std::span<const uint32_t> wave,
                         std::span<Result<uint64_t>> words,
                         std::vector<uint32_t> &added,
                         Duration timeout) {
  // 在当前节点连接上组装单向远端读请求。
  net::IBSocket::RDMAReqBatch batch(&socket, IBV_WR_RDMA_READ);
  // 为每个候选字预留工作请求和本地缓冲描述空间。
  batch.reserve(wave.size(), wave.size());
  // 清除上波位置映射，复用向量容量。
  added.clear();
  // 按波内顺序尝试加入每个原始读请求。
  for (auto index : wave) {
    // 只给已成功加入的字占位，失败时下一项复用本位置。
    const auto position = added.size();
    // 将远端发布字与本地八字节接收区配对。
    auto result = batch.add(
        // 由全局桶号换算该分片发布表中的远端子区间。
        reads[index].descriptor->bucket(reads[index].bucket),
        // 商选择租约，余数换算成槽内字节偏移。
        buffers[position / kWordsPerSlot].buffer((position % kWordsPerSlot) * sizeof(uint64_t), sizeof(uint64_t)));
    // 当前设备缺少远端访问键等错误只影响这一项。
    if (!result) {
      // 把构造失败直接写到调用者的原始位置。
      words[index] = makeError(std::move(result).error());
      // 不推进紧凑位置，也不阻止其余字加入。
      continue;
    }
    // 记录成功加入顺序，回读时通过它找到原输出槽。
    added.push_back(index);
  }
  // 所有项都在构造阶段失败时无需提交空批次。
  if (added.empty()) co_return Void{};

  // 等在途请求收齐终态，提交错误交由上层判定整个节点组失败。
  CO_RETURN_ON_ERROR(co_await batch.post(timeout));
  // 只读取本波实际提交并完成的本地位置。
  for (size_t position = 0; position < added.size(); ++position) {
    uint64_t value;
    // 按加入时相同的偏移复制原始字，避免结果继续引用复用槽。
    std::memcpy(&value,
                buffers[position / kWordsPerSlot].data() + (position % kWordsPerSlot) * sizeof(uint64_t),
                sizeof(value));
    // 跳过未加入项的错误槽，交给校验器解码版本或锁定值。
    words[added[position]] = value;
  }
  // 到此可重用所有租约，即使个别项在加入阶段失败。
  co_return Void{};
}

}  // namespace

// 默认构造参数引用这份长期存活的目录配置。
const RpcDirectory::Config RpcDirectory::kDefaultConfig;

// 网络客户端与配置由外部持有，缓冲池由目录自行管理。
RpcDirectory::RpcDirectory(net::Client &rpc, const Config &config)
    : rpc_(rpc),
      config_(config),
      // 按缓冲池自身的分片数和每片字节数注册内存，借槽时无需匹配目录分片号。
      buffers_(config.read_buffer()) {}

// 写方在业务提交前登记各分片涉及的桶。
CoTryTask<std::vector<BeginResult>> RpcDirectory::beginBatch(std::vector<Registration> requests) {
  // 从分组前开始计算本批登记耗时。
  const auto started = BootClock::now();
  // 等各节点均返回后统计整批耗时，失败路径同样计入。
  SCOPE_EXIT { beginLatency.addSample(BootClock::now() - started); };
  // 分组调用保留每项发送观察，供写方筛掉确定未发出的登记。
  co_return co_await batchRpc<BeginReq, BeginResult>(
      rpc_,
      // 本批各节点共用调用开始时读取的超时设置。
      config_.timeout(),
      // 把登记数组交给批处理协程保活到全部应答结束。
      std::move(requests),
      // 为每个登记提取服务端建立写入状态所需的字段。
      [](Registration &r) {
        BeginItem item;
        // 服务端按分片号查找本地发布表。
        item.shard = r.descriptor.shard;
        // 目标必须仍是许可指向的实例。
        item.instanceId = r.descriptor.instanceId;
        // 保留写方分配的身份，供后续完成请求匹配。
        item.attempt = r.attempt;
        // 转移要锁定的全局桶号，保留描述符供创建调用上下文。
        item.buckets = std::move(r.buckets);
        // 固定恢复依据，丢失完成通知后服务端据此确定安全上界。
        item.commitFence = r.commitFence;
        return item;
      },
      // 每组调用一次登记接口，服务端逐项建立登记并发布锁定值。
      [](auto &ctx, const BeginReq &req, auto *opts) { return MetaCacheDirectorySerde<>::begin(ctx, req, opts); });
}

// 写方用确定的提交结果或放弃通知清理可能存在的登记。
CoTryTask<std::vector<Result<Void>>> RpcDirectory::finishBatch(std::vector<Completion> requests) {
  // 从开始组织完成批次时计时。
  const auto started = BootClock::now();
  // 统计全部节点收尾耗时，包括最终交由服务端恢复的失败。
  SCOPE_EXIT { finishLatency.addSample(BootClock::now() - started); };
  // 各项独立返回完成状态，写方不会重新发送失败项。
  co_return co_await batchRpc<FinishReq, Result<Void>>(
      rpc_,
      // 对本次清理的各节点使用相同的调用超时。
      config_.timeout(),
      // 接管待完成列表，确保并发调用期间目标信息有效。
      std::move(requests),
      // 按登记时保存的身份构造清理项。
      [](const Completion &c) {
        FinishItem item;
        // 在接收节点定位原逻辑分片。
        item.shard = c.descriptor.shard;
        // 防止重启后的新实例接受旧登记的完成操作。
        item.instanceId = c.descriptor.instanceId;
        // 服务端凭尝试标识和分片号查找登记，完成先到时也会记下关闭标记以拒绝迟到的登记。
        item.attempt = c.attempt;
        // 有值时与桶的已有上界合并，空值表示确定未提交。
        item.upperBound = c.upperBound;
        return item;
      },
      // 服务端关闭本次登记，同桶仍有其他写者时即使完成应答成功也继续发布锁标记。
      [](auto &ctx, const FinishReq &req, auto *opts) { return MetaCacheDirectorySerde<>::finish(ctx, req, opts); });
}

// 校验器提供等长的借用区间，结果直接写入原位置。
CoTask<void> RpcDirectory::readWords(std::span<const WordRead> reads, std::span<Result<uint64_t>> words) {
  // 长度不一致会破坏逐项回填契约，直接触发致命检查。
  XLOGF_IF(FATAL, reads.size() != words.size(), "cache directory read: {} reads, {} words", reads.size(), words.size());
  // A single word takes the point path: one staging slot and one WR, no grouping.
  // 恰好一个字时走单读路径，空输入进入无需提交的多读路径。
  return reads.size() == 1 ? readOne(reads.front(), words.front()) : readMany(reads, words);
}

// 用一个租约读取一个发布字，所有可恢复错误都写到该输出槽。
CoTask<void> RpcDirectory::readOne(const WordRead &read, Result<uint64_t> &word) {
  // 描述符由调用方固定的控制快照提供，空指针违反接口契约。
  XLOGF_IF(FATAL, !read.descriptor, "cache directory read without a shard descriptor");
  // 只借用描述符，不复制远端地址列表。
  const auto &descriptor = *read.descriptor;
  // 检查布局、实例和发布区合法性后才允许寻址。
  descriptor.check();
  // 单独检查本次桶号，避免错误归属触发远端寻址的致命检查。
  if (!owns(descriptor, read.bucket)) {
    // 将错误归为请求参数问题，尚未访问网络。
    word = makeError(StatusCode::kInvalidArg, "cache directory bucket does not belong to the shard");
    // 提前结束以免计算越界的发布字地址。
    co_return;
  }
  // 先找可用连接，避免无连接时占用注册内存。
  auto connection = connect(rpc_, descriptor);
  // 没有就绪的远端读通道时放弃本次校验。
  if (!connection) {
    // 保留连接错误供校验器区分本地旁路。
    word = makeError(std::move(connection).error());
    // 本次不等待重连。
    co_return;
  }
  // 非阻塞借用一个预注册槽，协程持有到读取收尾。
  auto lease = buffers_.tryAcquire();
  // 所有可尝试的空闲队列都未提供槽位。
  if (!lease) {
    // 通过缺缓冲错误通知上层本地资源繁忙。
    word = makeError(RPCCode::kRDMANoBuf);
    // 未提交任何工作请求，可直接结束。
    co_return;
  }
  // 绑定刚取得的套接字，操作方向为从目录读到本地。
  net::IBSocket::RDMAReqBatch batch(connection->socket, IBV_WR_RDMA_READ);
  // 将指定桶映射到槽首八字节，加入失败时尚未向网卡提交。
  if (auto added = batch.add(descriptor.bucket(read.bucket), lease->buffer(0, sizeof(uint64_t))); !added) {
    // 返回构造错误，保留连接给其他请求使用。
    word = makeError(std::move(added).error());
    // 离开作用域由租约归还未使用的槽。
    co_return;
  }
  // post() drains terminal completions on errors too: the lease outlives every
  // in-flight WR, and a timeout never recycles a slot still being written.
  // 超时巡检会尝试将队列对置为错误状态，若此时网卡已报告成功，仍以 post 的结果为准。
  auto posted = co_await batch.post(config_.rdma_read_timeout());
  // 以提交协程的最终返回值判断是否可读取槽内数据。
  if (!posted) {
    // 标记本次传输失效，避免继续从池中复用故障连接。
    connection->transport->invalidate();
    // 交回实际读取错误，不解释未确认的缓冲内容。
    word = makeError(std::move(posted).error());
    // 在途请求已经收尾，退出后槽可安全归还。
    co_return;
  }
  uint64_t value;
  // 在释放租约前复制完整发布字。
  std::memcpy(&value, lease->data(), sizeof(value));
  // 返回原始值，锁定和版本判断留给校验器。
  word = value;
}

// 多桶读只重排下标，按节点依次处理并将结果散回原顺序。
CoTask<void> RpcDirectory::readMany(std::span<const WordRead> reads, std::span<Result<uint64_t>> words) {
  // Valid reads, ordered by server; the original position breaks ties, so the
  // reads of one server keep the caller's order.
  // 保存通过归属检查的输入位置，允许同一桶重复出现。
  std::vector<uint32_t> order;
  // 最多为每个输入保留一个下标。
  order.reserve(reads.size());
  // 缓存最近检查过的描述符地址，连续同目标时省去重复校验。
  const ShardDescriptor *checked = nullptr;
  // 按原输入顺序筛选，非法桶不进入网络批次。
  for (uint32_t index = 0; index < reads.size(); ++index) {
    // 借用该项在控制快照中固定的描述符。
    const auto *descriptor = reads[index].descriptor;
    // 空描述符不能参与分组，也没有可用的远端地址。
    XLOGF_IF(FATAL, !descriptor, "cache directory read without a shard descriptor");
    // 只有目标指针变化才需要重新检查描述符契约。
    if (descriptor != checked) {
      // 核对实例、端点和远端区域后再记为已检查。
      descriptor->check();
      // 只复用描述符检查结果，每个桶仍单独检查归属。
      checked = descriptor;
    }
    // 拦截超出布局或属于其他分片的桶。
    if (!owns(*descriptor, reads[index].bucket)) {
      // 失败写到原位置，后续节点组不会覆盖该槽。
      words[index] = makeError(StatusCode::kInvalidArg, "cache directory bucket does not belong to the shard");
      // 排除非法项，继续收集其余请求。
      continue;
    }
    // 保存原下标供排序、提交和最终回填使用。
    order.push_back(index);
  }
  // 比较下标对应的服务器，地址相同时按原位置排序。
  auto before = [&](uint32_t a, uint32_t b) {
    // 只比较借用的描述符，排序时移动的是下标。
    const auto &x = *reads[a].descriptor;
    const auto &y = *reads[b].descriptor;
    // 双向比较都不成立时，两个请求属于同一地址组。
    if (serverBefore(x, y)) return true;
    if (serverBefore(y, x)) return false;
    // 同节点保持调用顺序，重复读取也各有位置。
    return a < b;
  };
  // 输入已按目标聚集且有序时跳过排序。
  if (!std::is_sorted(order.begin(), order.end(), before)) std::sort(order.begin(), order.end(), before);

  // 全部波次使用同一个时长，每次提交单独计时。
  const auto timeout = config_.rdma_read_timeout();
  // 对指定下标集合统一回填连接、缓冲或提交错误。
  auto fail = [&](std::span<const uint32_t> indices, const Status &status) {
    // 只覆盖当前节点组对应的位置。
    for (auto index : indices) words[index] = makeError(status);
  };
  // Staging slots are reused across sequential waves and server groups.
  // 租约跨波次和节点存活，前一次提交完成后才能复用。
  folly::small_vector<ReadBufferPool::Lease, 4> buffers;
  // 保存当前波实际加入的读下标，由提交函数逐波清空。
  std::vector<uint32_t> added;
  // 每轮截取一个连续节点组，失败后也从下一组继续。
  for (size_t begin = 0; begin < order.size();) {
    // 以首个有效请求的端点选择本组连接。
    const auto &server = *reads[order[begin]].descriptor;
    // 首项已经属于本组，从下一项查找边界。
    auto end = begin + 1;
    // 地址列表相同的分片共享连接，遇到其他目标即停止。
    while (end < order.size() && sameServer(server, *reads[order[end]].descriptor)) ++end;
    // 借用排序后的连续下标区间，后续不再修改排序数组。
    const auto group = std::span<const uint32_t>(order).subspan(begin, end - begin);
    // 先推进游标，使下方任何失败分支都能跳过当前组。
    begin = end;

    // 每个节点只尝试获取一次就绪连接。
    auto connection = connect(rpc_, server);
    // 获取失败时整组都无法发起远端读取。
    if (!connection) {
      // 将相同的连接错误写回本组所有原位置。
      fail(group, connection.error());
      // 其他节点可能就绪，继续处理后面的组。
      continue;
    }
    // Take staging slots only for a ready connection. A partial acquisition
    // returns this group's new slots and keeps the reusable earlier ones.
    // 按最大一波的字数向上取整计算所需槽数，无需容纳整组。
    const auto needed = (std::min(group.size(), kBatchWords) + kWordsPerSlot - 1) / kWordsPerSlot;
    // 记住先前已有的租约数量，供本次扩容失败时回滚。
    const auto previous = buffers.size();
    // 仅补足比先前组多出的槽。
    while (buffers.size() < needed) {
      // 非阻塞尝试借用下一个预注册槽。
      auto lease = buffers_.tryAcquire();
      // 首次取不到槽即停止扩容，避免等待其他读者。
      if (!lease) break;
      // 将归还责任转移到跨波次的租约数组。
      buffers.push_back(std::move(*lease));
    }
    // 凑不齐计划中最大一波的槽就放弃整组，不缩小波次重试。
    if (buffers.size() < needed) {
      // 析构本组新取得的租约，保留之前可复用的槽。
      buffers.erase(buffers.begin() + previous, buffers.end());
      // 整组报告本地缓冲不足，校验器可旁路。
      fail(group, Status(RPCCode::kRDMANoBuf));
      // 后续较小的组仍可能利用现有槽完成。
      continue;
    }
    // 只为一波的成功下标预留空间。
    added.reserve(std::min(group.size(), kBatchWords));
    // 每波完成后再处理下一波，共用同一组暂存区。
    for (size_t first = 0; first < group.size(); first += kBatchWords) {
      // 末波只截取剩余项，避免越过组边界。
      const auto wave = group.subspan(first, std::min(kBatchWords, group.size() - first));
      // 等待本波提交和回填结束，再复用连接上的本地槽。
      auto posted = co_await postWave(*connection->socket,
                                      // 仅借用租约数组，所有权仍留在当前协程。
                                      std::span<const ReadBufferPool::Lease>(buffers.data(), buffers.size()),
                                      reads,
                                      wave,
                                      // 结果按输入下标直接写入调用方提供的区间。
                                      words,
                                      added,
                                      timeout);
      // 加入单项失败由波内处理，批次提交失败才进入此分支。
      if (!posted) {
        // 作废故障传输，剩余波次不能继续使用它。
        connection->transport->invalidate();
        // A failed wave fails the whole server group, completed waves included.
        // 提交错误覆盖本地址组全部入组项，包括先前成功和加入失败的项，归属检查失败的桶未入组。
        fail(group, posted.error());
        // 停止当前节点的后续波次，外层继续访问其他节点。
        break;
      }
    }
  }
}

// 控制器按分片探测服务身份和节点健康，不读取远端发布表。
CoTryTask<std::vector<Result<Void>>> RpcDirectory::probeBatch(std::vector<ShardDescriptor> descriptors) {
  // A probe has no side effect, so a failed group only fails its own items.
  // 复用按节点分组和按原位置回填的流程，保留其他节点的结果。
  return batchRpc<ProbeBatchReq, Result<Void>>(
      rpc_,
      // 使用本轮调用超时限制连接阶段与应答阶段。
      config_.timeout(),
      // 转移目标列表，控制器另存探测顺序以匹配返回项。
      std::move(descriptors),
      // 每个探测只需提供服务端核验身份的两个字段。
      [](const ShardDescriptor &d) {
        ProbeItem item;
        // 检查目标节点是否仍托管该分片。
        item.shard = d.shard;
        // 让服务端识别描述符仍指向旧实例的情况。
        item.instanceId = d.instanceId;
        return item;
      },
      [](auto &ctx, const ProbeBatchReq &req, auto *opts) {
        // 服务端逐项核对实例，有效项还共享本次节点健康检查结果。
        return MetaCacheDirectorySerde<>::probeBatch(ctx, req, opts);
      });
}

// ReadSessionClient 将上报失败统一转为会话未就绪，已成功的分片可随整批重报。
CoTryTask<std::vector<Result<Void>>> RpcDirectory::reportReadSessions(std::vector<ReadSessionBatch> batches) {
  // 等所有节点应答后按分片批次返回上报状态。
  co_return co_await batchRpc<ReportReadSessionsReq, Result<Void>>(
      rpc_,
      config_.timeout(),
      // 接管分片批次，后续可直接移走节点号数组。
      std::move(batches),
      // 复用携带分片和实例身份的会话协议项构造逻辑。
      readSessionItem,
      [](auto &ctx, const ReportReadSessionsReq &req, auto *opts) {
        // 服务端核实实例后才将本组节点号交给会话存储。
        return MetaCacheDirectorySerde<>::reportReadSessions(ctx, req, opts);
      });
}

// 查询按分片返回会话状态，保留批内节点号与状态的对应关系。
CoTryTask<std::vector<Result<ReadSessionReply>>> RpcDirectory::queryReadSessions(
    std::vector<ReadSessionBatch> batches) {
  // 先按节点取回查询答复，再按输入分片批次还原结果。
  co_return co_await batchRpc<QueryReadSessionsReq, Result<ReadSessionReply>>(
      rpc_,
      config_.timeout(),
      // 批处理协程持有查询列表直至所有调用结束。
      std::move(batches),
      // 与上报使用同一分片身份和节点号编码。
      readSessionItem,
      [](auto &ctx, const QueryReadSessionsReq &req, auto *opts) {
        // 服务端返回状态和有效期，读会话客户端再核对长度及配置。
        return MetaCacheDirectorySerde<>::queryReadSessions(ctx, req, opts);
      });
}

}  // namespace hf3fs::meta_cache_directory::client
