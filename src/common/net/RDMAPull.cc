#include "common/net/RDMAPull.h"

#include <algorithm>
#include <cstring>
#include <folly/experimental/coro/Sleep.h>
#include <limits>
#include <tuple>

#include "common/monitor/Recorder.h"
#include "common/serde/ClientContext.h"
#include "common/utils/Crc32c.h"

namespace hf3fs::net {

namespace {

monitor::OperationRecorder rdmaPullPrepareRecorder{"common.rdma_pull.prepare", std::nullopt, true};
monitor::OperationRecorder rdmaPullPrepareOwnedRecorder{"common.rdma_pull.prepare_owned", std::nullopt, true};
monitor::OperationRecorder rdmaPullFinishRecorder{"common.rdma_pull.finish", std::nullopt, true};
monitor::OperationRecorder rdmaPullReceiveSegmentRecorder{"common.rdma_pull.receive_segment", std::nullopt, true};
monitor::OperationRecorder rdmaPullAllocateDestinationRecorder{"common.rdma_pull.allocate_destination",
                                                               std::nullopt,
                                                               true};
monitor::OperationRecorder rdmaPullReadAdmissionRecorder{"common.rdma_pull.read_admission", std::nullopt, true};
monitor::OperationRecorder rdmaPullReadPostRecorder{"common.rdma_pull.read_post", std::nullopt, true};
monitor::OperationRecorder rdmaPullSendRecorder{"common.rdma_pull.send", std::nullopt, true};
monitor::OperationRecorder rdmaPullSendBorrowedRecorder{"common.rdma_pull.send_borrowed", std::nullopt, true};
monitor::OperationRecorder rdmaPullAllocateSourceRecorder{"common.rdma_pull.allocate_source", std::nullopt, true};
monitor::OperationRecorder rdmaPullSendSegmentRecorder{"common.rdma_pull.send_segment", std::nullopt, true};

// 顺序传输两端使用相同的初值和末尾取反规则计算整串校验值。
uint32_t checksum(std::string_view bytes) { return ~crc32c::extend(~0u, bytes.data(), bytes.size()); }

}  // namespace

// 一笔拉取共享一份状态，业务票据和反向协程可在不同时间放弃引用。
struct RDMAPullReceiver::State {
  // 准备时固定总容量、单段上限和目标寻址方式，后续配置变化不改这份约定。
  State(uint64_t maxBytes, uint32_t maxSegmentBytes, bool explicitDestinationLayout = false)
      // 普通模式使用请求上限，直接模式使用目标总容量。
      : maxBytes(maxBytes),
        // 记录反向请求单段最多可声明的有效字节数。
        maxSegmentBytes(maxSegmentBytes),
        // 默认按顺序拼接，批量读显式开启按编号定位。
        explicitDestinationLayout(explicitDestinationLayout) {}

  // 分段准入、进度提交和票据取消都通过这把锁协调，不持锁等待网络。
  std::mutex mutex;
  // 登记后不再扩大接收容量，防止发送方超出本地存储。
  uint64_t maxBytes{};
  // 按所有源合计长度限制每次回调。
  uint32_t maxSegmentBytes{};
  // 首次通过段头校验时记下整笔声明长度，后续段必须一致。
  uint64_t expectedTotalBytes{};
  // 下一段应使用的序号，从零开始，只在成功提交后递增。
  uint64_t nextSequence{};
  // 已成功接收的逻辑字节数，也是下一段必须使用的偏移。
  uint64_t nextOffset{};
  // 区分尚未见过段头与已经固定总长度。
  bool totalBytesSet{};
  // 从通过布局检查到切片清理结束为真，每次仅允许一段进入。
  bool inFlight{};
  // 在锁内通过最后检查就置位，涵盖尚未调用 post 和等待网卡额度的时间。
  bool rdmaPosted{};
  // 取消或成功交付后置位，阻止已取到状态的迟到分段继续提交。
  bool cancelled{};
  // 决定使用显式目标区间还是顺序字节流，以及是否执行整体校验。
  bool explicitDestinationLayout{};
  // 取消与在途分段重叠时，由分段清理方唤醒回收协程。
  folly::coro::Baton inFlightDone;
  // 保存进入在途阶段后的首次失败，阻止继续接段或交付部分数据。
  std::optional<Status> error;
  // 普通拉取按确认顺序累积字符串，取消时清空。
  std::string bytes;
  // 直接读取时持有完整目标，分段操作只借用其切片。
  std::vector<OwnedRDMABuffer> buffers;
  // 将可能不连续的业务编号映射到目标向量下标。
  std::unordered_map<uint32_t, size_t> destinationIndices;
  // 每个目标已接受的左闭右开区间，供后续分段检查重叠。
  std::unordered_map<uint32_t, std::vector<std::pair<uint64_t, uint64_t>>> destinationRanges;
  // 按成功顺序保存并合并相邻区间，完成时交给批量读核验。
  std::vector<RDMAPullDestinationSpan> destinations;
  // 投递阶段保留当前连接，回收超时可据此使队列对进入错误状态。
  TransportPtr transport;
};

// 网络客户端创建接收服务，并注入与反向写共用的准入控制。
RDMAPullReceiver::RDMAPullReceiver(const RDMAPullConfig &config, std::shared_ptr<RDMAControlImpl> rdmaControl)
    // 保留配置引用供后续准备与分段接收读取。
    : config_(config),
      // 保持准入服务存活到接收端不再使用它。
      rdmaControl_(std::move(rdmaControl)),
      // 为未指定直接目标的传输建立固定块大小的暂存池。
      pool_(RDMABufPool::create(config_.buffer_size(), config_.buffer_count())),
      // 配置变化时接收池可调整数量，已有票据的段长上限不变。
      configGuard_(config_.addCallbackGuard([this] { pool_->setBufCnt(config_.buffer_count()); })) {}

// 计算普通模式可以向发送方公布的单段容量。
size_t RDMAPullReceiver::segmentBytes() const {
  // 同时满足本端分段配置、暂存区容量和协议三十二位长度约束。
  return std::min<size_t>({config_.segment_size(), config_.buffer_size(), uint64_t(UINT32_MAX)});
}

// 副本同步使用配置中的整笔上限创建普通接收票据。
Result<RDMAPullReceiver::Ticket> RDMAPullReceiver::prepare() { return prepare(config_.max_transfer_size()); }

// 按调用者给出的总上限登记，真正的暂存区在收到分段后申请。
Result<RDMAPullReceiver::Ticket> RDMAPullReceiver::prepare(uint64_t maxTotalBytes) {
  auto recordGuard = rdmaPullPrepareRecorder.record();
  // 先固定本次传输的段长，避免热更新导致各段约定不一致。
  auto maxSegmentBytes = segmentBytes();
  // 任一上限为零都会产生无效请求，登记前直接拒绝。
  if (UNLIKELY(maxTotalBytes == 0 || maxSegmentBytes == 0)) {
    recordGuard.reportWithCode(StatusCode::kInvalidArg);
    return makeError(StatusCode::kInvalidArg, "invalid RDMA pull limits");
  }
  // 创建不含直接目标的接收状态并进入统一编号分配流程。
  auto result = prepare(std::make_shared<State>(maxTotalBytes, maxSegmentBytes));
  // 登记失败时沿用原错误，不交付无效票据。
  if (UNLIKELY(!result)) {
    recordGuard.reportWithCode(result.error().code());
    return result;
  }
  recordGuard.succ();
  // 调用者把票据中的请求字段带给发送端，并保留票据等待汇总。
  return result;
}

// 接管一组按顺序拼接的本地注册区，按容量确定整笔上限。
Result<RDMAPullReceiver::Ticket> RDMAPullReceiver::prepareOwned(std::vector<OwnedRDMABuffer> buffers) {
  auto recordGuard = rdmaPullPrepareOwnedRecorder.record();
  // 从零累计每个注册区可承接的字节数。
  uint64_t capacity = 0;
  // 逐个核实目标，保持传入顺序作为逻辑布局。
  for (const auto &buffer : buffers) {
    // 无效视图或累加溢出都会使后续偏移定位失真。
    if (UNLIKELY(!buffer.buffer().valid() ||
                 std::numeric_limits<uint64_t>::max() - capacity < buffer.buffer().size())) {
      recordGuard.reportWithCode(StatusCode::kInvalidArg);
      return makeError(StatusCode::kInvalidArg, "invalid owned RDMA pull buffer");
    }
    // 只把通过检查的视图长度计入容量。
    capacity += buffer.buffer().size();
  }
  // 空集合或全部零长时无法登记有效的总量上限。
  if (UNLIKELY(capacity == 0)) {
    recordGuard.reportWithCode(StatusCode::kInvalidArg);
    return makeError(StatusCode::kInvalidArg, "empty owned RDMA pull destination");
  }
  // 顺序直读也采用普通段长约束。
  auto state = std::make_shared<State>(capacity, segmentBytes());
  // 整组目标转入状态，避免异步接收时依赖调用者的向量。
  state->buffers = std::move(buffers);
  // 待所有目标就绪后才让反向请求能查到状态。
  auto result = prepare(std::move(state));
  // 登记失败时返回原错误，未交付的状态随引用释放。
  if (UNLIKELY(!result)) {
    recordGuard.reportWithCode(result.error().code());
    return result;
  }
  recordGuard.succ();
  // 返回与这组顺序目标绑定的票据。
  return result;
}

// 为批量读建立按请求项编号寻址的直接接收布局。
Result<RDMAPullReceiver::Ticket> RDMAPullReceiver::prepareOwnedExplicit(
    std::vector<OwnedRDMADestination> destinations) {
  auto recordGuard = rdmaPullPrepareOwnedRecorder.record();
  // 整笔容量由所有登记目标的实际长度相加得到。
  uint64_t capacity = 0;
  // 显式模式不经中转池，单段上限取协议最大值，总量稍后填入。
  auto state = std::make_shared<State>(0, UINT32_MAX, true);
  // 按目标数预留存储，每次移动后下标与登记值一致。
  state->buffers.reserve(destinations.size());
  // 遍历非内联的读取目标，逐项建立业务编号索引。
  for (auto &destination : destinations) {
    // 在移动所有权前借用视图核对容量。
    const auto &buffer = destination.buffer.buffer();
    // 拒绝无效注册区、总容量溢出或重复的业务编号。
    if (UNLIKELY(!buffer.valid() || std::numeric_limits<uint64_t>::max() - capacity < buffer.size() ||
                 // 用即将插入的位置作为下标，不能用可能有空洞的请求编号直接索引。
                 !state->destinationIndices.try_emplace(destination.id, state->buffers.size()).second)) {
      recordGuard.reportWithCode(StatusCode::kInvalidArg);
      return makeError(StatusCode::kInvalidArg, "invalid explicit RDMA pull destination");
    }
    // 累加通过检查的目标长度，允许实际结果短于容量。
    capacity += buffer.size();
    // 保留该目标的存储所有权直到完成或安全回收。
    state->buffers.push_back(std::move(destination.buffer));
  }
  // 没有可写字节时不能发出有效拉取约定。
  if (UNLIKELY(capacity == 0)) {
    recordGuard.reportWithCode(StatusCode::kInvalidArg);
    return makeError(StatusCode::kInvalidArg, "empty explicit RDMA pull destination");
  }
  // 登记前补齐实际容量，供每段检查整笔声明大小。
  state->maxBytes = capacity;
  // 建好完整索引后再发布传输编号。
  auto result = prepare(std::move(state));
  // 登记失败不允许批量读继续发送这份布局。
  if (UNLIKELY(!result)) {
    recordGuard.reportWithCode(result.error().code());
    return result;
  }
  recordGuard.succ();
  // 批量读持有票据并把显式布局标记写入原请求。
  return result;
}

// 统一登记接收状态，使原业务请求和反向分段共享同一编号。
Result<RDMAPullReceiver::Ticket> RDMAPullReceiver::prepare(std::shared_ptr<State> state) {
  // 移动状态前取出将告知对端的总上限。
  const auto maxBytes = state->maxBytes;
  // 保留本次协商的单段容量。
  const auto maxSegmentBytes = state->maxSegmentBytes;
  // 仅编号已占用时重试，不替换其他传输。
  for (;;) {
    // 每轮生成新的候选传输编号。
    auto id = Uuid::random();
    // 将查重与插入置于表锁内，避免并发准备覆盖同一编号。
    std::lock_guard lock(mutex_);
    // 表中保留一份强引用，反向调用查表后可独立持有。
    auto [_, inserted] = states_.try_emplace(id, state);
    // 成功占用编号才向业务层交付票据。
    if (inserted) {
      // 在移动状态前保存寻址方式，供发送方选择对应接口。
      const bool explicitDestinationLayout = state->explicitDestinationLayout;
      // 票据持有状态并可回到当前接收服务执行完成或取消。
      return Ticket(shared_from_this(),
                    std::move(state),
                    // 只将编号、容量和布局约定放上线路，实际目标保留在本地。
                    RDMAPullRequest{id, maxSegmentBytes, maxBytes, explicitDestinationLayout});
    }
  }
}

// 注销入口后再标记取消，兼顾已经查到状态的反向协程。
void RDMAPullReceiver::cancel(const Uuid &id, const std::shared_ptr<State> &state) {
  {
    // 先锁编号表，移除期间不允许新的分段取得引用。
    std::lock_guard lock(mutex_);
    // 按票据中的原编号定位登记项。
    auto it = states_.find(id);
    // 编号和状态对象同时匹配才可删除，避免旧票据影响其他登记。
    if (it != states_.end() && it->second == state) {
      // 后续查表会得到未知传输，已有引用仍可完成清理。
      states_.erase(it);
    }
  }
  // 离开表锁后再锁单笔状态，与分段投递前检查互斥。
  std::lock_guard lock(state->mutex);
  // 尚未通过最后检查的读会放弃投递，已越过检查的读仍可能调用 post，但不能再提交进度。
  state->cancelled = true;
  // 丢弃已累积的字符串，直接目标另由回收路径接管。
  state->bytes.clear();
}

// 用原业务响应核对已接收的全部分段，只有验证通过才移交数据。
Result<RDMAPullData> RDMAPullReceiver::finish(const Uuid &id,
                                              const std::shared_ptr<State> &state,
                                              const RDMAPullResult &result) {
  auto recordGuard = rdmaPullFinishRecorder.record();
  {
    // 在表锁内确认此票据仍拥有最终结算权。
    std::lock_guard lock(mutex_);
    // 用本地票据编号查表，随后另行验证远端返回编号。
    auto it = states_.find(id);
    // 已取消、已完成或绑定不同对象的票据不能再次结算。
    if (it == states_.end() || it->second != state) {
      recordGuard.reportWithCode(StatusCode::kInvalidArg);
      return makeError(StatusCode::kInvalidArg, "RDMA pull receiver is not active");
    }
    // 先消费登记再做校验，失败后也不能凭同一登记补段重试。
    states_.erase(it);
  }

  // 在单笔锁内检查进度和转移目标，避免与分段收尾交错。
  std::lock_guard lock(state->mutex);
  // 已被取消的内容不能作为正常业务结果返回。
  if (state->cancelled) {
    recordGuard.reportWithCode(RPCCode::kRequestExpired);
    return makeError(RPCCode::kRequestExpired, "RDMA pull receiver was cancelled");
  }
  // 原响应应在所有段确认后到达，此时仍在途属于内部时序错误。
  if (state->inFlight) {
    recordGuard.reportWithCode(StatusCode::kFoundBug);
    return makeError(StatusCode::kFoundBug, "RDMA pull completed with an in-flight segment");
  }
  // 优先传回分配、准入或读批次留下的具体错误。
  if (state->error) {
    recordGuard.reportWithCode(state->error->code());
    return makeError(*state->error);
  }
  // 核对编号、累计字节数和段数，非空传输还必须兑现段头声明的总长。
  if (result.transferId != id || result.totalBytes != state->nextOffset || result.segmentCount != state->nextSequence ||
      (result.totalBytes != 0 && (!state->totalBytesSet || result.totalBytes != state->expectedTotalBytes))) {
    recordGuard.reportWithCode(StatusCode::kDataCorruption);
    // 不一致按数据损坏返回，禁止把部分接收当成完整响应。
    return makeError(StatusCode::kDataCorruption, "RDMA pull result does not match received segments");
  }

  // 顺序模式核对整串 CRC32C，显式模式交给 finishBatchReadRDMAPull 按逐项返回长度重建并比对布局。
  if (!state->explicitDestinationLayout) {
    // 两种顺序接收方式最终都产生一个整笔校验值。
    uint32_t actualChecksum = 0;
    // 没有自带缓冲区时有效输入就是逐段累积的字符串。
    if (state->buffers.empty()) {
      // 对实际接收的字节校验，压缩数据在解压前核对。
      actualChecksum = checksum(state->bytes);
    } else {
      // 分散的目标沿用连续字节串相同的校验初值。
      uint32_t running = ~0u;
      // 只计算响应声明的有效前缀，排除未写满的尾部容量。
      uint64_t remaining = result.totalBytes;
      // 按登记次序延续同一次校验，跨缓冲区不重置。
      for (const auto &buffer : state->buffers) {
        // 最后一块最多取尚未覆盖的有效字节数。
        auto length = std::min<uint64_t>(remaining, buffer.buffer().size());
        // 用当前注册区的有效部分更新累计值。
        running = crc32c::extend(running, buffer.buffer().ptr(), length);
        // 扣除已校验的前缀，供下一块截取。
        remaining -= length;
        // 覆盖整笔长度后立即停止，不读取多余目标。
        if (remaining == 0) {
          break;
        }
      }
      // 所有片段处理完后只取反一次，与发送方一致。
      actualChecksum = ~running;
    }
    // 内容不符时即使段数和长度正确也拒绝交付。
    if (actualChecksum != result.checksum) {
      recordGuard.reportWithCode(StatusCode::kDataCorruption);
      return makeError(StatusCode::kDataCorruption, "RDMA pull checksum mismatch");
    }
  }

  // 构造交付对象，以下移动均发生在单笔锁保护下。
  RDMAPullData data;
  // 暂存模式将整串数据移交给同步逻辑。
  data.bytes = std::move(state->bytes);
  // 直接模式把持有的目标连同底层存储引用一起交还。
  data.buffers = std::move(state->buffers);
  // 保留成功写入的区间顺序，供上层对照每项返回长度。
  data.destinations = std::move(state->destinations);
  // 用已核验的实际长度表示有效数据量。
  data.size = result.totalBytes;
  // 关闭已经移走数据的状态，防止此前查表成功的迟到调用再写入。
  state->cancelled = true;
  recordGuard.succ();
  // 交付核验后的结果，票据随后清除自身引用。
  return data;
}

// 反向服务每次接收一段源描述，主动读取并在清理切片后确认进度。
CoTryTask<RDMAPullSegmentRsp> RDMAPullReceiver::pull(serde::CallContext &ctx, const RDMAPullSegmentReq &req) {
  auto recordGuard = rdmaPullReceiveSegmentRecorder.record();
  // 没有连接或连接不支持远程读时，在查找票据前拒绝请求。
  if (UNLIKELY(!ctx.transport() || !ctx.transport()->ibSocket())) {
    recordGuard.reportWithCode(StatusCode::kInvalidArg);
    co_return makeError(StatusCode::kInvalidArg, "RDMA pull requires an RDMA transport");
  }

  // 用独立强引用跨越后续异步等待，票据注销不会销毁正在使用的状态。
  std::shared_ptr<State> state;
  {
    // 查表时与准备、取消和完成共用编号表锁。
    std::lock_guard lock(mutex_);
    // 按发送方回传的编号寻找本地预先准备的目标。
    auto it = states_.find(req.transferId);
    // 未登记或已经移除的编号不能触发远程读。
    if (it == states_.end()) {
      recordGuard.reportWithCode(StatusCode::kInvalidArg);
      co_return makeError(StatusCode::kInvalidArg, "unknown RDMA pull transfer");
    }
    // 先复制引用再释放表锁，避免等待网络时阻塞其他传输。
    state = it->second;
  }

  // 按源字节流顺序收集本段将要写入的本地切片。
  std::vector<RDMABuf> destinations;
  // 累加所有远端源区的长度，作为本段实际负载。
  uint64_t sourceBytes = 0;
  // 只有没有直接目标的普通模式才需暂存和复制。
  bool staging = false;
  {
    // 在单笔锁内完成状态检查、目标定位和在途占位，避免两段同时通过。
    std::lock_guard lock(state->mutex);
    // 已取消或发生过传输错误时拒绝后续请求，保留原失败原因。
    if (state->cancelled || state->error) {
      recordGuard.reportWithCode(RPCCode::kRequestExpired);
      co_return makeError(RPCCode::kRequestExpired, "RDMA pull transfer is no longer active");
    }
    // 空载荷应直接随原响应结算，不能用无源分段推进序号。
    if (req.sources.empty()) {
      recordGuard.reportWithCode(StatusCode::kInvalidArg);
      co_return makeError(StatusCode::kInvalidArg, "invalid RDMA pull source count");
    }
    // 遍历远端源描述，逐项确认长度可以安全累加。
    for (const auto &source : req.sources) {
      // 拒绝空地址、零长度和可能绕回的总字节数。
      if (!source.valid() || source.size() == 0 || std::numeric_limits<uint64_t>::max() - sourceBytes < source.size()) {
        recordGuard.reportWithCode(StatusCode::kInvalidArg);
        co_return makeError(StatusCode::kInvalidArg, "invalid RDMA pull source");
      }
      // 通过检查才把当前源长度计入段大小。
      sourceBytes += source.size();
    }
    // 拒绝并发、重复或跳段，还要验证单段上限、总容量和剩余范围。
    if (state->inFlight || req.sequence != state->nextSequence || req.offset != state->nextOffset || sourceBytes == 0 ||
        // 先验证偏移不超过总长，再用减法判断本段是否越过末尾。
        sourceBytes > state->maxSegmentBytes || req.totalBytes > state->maxBytes || req.offset > req.totalBytes ||
        sourceBytes > req.totalBytes - req.offset) {
      recordGuard.reportWithCode(StatusCode::kInvalidArg);
      // 段头非法时尚未占用在途位置，不会推动已接收进度。
      co_return makeError(StatusCode::kInvalidArg, "invalid RDMA pull segment");
    }
    // 后续段不能通过改变整笔长度绕开首次声明。
    if (state->totalBytesSet && state->expectedTotalBytes != req.totalBytes) {
      recordGuard.reportWithCode(StatusCode::kInvalidArg);
      co_return makeError(StatusCode::kInvalidArg, "RDMA pull total size changed");
    }
    // 段头通过就固定总量，即使随后布局校验失败，下一次段请求也不能改报总长。
    state->totalBytesSet = true;
    // 保存声明值供后续段及最终响应交叉核对。
    state->expectedTotalBytes = req.totalBytes;

    // 批量读由对端显式指定各目标的写入位置。
    if (state->explicitDestinationLayout) {
      // 目标总长度必须独立累加，源区和目标区不要求逐项对应。
      uint64_t totalDestinationBytes = 0;
      // 临时保存本段的编号、起点和排他终点，全部通过后才登记区间。
      std::vector<std::tuple<uint32_t, uint64_t, uint64_t>> ranges;
      // 按描述数量预留本段重叠检查所需的空间。
      ranges.reserve(req.destinations.size());
      // 按对端给出的顺序排列目标，决定连续源数据如何分散写入。
      for (const auto &destination : req.destinations) {
        // 把业务编号转换成本地登记位置，不能信任对端提供任意下标。
        auto index = state->destinationIndices.find(destination.destinationId);
        // 排除空区间和未知目标，再检查偏移、剩余容量及长度累加溢出。
        if (destination.length == 0 || index == state->destinationIndices.end() ||
            // 先确认起点可达，避免下行计算剩余空间时无符号下溢。
            destination.offset > state->buffers[index->second].buffer().size() ||
            destination.length > state->buffers[index->second].buffer().size() - destination.offset ||
            std::numeric_limits<uint64_t>::max() - totalDestinationBytes < destination.length) {
          recordGuard.reportWithCode(StatusCode::kInvalidArg);
          // 任一区间非法都放弃整段，不提交已收集的切片。
          co_return makeError(StatusCode::kInvalidArg, "invalid explicit RDMA pull destination span");
        }
        // 已核实长度不越界，可安全计算不包含在区间内的终点。
        const uint64_t end = destination.offset + destination.length;
        // 对本段已经接受的候选区间检查交集。
        auto overlaps = [&](const auto &range) {
          // 仅同一目标内起点分别小于对方终点才重叠，允许首尾相接。
          return destination.destinationId == std::get<0>(range) && destination.offset < std::get<2>(range) &&
                 std::get<1>(range) < end;
        };
        // 同时排除本段重复覆盖和对先前分段已登记范围的覆盖。
        if (std::any_of(ranges.begin(), ranges.end(), overlaps) ||
            // 历史区间已按目标编号分组，只需在对应组内比较偏移。
            std::any_of(state->destinationRanges[destination.destinationId].begin(),
                        state->destinationRanges[destination.destinationId].end(),
                        [&](const auto &range) { return destination.offset < range.second && range.first < end; })) {
          recordGuard.reportWithCode(StatusCode::kInvalidArg);
          // 拒绝覆盖已有内容，避免同一目标字节重复计入进度。
          co_return makeError(StatusCode::kInvalidArg, "overlapping explicit RDMA pull destination span");
        }
        // 记下本区间供本段后续目标比对。
        ranges.emplace_back(destination.destinationId, destination.offset, end);
        // 从本地注册区生成受限切片，远端只指定编号和相对范围。
        destinations.push_back(state->buffers[index->second].buffer().subrange(destination.offset, destination.length));
        // 累加本段可承接的目标字节数。
        totalDestinationBytes += destination.length;
      }
      // 源和目标必须恰好等长，不能丢弃尾部或留下未写的目标。
      if (totalDestinationBytes != sourceBytes) {
        recordGuard.reportWithCode(StatusCode::kInvalidArg);
        co_return makeError(StatusCode::kInvalidArg, "RDMA pull destination size does not match source");
      }
      // 整段布局通过后才把各候选区间转入跨段记录。
      for (const auto &[id, begin, end] : ranges) {
        // 以编号分别保存半开区间，后续读失败会封闭整笔传输。
        state->destinationRanges[id].emplace_back(begin, end);
      }
    // 顺序模式不接受对端另行指定写入位置。
    } else if (!req.destinations.empty()) {
      recordGuard.reportWithCode(StatusCode::kInvalidArg);
      co_return makeError(StatusCode::kInvalidArg, "unexpected explicit RDMA pull destination layout");
    // 有自带目标时按整条逻辑流偏移定位本段起点。
    } else if (!state->buffers.empty()) {
      // 初始跳过量等于此前已确认的字节数。
      uint64_t skip = req.offset;
      // 当前段还需安排全部源数据的落点。
      uint64_t remaining = sourceBytes;
      // 依次跨过已填满的目标，再从剩余空间切出本段所需部分。
      for (auto &owned : state->buffers) {
        // 起点恰在缓冲区尾部时也应从下一块开始。
        if (skip >= owned.buffer().size()) {
          // 将全局偏移缩减为后续缓冲区中的相对偏移。
          skip -= owned.buffer().size();
          // 完全跳过的块不产生读目标。
          continue;
        }
        // 当前块只取未跳过的空间和本段剩余量中的较小值。
        auto length = std::min<uint64_t>(remaining, owned.buffer().size() - skip);
        // 切片共享原注册区，直接写入最终目标。
        destinations.push_back(owned.buffer().subrange(skip, length));
        // 扣除已安排的字节数，余量由下一块承接。
        remaining -= length;
        // 只有命中的第一块可能从中间开始，之后均从块首写入。
        skip = 0;
        // 已安排完所有源字节就停止遍历，保留尾部容量。
        if (remaining == 0) {
          break;
        }
      }
      // 耗尽目标仍有数据未安排时拒绝整个分段。
      if (remaining != 0) {
        // 保持无在途状态，本次不会进入异步投递。
        state->inFlight = false;
        recordGuard.reportWithCode(StatusCode::kInvalidArg);
        co_return makeError(StatusCode::kInvalidArg, "RDMA pull segment exceeds owned destination");
      }
    } else {
      // 普通字符串不能直接作为注册区，稍后从接收池借一块。
      staging = true;
    }
    // 在释放单笔锁前认领本段，使并发分段和取消方都能看到它。
    state->inFlight = true;
  }

  // 异步阶段失败统一走末尾清理，避免早退遗留在途标记。
  std::optional<Status> transferError;
  // 暂存读成功后先复制到局部字符串，确认未取消才追加。
  std::string received;
  {
    // 局部持有借出的暂存块，读批次使用其有效前缀。
    RDMABuf stagingBuffer;
    // 已有直接目标的请求绕过池分配。
    if (staging) {
      auto allocateGuard = rdmaPullAllocateDestinationRecorder.record();
      // 在单笔锁外按接收端配置等待可用的注册缓冲区。
      stagingBuffer = co_await pool_->allocate(config_.post_timeout());
      // 池未能交付缓冲区时跳过构造与投递。
      if (UNLIKELY(!stagingBuffer)) {
        allocateGuard.reportWithCode(RPCCode::kRDMANoBuf);
        // 记录无缓冲区错误，仍须走公共收尾唤醒可能的取消方。
        transferError = Status(RPCCode::kRDMANoBuf, "RDMA pull destination pool exhausted");
      } else {
        allocateGuard.succ();
        // 只暴露本段所需前缀，避免把池块剩余部分也计入读长度。
        destinations.push_back(stagingBuffer.first(sourceBytes));
      }
    }

    // 分配阶段成功后才需要检查等待期间是否收到取消。
    if (!transferError) {
      // 与取消方同步读取，避免无谓地组批和排队。
      std::lock_guard lock(state->mutex);
      // 已取消时即使已取得暂存区也不再申请读许可。
      if (state->cancelled) {
        // 保留过期结果并通过公共路径释放暂存区。
        transferError = Status(RPCCode::kRequestExpired, "RDMA pull transfer was cancelled");
      }
    }

    // 只有目标可用且仍未观察到取消才能建立读批次。
    if (!transferError) {
      // 基于反向请求的连接创建读批次，此时尚未向网卡投递。
      auto read = ctx.readTransmission();
      // 目标下标在多个源之间延续，允许源与目标边界不对齐。
      size_t destinationIndex = 0;
      // 跟踪当前目标切片已分配给先前源的字节数。
      size_t destinationOffset = 0;
      // 逐个远端源生成对应的一组本地分散写入切片。
      for (const auto &source : req.sources) {
        // 每个源都必须被下面的目标列表完整覆盖。
        size_t remaining = source.size();
        // 仅收集当前源对应的本地片段，稍后交给批次保存引用。
        std::vector<RDMABuf> sourceDestinations;
        // 当前源尚有字节时继续填充本目标或跨到下一目标。
        while (remaining != 0) {
          // 已无可用目标时不能继续索引，整批都不应提交。
          if (UNLIKELY(destinationIndex >= destinations.size())) {
            // 保存布局不足错误，退出当前源的切片循环。
            transferError = Status(StatusCode::kInvalidArg, "RDMA pull destination layout is incomplete");
            break;
          }
          // 借用尚未填满的目标，下一源可能继续使用它。
          const auto &destination = destinations[destinationIndex];
          // 在当前源末尾和当前目标末尾中先遇到哪个就切到哪个。
          auto length = std::min(remaining, destination.size() - destinationOffset);
          // 本地子视图只覆盖分配给当前远端源的范围。
          sourceDestinations.push_back(destination.subrange(destinationOffset, length));
          // 推进目标内游标，防止下一源从头覆盖。
          destinationOffset += length;
          // 减少本源尚未分配的长度。
          remaining -= length;
          // 当前切片刚好填满时切换目标。
          if (destinationOffset == destination.size()) {
            // 下一次切片使用后一个目标。
            ++destinationIndex;
            // 新目标从首字节开始承接数据。
            destinationOffset = 0;
          }
        }
        // 组装失败时退出外层源循环，不把部分目标加入批次。
        if (transferError) {
          break;
        }
        // 底层按对端设备查远端键，按每个工作请求允许的最大散布聚集项数拆分并保留本地切片。
        auto addResult = read.add(source, sourceDestinations);
        // 远端键缺失、切片非法或消息过大都会导致组批失败。
        if (UNLIKELY(!addResult)) {
          // 保留底层错误，已添加的部分请求也不会投递。
          transferError = std::move(addResult.error());
          break;
        }
      }
      // 所有源处理完后必须恰好耗尽目标，不能停在某个切片中间。
      if (!transferError && UNLIKELY(destinationIndex != destinations.size() || destinationOffset != 0)) {
        // 有多余目标说明本次映射并未完全匹配。
        transferError = Status(StatusCode::kInvalidArg, "RDMA pull destination layout has trailing bytes");
      }
      // 只有完整组批后才为确切的传输字节数申请许可。
      if (!transferError) {
        // 默认以本端投递超时作为本阶段准入预算。
        auto admissionTimeout = config_.post_timeout();
        // 反向请求提供截止信息时还要考虑已消耗的处理时间。
        if (auto remaining = ctx.remainingTime()) {
          // 按反向分段请求自接收起的剩余预算缩短准入等待，原业务有时限时发送端已先裁剪反向预算。
          admissionTimeout = std::min(admissionTimeout, *remaining);
        }
        auto admissionGuard = rdmaPullReadAdmissionRecorder.record();
        // 使用实际承载该反向请求的本地端口选择入站预算。
        const auto &port = ctx.transport()->ibSocket()->port();
        // 锁外等待带宽和并发名额，守卫持续覆盖后续读批次。
        auto rdmaGuard =
            co_await rdmaControl_->acquireRead(port.dev()->id(), port.portNum(), read.totalBytes(), admissionTimeout);
        // 未能获准时不标记已投递，也不调用底层读。
        if (!rdmaGuard) {
          admissionGuard.reportWithCode(rdmaGuard.error().code());
          // 将准入错误交给统一收尾路径记入当前传输。
          transferError = std::move(rdmaGuard.error());
        } else {
          admissionGuard.succ();
          {
            // 与限时回收共用同一把锁，原子决定取消优先还是进入投递阶段。
            std::lock_guard lock(state->mutex);
            // 排队期间票据可能已撤销或反向调用已到期，获准后再检查一次。
            if (state->cancelled || ctx.isExpired()) {
              // 不再投递，离开作用域时由守卫归还刚取得的并发名额。
              transferError = Status(RPCCode::kRequestExpired, "RDMA pull transfer expired before admission");
            } else {
              // 在实际调用前标出可能访问目标的阶段，回收方此后必须等待清理。
              state->rdmaPosted = true;
              // 保存连接供宽限期耗尽时使其失效并尝试中止队列对。
              state->transport = ctx.transport();
            }
          }
          // 只有通过最后一次检查才允许在锁外发起读。
          if (!transferError) {
            auto postGuard = rdmaPullReadPostRecorder.record();
            // 投递重新取本端超时，底层若只投出部分请求也要等排空完成，不能按准入剩余时间回收。
            auto postResult = co_await read.post(config_.post_timeout());
            // 读批次失败时不发布任何成功进度，即使部分目标已被写入。
            if (UNLIKELY(!postResult)) {
              postGuard.reportWithCode(postResult.error().code());
              // 把底层读错误留给分段响应和后续整笔校验。
              transferError = std::move(postResult.error());
            // 暂存模式要在池块归还前复制有效内容。
            } else if (staging) {
              postGuard.succ();
              // 按精确长度复制二进制数据，保留其中的零字节。
              received.assign(reinterpret_cast<const char *>(destinations.front().ptr()), destinations.front().size());
            } else {
              // 直接模式的数据已写入目标，无需再经过字符串。
              postGuard.succ();
            }
          }
        }
      }
    }
  }
  // 读批次已析构，再释放局部目标切片，随后才能清除在途标记。
  destinations.clear();  // Drop every in-flight slice before returning logical ownership.

  // 留存锁内观察到的取消状态，决定锁外是否发完成信号。
  bool cancelled = false;
  {
    // 在同一临界区结束在途状态并决定本段是否可计入进度。
    std::lock_guard lock(state->mutex);
    // 后续分段可以在解锁后重新核对序号，普通回收也无需再等待。
    state->inFlight = false;
    // 投递窗口已结束，限时回收无需再触发连接错误。
    state->rdmaPosted = false;
    // 放弃为强制回收保留的连接引用。
    state->transport.reset();
    // 只保留首个传输错误，避免后续路径覆盖原始原因。
    if (transferError && !state->error) {
      // 后续分段只收到请求过期，若原响应仍触发 finish 则返回这里保存的具体错误。
      state->error = *transferError;
    }
    // 在锁内读取撤销结果，避免与发布进度之间插入取消。
    cancelled = state->cancelled;
    // 只有读成功且票据未撤销才对整笔传输提交本段。
    if (!transferError && !cancelled) {
      // 顺序暂存路径需要累积已脱离池块的数据。
      if (staging) {
        // 按段序追加，最终校验覆盖完整字节串。
        state->bytes.append(received);
      }
      // 显式模式另记实际写入布局，供原业务响应核对。
      if (state->explicitDestinationLayout) {
        // 沿本次写入顺序逐项延续上一个已提交的区间。
        for (const auto &destination : req.destinations) {
          // 仅同一目标、地址连续且合并长度仍能表示时才合并。
          if (!state->destinations.empty() && state->destinations.back().destinationId == destination.destinationId &&
              state->destinations.back().offset + state->destinations.back().length == destination.offset &&
              uint64_t{state->destinations.back().length} + destination.length <= UINT32_MAX) {
            // 扩展最后一项，消除分段边界对业务布局的影响。
            state->destinations.back().length += destination.length;
          } else {
            // 首项、不相邻或过长的区间独立保留。
            state->destinations.push_back(destination);
          }
        }
      }
      // 成功提交后下一次只接受紧随其后的序号。
      ++state->nextSequence;
      // 以实际源字节数推进逻辑偏移，供下一段与最终汇总核对。
      state->nextOffset += sourceBytes;
    }
  }
  // 只有取消方可能等待此信号，正常分段不能提前触发一次性通知。
  if (cancelled) {
    // 状态已清理且已解锁，唤醒等待取回目标的票据。
    state->inFlightDone.post();
  }
  // 传输失败与取消同时出现时优先回传具体传输错误。
  if (transferError) {
    recordGuard.reportWithCode(transferError->code());
    // 反向调用失败使发送方停止后续段，不生成完整成功汇总。
    co_return makeError(std::move(*transferError));
  }
  // 没有底层错误但已取消时也不向对端确认成功。
  if (cancelled) {
    recordGuard.reportWithCode(RPCCode::kRequestExpired);
    // 通知发送方本次票据已过期，已读内容不再交付。
    co_return makeError(RPCCode::kRequestExpired, "RDMA pull transfer was cancelled");
  }

  recordGuard.succ();
  // 单段确认发出时本地进度已经提交，原业务响应仍承担最终核验。
  co_return RDMAPullSegmentRsp{};
}

// 业务请求提前退出时自动注销尚未完成的传输，不在析构中等待网络。
RDMAPullReceiver::Ticket::~Ticket() { cancel(); }

// 移动构造把唯一收尾责任交给新票据。
RDMAPullReceiver::Ticket::Ticket(Ticket &&other) noexcept
    // 转移用于访问接收服务的弱引用。
    : receiver_(std::move(other.receiver_)),
      // 接管登记状态，原票据不再持有目标。
      state_(std::move(other.state_)),
      // 取走线上约定并清空源编号，避免原票据仍被识别为有效。
      request_(std::exchange(other.request_, {})) {}

// 移动赋值允许复用业务侧票据变量承接另一次准备结果。
RDMAPullReceiver::Ticket &RDMAPullReceiver::Ticket::operator=(Ticket &&other) noexcept {
  // 自移动时不应撤销当前传输。
  if (this != &other) {
    // 在覆盖引用前注销原票据，避免表中遗留无人完成的状态。
    cancel();
    // 后续取消应回到新传输所属的服务。
    receiver_ = std::move(other.receiver_);
    // 新票据接手状态及其中的缓冲区。
    state_ = std::move(other.state_);
    // 将业务请求信息与状态一并转移，原票据恢复为空。
    request_ = std::exchange(other.request_, {});
  }
  return *this;
}

// 用本地保存的传输编号和对端汇总完成一次交付。
Result<RDMAPullData> RDMAPullReceiver::Ticket::finish(const RDMAPullResult &result) {
  // 先临时延长接收服务寿命，避免校验期间服务析构。
  auto receiver = receiver_.lock();
  // 服务已销毁或票据已经失效时不能查表结算。
  if (!receiver || !state_) {
    return makeError(StatusCode::kInvalidArg, "invalid RDMA pull ticket");
  }
  // 以票据自身编号定位状态，对端编号只作为待核对的结果字段。
  auto data = receiver->finish(request_.transferId, state_, result);
  // 核验失败时登记已移除，保留票据让 sendReadBatch 在返回或传播异常前回收目标。
  if (data) {
    // 交付后析构无需再访问接收服务。
    receiver_.reset();
    // 数据已转交返回值，票据不再保留空状态。
    state_.reset();
    // 清空请求使批量读清理逻辑跳过已完成传输。
    request_ = {};
  }
  // 把交付数据或原始校验错误返回业务层。
  return data;
}

// 无宽限期版本在取消后等待整个分段退出，包括分配和准入阶段。
CoTask<std::vector<OwnedRDMABuffer>> RDMAPullReceiver::Ticket::cancelAndTakeOwned() {
  // 空票据没有可取回的目标，直接返回空集合。
  if (!state_) {
    co_return std::vector<OwnedRDMABuffer>{};
  }
  // 协程挂起期间单独保留状态和完成信号。
  auto state = state_;
  // 服务仍在时先通过编号表撤销对外入口。
  if (auto receiver = receiver_.lock()) {
    // 注销并标记取消，阻止之后的分段进入。
    receiver->cancel(request_.transferId, state);
  } else {
    // 服务已销毁时仍要与持有该状态的协程协调。
    std::lock_guard lock(state->mutex);
    // 直接关闭本地状态，阻止后续进度提交。
    state->cancelled = true;
    // 丢弃无需交付的暂存数据，保留直接目标。
    state->bytes.clear();
  }
  // 用局部快照决定解锁后是否等待。
  bool wait = false;
  {
    // 与分段收尾在相同锁下观察在途标记。
    std::lock_guard lock(state->mutex);
    // 取消已经生效，若此时空闲就不会再接纳新段。
    wait = state->inFlight;
  }
  // 已有分段仍可能持有切片，需要等其释放。
  if (wait) {
    // 屏蔽外部取消，直到分段清理方发出完成通知才继续取回目标。
    co_await folly::coro::co_withCancellation(folly::CancellationToken{}, state->inFlightDone);
  }
  // 在临界区外准备承接所有权的容器。
  std::vector<OwnedRDMABuffer> buffers;
  {
    // 重新取得状态锁，确保目标移动与收尾互斥。
    std::lock_guard lock(state->mutex);
    // 整组移走目标，保留底层存储引用供调用方复用。
    buffers = std::move(state->buffers);
  }
  // 断开服务关联，后续析构不再注销。
  receiver_.reset();
  // 释放票据持有的状态引用。
  state_.reset();
  // 复位原请求以标明回收完成。
  request_ = {};
  // 返回的是可回收目标，内容不作为成功读取结果交付。
  co_return buffers;
}

// 批量读失败时先撤销请求，仅对已进入投递阶段的读给予自然收尾时间。
CoTask<std::vector<OwnedRDMABuffer>> RDMAPullReceiver::Ticket::cancelAndTakeOwned(Duration reclaimTimeout) {
  // 已完成或已移走的票据无需再次回收。
  if (!state_) {
    co_return std::vector<OwnedRDMABuffer>{};
  }
  // 独立引用使状态在撤销登记和轮询期间保持有效。
  auto state = state_;
  // 接收服务仍在时由它同步移除编号和关闭状态。
  if (auto receiver = receiver_.lock()) {
    // 先置取消标记，使尚在等待准入的协程无法越过投递前检查。
    receiver->cancel(request_.transferId, state);
  } else {
    // 服务已消失时直接在单笔锁内完成同样的取消标记。
    std::lock_guard lock(state->mutex);
    // 与投递前的最后检查互斥，保证之后不再开启投递窗口。
    state->cancelled = true;
    // 放弃尚未交付的字符串，不清空待取回的注册区。
    state->bytes.clear();
  }

  // 宽限期从完成取消开始计算，到期仅触发强制处置。
  auto deadline = RelativeTime::now() + reclaimTimeout;
  // 暂存可能需要中断的连接，避免使用未保活的套接字。
  TransportPtr transport;
  // 轮询已进入投递阶段的读，直至自然结束或转入强制收尾。
  for (;;) {
    {
      // 与投递和清理共用状态锁，成对读取标记与连接。
      std::lock_guard lock(state->mutex);
      // 只要尚未越过投递前检查，即使正在等待准入，取消标记也足以阻止后续投递。
      if (!state->rdmaPosted) {
        // 此路径无需等待仍可能处于组批阶段的协程。
        break;
      }
      // 在锁内取得当前读对应的连接引用。
      transport = state->transport;
    }
    // 到期后才考虑中断连接，让正常完成有机会先发生。
    if (RelativeTime::now() >= deadline) {
      {
        // 重新进入临界区，排除检查时间时读已完成的竞态。
        std::lock_guard lock(state->mutex);
        // 若完成方刚清除标记，不应再使共享连接失效。
        if (!state->rdmaPosted) {
          // 已自然收尾，可直接转移目标。
          break;
        }
        // 以复查时的连接为准执行强制处置。
        transport = state->transport;
        // 存在连接时才可尝试中止其底层操作。
        if (transport) {
          // 先将传输标为失效，避免继续作为正常连接使用。
          transport->invalidate();
          // 只有仍能取得底层套接字时才操作队列对。
          if (auto *ibSocket = transport->ibSocket()) {
            // 此处不检查切换结果，即使驱动置错失败也要等分段协程释放切片并通知。
            ibSocket->forceQpError();
          }
        }
      }
      // 放开状态锁并屏蔽外部取消，必须等在途协程清理完毕才能交回目标。
      co_await folly::coro::co_withCancellation(folly::CancellationToken{}, state->inFlightDone);
      // 完成通知已经覆盖本次在途读，无需继续轮询。
      break;
    }
    // 宽限期内在锁外等待一毫秒，外部取消不能跳过回收检查。
    co_await folly::coro::co_withCancellation(folly::CancellationToken{}, folly::coro::sleep(1_ms));
  }

  // 准备接管已不会再被新投递写入的目标集合。
  std::vector<OwnedRDMABuffer> buffers;
  {
    // 与分段状态更新互斥地取走目标所有权。
    std::lock_guard lock(state->mutex);
    // 未投递的协程即使仍持切片，也会在投递前看到取消标记。
    buffers = std::move(state->buffers);
  }
  // 回收后不再需要访问原服务。
  receiver_.reset();
  // 释放票据引用，尚在退出的协程可独立持有状态。
  state_.reset();
  // 清空传输编号，避免上层重复回收。
  request_ = {};
  // 向调用者交还缓冲区，取消时不承诺其内容完整。
  co_return buffers;
}

// 非等待式取消供析构和移动覆盖使用，不提供目标复用的完成信号。
void RDMAPullReceiver::Ticket::cancel() {
  // 仅服务仍在且票据有效时才尝试注销登记。
  if (auto receiver = receiver_.lock(); receiver && state_) {
    // 通知接收状态关闭，已在途的分段自行释放引用。
    receiver->cancel(request_.transferId, state_);
  }
  // 清掉服务弱引用，使重复取消无需访问服务。
  receiver_.reset();
  // 票据放弃状态，尚未退出的反向协程继续保活其所需资源。
  state_.reset();
  // 将对外可见的请求恢复为无效值。
  request_ = {};
}

// 存储服务为需要复制的同步元数据准备源缓冲池。
RDMAPullSender::RDMAPullSender(const RDMAPullConfig &config)
    // 借用配置，发送每一段时重新核对超时预算。
    : config_(config),
      // 创建远端可读取的注册区池，借用源区的批量读不使用它。
      pool_(RDMABufPool::create(config_.buffer_size(), config_.buffer_count())),
      // 监听配置变化但限制池容量调整方向。
      configGuard_(config_.addCallbackGuard([this] {
        // A timed-out client may still be reading a recycled source buffer. Keep
        // all source MRs registered until shutdown; only pool growth is safe.
        // 超时的对端可能仍使用旧远端键，缩容可能过早注销源内存。
        if (config_.buffer_count() > pool_->bufCnt()) {
          // 仅增加池容量，保留原有注册区。
          pool_->setBufCnt(config_.buffer_count());
        }
      })) {}

// 用原请求所在连接反向发出一段描述，等待接收方读完并确认。
CoTryTask<void> RDMAPullSender::sendSegment(serde::CallContext &ctx,
                                            const RDMAPullRequest &request,
                                            std::vector<RDMARemoteBuf> sources,
                                            std::vector<RDMAPullDestinationSpan> destinations,
                                            uint64_t sequence,
                                            uint64_t offset,
                                            uint64_t totalBytes) {
  auto recordGuard = rdmaPullSendSegmentRecorder.record();
  // 原请求已经超时时不再向接收方公布源描述。
  if (UNLIKELY(ctx.isExpired())) {
    recordGuard.reportWithCode(RPCCode::kRequestExpired);
    co_return makeError(RPCCode::kRequestExpired, "RDMA pull source request expired");
  }
  // 每段先采用发送侧反向调用的最大等待时间。
  auto timeout = config_.reverse_rpc_timeout();
  // 原业务请求有时间戳和有效时限时再限制单段等待。
  if (auto remaining = ctx.remainingTime()) {
    // 反向请求不能取得超过原调用剩余时间的预算。
    timeout = std::min(timeout, *remaining);
  }
  // 两次检查之间预算可能耗尽，零值不能继续作为无期限调用发出。
  if (UNLIKELY(timeout == Duration::zero())) {
    recordGuard.reportWithCode(RPCCode::kRequestExpired);
    co_return makeError(RPCCode::kRequestExpired, "RDMA pull source request expired");
  }

  // 组装本段反向调用所需的逻辑进度和远端可读范围。
  RDMAPullSegmentReq req;
  // 沿用接收方签发的编号以查找本地目标。
  req.transferId = request.transferId;
  // 按发送顺序填写从零开始的段号。
  req.sequence = sequence;
  // 偏移按整笔源字节流计算，与单个注册区的偏移无关。
  req.offset = offset;
  // 每段重复携带总量，接收方据此检查前后一致性。
  req.totalBytes = totalBytes;
  // 转移源描述列表，实际源内存仍由外层发送协程或调用者持有。
  req.sources = std::move(sources);
  // 显式模式携带编号区间，顺序模式传入空列表。
  req.destinations = std::move(destinations);

  // 反向调用使用独立请求选项，不更改原业务调用。
  UserRequestOptions options;
  // 使用刚按原请求剩余时间裁剪的时限。
  options.timeout = timeout;
  // 反向调用超时不要求网络层立即关闭原业务连接。
  options.closeTransportOnTimeout = false;
  // 为反向调用提供时间戳，接收方可据其判断请求是否过期。
  serde::Timestamp timestamp;
  // 在原传输上交换调用角色，无需另行选择对端地址。
  serde::ClientContext reverseCtx(ctx.transport());
  // 等待客户端主动读取并提交本段结果，发出描述本身不算成功。
  auto result = co_await RDMAPull<>::pull(reverseCtx, req, &options, &timestamp);
  // 任一反向错误都终止当前发送流程，不在这里重发同一段。
  if (UNLIKELY(!result)) {
    recordGuard.reportWithCode(result.error().code());
    // 把对端拒绝或通信失败传回原业务请求。
    co_return makeError(std::move(result.error()));
  }
  recordGuard.succ();
  // 当前段已确认，外层才可继续发送或返回汇总。
  co_return Void{};
}

// 同步元数据以普通字节串传入，按协商容量分段中转到注册区。
CoTryTask<RDMAPullResult> RDMAPullSender::send(serde::CallContext &ctx,
                                               const RDMAPullRequest &request,
                                               std::string_view bytes) {
  auto recordGuard = rdmaPullSendRecorder.record();
  // 仅接受有效的顺序请求和支持远程读的连接。
  if (UNLIKELY(!request.valid() || request.explicitDestinationLayout || !ctx.transport() ||
               !ctx.transport()->ibSocket())) {
    recordGuard.reportWithCode(StatusCode::kInvalidArg);
    co_return makeError(StatusCode::kInvalidArg, "invalid RDMA pull request or transport");
  }
  // 取接收方容量与发送端整笔限制中的较小值。
  auto maxTotalBytes = std::min<uint64_t>(request.maxTotalBytes, config_.max_transfer_size());
  // 超限时在发布首段前拒绝，避免只传出部分数据。
  if (UNLIKELY(bytes.size() > maxTotalBytes)) {
    recordGuard.reportWithCode(StatusCode::kInvalidArg);
    co_return makeError(StatusCode::kInvalidArg, "RDMA pull payload exceeds receiver limit");
  }

  // 段长同时受发送配置、源池块、接收上限和协议长度约束。
  const auto segmentBytes = std::min<size_t>({size_t(config_.segment_size()),
                                              size_t(config_.buffer_size()),
                                              size_t(request.maxSegmentBytes),
                                              size_t(UINT32_MAX)});
  // 零段长会使偏移无法前进，必须在循环前拒绝。
  if (UNLIKELY(segmentBytes == 0)) {
    recordGuard.reportWithCode(StatusCode::kInvalidArg);
    co_return makeError(StatusCode::kInvalidArg, "invalid RDMA pull segment size");
  }

  // 序号从零开始，循环结束时恰为成功确认的段数。
  uint64_t sequence = 0;
  // 按字节偏移依次发送，每段等待确认后才进入下一轮，空串跳过循环。
  for (uint64_t offset = 0; offset < bytes.size(); offset += segmentBytes, ++sequence) {
    // 每轮重新给源池分配设置等待上限。
    auto timeout = config_.reverse_rpc_timeout();
    // 原请求有时限时把此前分段耗时计入预算。
    if (auto remaining = ctx.remainingTime()) {
      // 本次等待最多用掉剩余的原请求时间。
      timeout = std::min(timeout, *remaining);
    }
    // 已无时间时不再申请或公布新的源区。
    if (UNLIKELY(timeout == Duration::zero())) {
      recordGuard.reportWithCode(RPCCode::kRequestExpired);
      co_return makeError(RPCCode::kRequestExpired, "RDMA pull source request expired");
    }
    // 尾段可能不足一个池块，只复制实际剩余长度。
    auto length = std::min<size_t>(segmentBytes, bytes.size() - offset);
    auto allocateGuard = rdmaPullAllocateSourceRecorder.record();
    // 等待取得可供远端读取的注册区，局部引用跨越反向调用。
    auto source = co_await pool_->allocate(timeout);
    // 分配未成功时不能用原始字符串地址替代注册区。
    if (UNLIKELY(!source)) {
      allocateGuard.reportWithCode(RPCCode::kRDMANoBuf);
      recordGuard.reportWithCode(RPCCode::kRDMANoBuf);
      // 将源池耗尽报告给原调用者，已确认段不构成成功汇总。
      co_return makeError(RPCCode::kRDMANoBuf, "RDMA pull source pool exhausted");
    }
    allocateGuard.succ();
    // 按当前逻辑偏移复制原始数据，保留二进制内容。
    std::memcpy(source.ptr(), bytes.data() + offset, length);
    // 仅公布有效前缀，反向调用超时也会归还池块，因此发送池只扩容以保留旧注册区。
    auto segmentResult =
        co_await sendSegment(ctx, request, {source.toRemoteBuf(0, length)}, {}, sequence, offset, bytes.size());
    // 分段失败时停止发送，原请求不能携带成功结果。
    if (UNLIKELY(!segmentResult)) {
      recordGuard.reportWithCode(segmentResult.error().code());
      // 沿用反向调用的错误交给同步流程处理。
      co_return makeError(std::move(segmentResult.error()));
    }
  }

  // 按完整线上字节串计算校验值，若已压缩则覆盖压缩内容。
  auto crc = checksum(bytes);
  recordGuard.succ();
  // 返回原编号、实际总长、确认段数和校验值，空串段数为零。
  co_return RDMAPullResult{request.transferId, bytes.size(), sequence, crc};
}

// 顺序借用调用者已注册的源缓冲区，无需复制到发送池。
CoTryTask<RDMAPullResult> RDMAPullSender::sendBorrowed(serde::CallContext &ctx,
                                                       const RDMAPullRequest &request,
                                                       std::span<const RDMABuf> buffers) {
  auto recordGuard = rdmaPullSendBorrowedRecorder.record();
  // 此入口不携带目标区间，只能处理有效顺序约定和远程读连接。
  if (UNLIKELY(!request.valid() || request.explicitDestinationLayout || !ctx.transport() ||
               !ctx.transport()->ibSocket())) {
    recordGuard.reportWithCode(StatusCode::kInvalidArg);
    co_return makeError(StatusCode::kInvalidArg, "invalid RDMA pull request or transport");
  }

  // 在公布首段前先计算完整逻辑长度。
  uint64_t totalBytes = 0;
  // 所有源共享一次校验过程，源边界不重置初值。
  uint32_t runningChecksum = ~0u;
  // 按后续发送顺序遍历源区，预先取得总长和校验值。
  for (const auto &source : buffers) {
    // 无效注册区或总长度溢出时禁止继续发送。
    if (UNLIKELY(!source.valid() || std::numeric_limits<uint64_t>::max() - totalBytes < source.size())) {
      recordGuard.reportWithCode(StatusCode::kInvalidArg);
      co_return makeError(StatusCode::kInvalidArg, "invalid borrowed RDMA pull source");
    }
    // 将本源计入每个分段都会声明的总字节数。
    totalBytes += source.size();
    // 在前一源的校验状态上继续计算，最后统一取反。
    runningChecksum = crc32c::extend(runningChecksum, source.ptr(), source.size());
  }
  // 用双方允许的较小总量限制本次借用传输。
  auto maxTotalBytes = std::min<uint64_t>(request.maxTotalBytes, config_.max_transfer_size());
  // 即使各源单独有效，合计超限也不能发出首段。
  if (UNLIKELY(totalBytes > maxTotalBytes)) {
    recordGuard.reportWithCode(StatusCode::kInvalidArg);
    co_return makeError(StatusCode::kInvalidArg, "RDMA pull payload exceeds receiver limit");
  }

  // 借用路径仍采用普通分段限制，包括本端池块大小和对端段长。
  const auto segmentBytes = std::min<size_t>({size_t(config_.segment_size()),
                                              size_t(config_.buffer_size()),
                                              size_t(request.maxSegmentBytes),
                                              size_t(UINT32_MAX)});
  // 无有效段长时无法推进源内游标。
  if (UNLIKELY(segmentBytes == 0)) {
    recordGuard.reportWithCode(StatusCode::kInvalidArg);
    co_return makeError(StatusCode::kInvalidArg, "invalid RDMA pull segment size");
  }

  // 全部源区共用连续的段号。
  uint64_t sequence = 0;
  // 逻辑偏移跨源累积，不能在切换源时归零。
  uint64_t logicalOffset = 0;
  // 按计算校验值时的次序发送各注册区。
  for (const auto &source : buffers) {
    // 每个源单独从零切片，零长源不会发出请求。
    for (size_t sourceOffset = 0; sourceOffset < source.size();) {
      // 单段不能跨过当前源末尾。
      auto length = std::min(segmentBytes, source.size() - sourceOffset);
      // 沿原连接等待本次源切片被接收端读完。
      auto segmentResult = co_await sendSegment(ctx,
                                                request,
                                                // 直接生成源内子区间的远端描述，调用者继续保活注册区。
                                                {source.toRemoteBuf(sourceOffset, length)},
                                                {},
                                                // 使用当前段号后递增，失败即退出而不复用段号。
                                                sequence++,
                                                logicalOffset,
                                                totalBytes);
      // 反向调用失败时不再推进源内或逻辑偏移。
      if (UNLIKELY(!segmentResult)) {
        recordGuard.reportWithCode(segmentResult.error().code());
        // 把本段错误返回给源区持有者。
        co_return makeError(std::move(segmentResult.error()));
      }
      // 下一段从当前源的未发送位置开始。
      sourceOffset += length;
      // 同步推进接收方用于定位顺序目标的全局偏移。
      logicalOffset += length;
    }
  }

  recordGuard.succ();
  // 用累计段数和整条源字节流的校验值生成最终响应字段。
  co_return RDMAPullResult{request.transferId, totalBytes, sequence, ~runningChecksum};
}

// 批量读一次公布借用的全部源区和实际写入区间，允许源区合并后与目标数量不同。
CoTryTask<RDMAPullResult> RDMAPullSender::sendBorrowedExplicit(serde::CallContext &ctx,
                                                               const RDMAPullRequest &request,
                                                               std::span<const RDMABuf> buffers,
                                                               std::span<const RDMAPullDestinationSpan> destinations) {
  auto recordGuard = rdmaPullSendBorrowedRecorder.record();
  // 只有接收方明确登记了按编号寻址的目标且连接支持远程读才可使用。
  if (UNLIKELY(!request.valid() || !request.explicitDestinationLayout || !ctx.transport() ||
               !ctx.transport()->ibSocket())) {
    recordGuard.reportWithCode(StatusCode::kInvalidArg);
    co_return makeError(StatusCode::kInvalidArg, "invalid explicit RDMA pull request or transport");
  }

  // 源总长度按实际读出的有效数据计算。
  uint64_t totalBytes = 0;
  // 遍历存储端收集的各个源视图，合并过的连续视图按一个源处理。
  for (const auto &source : buffers) {
    // 每个源必须有效且非空，累计时不能超出总长字段范围。
    if (UNLIKELY(!source.valid() || source.empty() ||
                 std::numeric_limits<uint64_t>::max() - totalBytes < source.size())) {
      recordGuard.reportWithCode(StatusCode::kInvalidArg);
      co_return makeError(StatusCode::kInvalidArg, "invalid explicit RDMA pull source");
    }
    // 将当前注册区长度纳入本次唯一分段的字节数。
    totalBytes += source.size();
  }
  // 目标总长独立于源数量，逐项按实际业务读取长度计算。
  uint64_t totalDestinationBytes = 0;
  // 目标顺序决定远端将连续源字节流分散写到哪些请求项。
  for (const auto &destination : destinations) {
    // 排除空区间和总量溢出，具体编号与边界由持有目标的接收端核实。
    if (UNLIKELY(destination.length == 0 ||
                 std::numeric_limits<uint64_t>::max() - totalDestinationBytes < destination.length)) {
      recordGuard.reportWithCode(StatusCode::kInvalidArg);
      co_return makeError(StatusCode::kInvalidArg, "invalid explicit RDMA pull destination");
    }
    // 累加实际写入长度，不使用客户端最初申请的容量。
    totalDestinationBytes += destination.length;
  }
  // 取客户端登记总容量与存储端允许总量的交集。
  auto maxTotalBytes = std::min<uint64_t>(request.maxTotalBytes, config_.max_transfer_size());
  // 源和目标必须等长，且整批不能超过双方上限。
  if (UNLIKELY(totalBytes != totalDestinationBytes || totalBytes > maxTotalBytes)) {
    recordGuard.reportWithCode(StatusCode::kInvalidArg);
    co_return makeError(StatusCode::kInvalidArg, "explicit RDMA pull source and destination sizes differ");
  }

  // 构造远端可读描述列表，原缓冲区仍归调用方所有。
  std::vector<RDMARemoteBuf> sources;
  // 每个源产生一个描述，数量与目标列表可以不同。
  sources.reserve(buffers.size());
  // 保持原顺序转换，确保客户端跨源切分时字节顺序不变。
  for (const auto &source : buffers) {
    // 导出完整源视图的地址、长度和各设备远端键。
    sources.push_back(source.toRemoteBuf());
  }
  // 空批次无需反向调用，接收端可直接用零段汇总结算。
  if (totalBytes != 0) {
    // 整批只发一段，发送侧不比较总长与 maxSegmentBytes，接收侧仍按登记的单段上限检查。
    auto segmentResult =
        co_await sendSegment(ctx,
                             request,
                             // 把所有源描述移交给反向请求，不复制源数据。
                             std::move(sources),
                             // 将借用的区间视图复制进请求，保留业务编号与顺序。
                             std::vector<RDMAPullDestinationSpan>(destinations.begin(), destinations.end()),
                             // 唯一分段的序号从零开始。
                             0,
                             // 整批逻辑数据从零偏移开始，各目标内偏移另由区间给出。
                             0,
                             totalBytes);
    // 任一目标校验或读操作失败都会使整批反向调用失败。
    if (UNLIKELY(!segmentResult)) {
      recordGuard.reportWithCode(segmentResult.error().code());
      // 把错误返回存储端，阻止原响应宣告该批传输成功。
      co_return makeError(std::move(segmentResult.error()));
    }
  }

  recordGuard.succ();
  // 非空结果固定一段且整体校验字段为零，批量读另按返回长度核对目标列表。
  co_return RDMAPullResult{request.transferId, totalBytes, totalBytes == 0 ? 0u : 1u, 0};
}

}  // namespace hf3fs::net
