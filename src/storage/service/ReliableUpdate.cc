#include "storage/service/ReliableUpdate.h"

#include <span>

#include "common/monitor/Recorder.h"
#include "common/utils/Duration.h"
#include "storage/service/Components.h"
#include "storage/service/StorageOperator.h"

namespace hf3fs::storage {

// 从调用 handleUpdate 开始计量，包含执行层的准入拒绝，缓存命中不计入。
monitor::OperationRecorder reliableUpdateRecorder{"storage.reliable_update", std::nullopt, /*recordErrorCode=*/true};
// 统计通道已被占用而立即退回的次数，当前协程不会排队等待。
monitor::CountRecorder reliableUpdateWaited{"storage.reliable_update.waited"};
// 统计序号落后于缓存的旧请求，同序号重发另行判定。
monitor::CountRecorder reliableUpdateDuplidate{"storage.reliable_update.duplicate"};
// 统计直接复用成功结果而省去块操作的请求数。
monitor::CountRecorder reliableUpdateCached{"storage.reliable_update.cached"};
// 单独记录尝试取得通道锁的耗时和冲突错误码。
monitor::OperationRecorder waitChannelLockRecorder{"storage.wait_channel_lock", std::nullopt, /*recordErrorCode=*/true};

// 先在客户端分片中定位记录，再持目标通道锁核对序号并决定是否执行整批更新。
CoTask<IOResult> ReliableUpdate::update(ServiceRequestContext &requestCtx,
                                        UpdateReq &req,
                                        const net::TransportPtr &tr,
                                        TargetPtr &target,
                                        std::span<const SourceChunk> sourceChunks,
                                        WriteAdmissionContext *writeAdmission) {
  // 链头设置的跳过去重选项会随转发传递，各跳都绕过本层的停服和通道号检查。
  if (req.options.skipDeduplication) {
    // 原样传递连接、源块和准入上下文，由执行层负责块级互斥。
    co_return co_await components_.storageOperator
        .handleUpdate(requestCtx, req, tr, target, sourceChunks, writeAdmission);
  }

  XLOGF(DBG1, "Start reliable update, tag: {}, req: {}", req.tag, req);

  // 停服后不再创建去重记录，已经通过此检查的协程仍可继续。
  if (UNLIKELY(stopped_)) {
    auto msg = fmt::format("req is refused because of stopping, req {}", req);
    XLOG(ERR, msg);
    // 按请求链表长度构造拒绝结果，让调用方能逐项消费。
    co_return list_make_error(req.payload, makeError(RPCCode::kRequestRefused, std::move(msg)));
  }

  // 1. check if channel id is valid.
  // 零号通道不能标识可去重的请求流，特例删除由上层另行分流。
  if (req.tag.channel.id == ChannelId{0}) {
    XLOGF(DFATAL,
          "{} request has invalid message tag {}: {}",
          magic_enum::enum_name(req.payload.updateType),
          req.tag,
          req);
    // 把无效标签作为调用约定错误返回，避免多个请求共用默认记录。
    co_return list_make_error(req.payload, makeError(StorageClientCode::kFoundBug));
  }

  // 2. get cached.
  // 同一客户端的不同链和通道共用一份活跃时间。
  auto clientId = req.tag.clientId;
  // 分片锁覆盖建表和时间戳更新，回调返回后即释放，不跨越后面的协程等待。
  auto reqResult = shards_.withLock(
      [&](ClientMap &map) {
        // 首次访问会插入空指针，清扫过的客户端也从这里重新建立状态。
        auto &clientStatus = map[clientId];
        // 同一客户端的所有通道共用此对象，同分片的其他客户端各有自己的通道表。
        if (clientStatus == nullptr) {
          clientStatus = std::make_shared<ClientStatus>();
        }
        // 键中只取链号，路由版本变化本身不会另建一条通道记录。
        auto key = std::pair<ChainId, ChannelId>(req.payload.key.vChainId.chainId, req.tag.channel.id);
        // 取出或默认构造最近结果，等拿到目标通道锁后再检查内容。
        auto &reqResult = clientStatus->channelMap[key];
        // 在抢锁前刷新时间，因此即使本次发生冲突也算客户端仍在使用。
        clientStatus->lastUsedTime = UtcClock::now();
        // 别名指针让整份状态活到请求结束，若清扫已摘掉表项，后续查找会另建状态。
        return std::shared_ptr<ReqResult>(clientStatus, &reqResult);
      },
      clientId);

  // 3. lock channel.
  // 从尝试加锁开始单独计时，不把后续持锁执行时间计入。
  auto lockRecordGuard = waitChannelLockRecorder.record();
  // 锁守卫借用此通知对象，按声明逆序析构可先释放守卫。
  folly::coro::Baton baton;
  // 在当前存储目标上按客户端和通道独占，守卫跨越执行和缓存写回并在返回时释放。
  auto lock = target->storageTarget->tryLockChannel(baton, fmt::format("{}:{}", clientId, req.tag.channel.id));
  // 试锁失败不排队，发送方收到通道忙后自行决定是否重试。
  if (!lock.locked()) {
    // 把本次被占用计入冲突次数，不读取仍可能被持锁者改写的结果。
    reliableUpdateWaited.addSample(1);
    XLOGF(ERR, "Channel is locked, need retry, tag: {}, req: {}, target: {}", req.tag, req, *target);
    // 单独记录通道争用，便于与后续块锁等待区分。
    lockRecordGuard.reportWithCode(StorageCode::kChannelIsLocked);
    // 将整批标记为通道忙，本次不会覆盖之前的序号。
    co_return list_make_error(req.payload, makeError(StorageCode::kChannelIsLocked));
  }
  // 试锁成功即结束取锁计时，此时守卫仍持锁。
  lockRecordGuard.report(true);

  // 用独立结果承接缓存副本或新执行结果，便于单独修正本次响应。
  IOResult updateResult;
  // 序号先于目标代次检查，旧序号即使跨代也不能覆盖较新的记录。
  if (req.tag.channel.seqnum < reqResult->channelSeqnum) {
    // 只把严格落后的序号计为过期重发。
    reliableUpdateDuplidate.addSample(1);
    XLOGF(WARN, "Find a duplicate update, tag: {}, cached result: {}, req: {}", req.tag, *reqResult, req);
    // 缓存只保存最近一次结果，无法为更早的请求重建响应。
    co_return list_make_error(req.payload, makeError(StorageClientCode::kDuplicateUpdate));
  }

  // 4. return cached result.
  // 只有序号和本地目标实例代次都相同才尝试复用，目标重建后同序号要重新执行。
  if (req.tag.channel.seqnum == reqResult->channelSeqnum &&
      target->storageTarget->generationId() == reqResult->generationId) {
    // 同一序号被不同请求占用表明标签冲突，不能把另一笔写的成功结果交给它。
    if (req.tag.requestId != reqResult->requestId) {
      XLOGF(DFATAL,
            "[BUG] Message tag {} is already assigned to another update, cached result: {}, req: {}",
            req.tag,
            *reqResult,
            req);
      // 返回整批协议错误并保留原来的通道记录。
      co_return list_make_error(req.payload, makeError(StorageClientCode::kFoundBug));
    }

    // 失败记录仅参与序号和身份检查，同一请求可以再次进入执行层。
    if (reqResult->updateResult.lengthInfo.hasValue()) {
      // 这里只核对批次项数，不逐项比较块号、偏移或写入内容。
      auto cachedLen = list_length(reqResult->updateResult);
      // 请求和结果都把链表首项计入操作数。
      auto payloadLen = list_length(req.payload);
      // 项数不一致时无法保证结果与操作逐一对应。
      if (cachedLen != payloadLen) {
        XLOGF(DFATAL,
              "[BUG] Cached result length {} != request payload length {}, tag: {}, cached result: {}, req: {}",
              cachedLen,
              payloadLen,
              req.tag,
              *reqResult,
              req);
        // 拒绝复用结构不一致的缓存，也不重做这笔身份可疑的写。
        co_return list_make_error(req.payload, makeError(StorageClientCode::kFoundBug));
      }

      // 复制缓存后再修正响应，保留原始记录供后续重发核对。
      updateResult = reqResult->updateResult;

      // 普通操作的首项应答长度应等于请求长度，扩展操作允许两者不同。
      if (*updateResult.lengthInfo != req.payload.length && !req.payload.isExtend()) {
        // 只改返回副本的首项字节数，其他项和版本信息保持原值。
        updateResult.lengthInfo = req.payload.length;
        XLOGF(WARN,
              "Cached length info {} not equal to write size in request {}, tag: {}, fixed update result: {}",
              reqResult->updateResult.lengthInfo,
              req.payload.length,
              req.tag,
              updateResult);
      }

      // 确认能够直接应答后再统计命中。
      reliableUpdateCached.addSample(1);
      XLOGF(DBG1, "Return cached update result, tag: {}, cached result: {}, req: {}", req.tag, *reqResult, req);
      // 返回时释放通道锁，不会再次获取块锁或向后继发送请求。
      co_return updateResult;
    }
  }

  // 5. start a new task.
  // 从这里开始计量实际执行，包括块锁等待和可能发生的链式转发。
  auto recordGuard = reliableUpdateRecorder.record();
  // 持通道锁等待执行层完成，避免同通道重发在结果写回前再次执行。
  updateResult =
      co_await components_.storageOperator.handleUpdate(requestCtx, req, tr, target, sourceChunks, writeAdmission);
  // 执行层按整批成功或失败返回，首项长度有值时包括零字节成功。
  if (LIKELY(bool(updateResult.lengthInfo))) {
    // 标记本次实际执行成功，缓存写回仍在通道锁内完成。
    recordGuard.succ();
  } else {
    // kAbortedByBatch on the head only marks the siblings of the real failure.
    // 优先记录真正失败项的错误码，避免首项仅因同批失败而中止时丢失原因。
    recordGuard.reportWithCode(findBatchError(updateResult)->code());
  }

  // A disk admission refusal precedes the first mutation. Preserve the channel's
  // last executed request so that both it and the refused request can be retried.
  // 重同步写未获磁盘额度或客户端写未获调度许可时，执行层在修改块前置位。
  if (writeAdmission && writeAdmission->rejected) {
    // 将准入错误交还入口，旧请求仍可命中原记录，新请求也可重试。
    co_return updateResult;
  }

  // 持锁写回本次身份、结果和目标代次，即使执行失败也拒绝更小序号，但允许同一请求重试。
  *reqResult = {req.tag.channel.seqnum, req.tag.requestId, updateResult, target->storageTarget->generationId()};

  XLOGF(DBG1, "Completed reliable update, tag: {}, result: {}", req.tag, *reqResult);
  // 返回执行结果后守卫释放通道，下一次重发才能检查这份记录。
  co_return updateResult;
}

// 后台检查任务传入活跃客户端名单，按分片淘汰长期未使用的整份状态。
Result<Void> ReliableUpdate::cleanUpExpiredClients(const robin_hood::unordered_set<std::string> &activeClients) {
  // 清扫开关关闭时无需遍历分片。
  if (!config_.clean_up_expired_clients()) {
    return Void{};
  }
  // 空名单不能可靠地区分失活客户端，记录异常后按成功跳过。
  if (activeClients.empty()) {
    XLOGF(ERR, "activeClients is empty!");
    return Void{};
  }
  // 全零客户端作为保留身份，即使不在活跃集合中也不淘汰。
  auto allZero = ClientId::zero();
  // 累计各分片移除的客户端数，每个客户端可能包含多条通道记录。
  std::size_t cleanUpClientCount = 0;
  // 逐个持有分片锁遍历，阻止同分片查找同时插入记录或刷新时间戳。
  shards_.iterate([&](ClientMap &map) {
    // 同一分片内用同一时刻判定是否到期。
    auto now = UtcClock::now();
    // 每个分片重新读取热更新的空闲时限。
    auto expiredClientsTimeout = config_.expired_clients_timeout();
    // 擦除和保留走不同的迭代器推进路径，避免跳过紧邻的过期项。
    for (auto it = map.begin(); it != map.end();) {
      // 借用当前表项，删除后不再访问这两个引用。
      const auto &[clientId, clientStatus] = *it;
      // 同时要求名单中缺席、身份非零且空闲已达时限，刚访问过的离线客户端仍有宽限期。
      if (!activeClients.contains(clientId.uuid.toHexString()) && clientId != allZero &&
          now >= clientStatus->lastUsedTime + expiredClientsTimeout) {
        XLOGF(WARNING, "clean up expired client {}, last used time: {}", clientId, clientStatus->lastUsedTime);
        // 从索引移除并接续下一项，仍被在途请求引用的状态会延后析构。
        it = map.erase(it);
        // 仅在实际删除后计数。
        ++cleanUpClientCount;
      } else {
        // 保留当前状态时手动前进一项。
        ++it;
      }
    }
  });
  XLOGF(WARNING, "clean up {} expired clients", cleanUpClientCount);
  // 清扫数量只写日志，不作为后台任务的错误状态。
  return Void{};
}

// 退出阶段已停止请求和后台任务，逐片转移缓存以跳过大批结果析构。
void ReliableUpdate::speedUpQuit() {
  // 沿用分片遍历接口，在每个分片锁内移走整张表。
  shards_.iterate([](ClientMap &map) {
    // 空分片无需额外分配容器。
    if (!map.empty()) {
      // Transfer ownership of the cache nodes without visiting individual entries.
      // Intentionally leak the map so process exit reclaims the cached results.
      // 故意不保存新容器地址，让进程退出时由操作系统回收其内存。
      (void)new ClientMap(std::move(map));
    }
  });
}

}  // namespace hf3fs::storage
