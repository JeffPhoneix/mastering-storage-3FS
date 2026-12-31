#pragma once

#include <folly/logging/xlog.h>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include "common/kv/ITransaction.h"
#include "common/kv/KeyPrefix.h"
#include "common/serde/MessagePacket.h"
#include "common/serde/Serde.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/Nameof.hpp"
#include "common/utils/Result.h"
#include "common/utils/SerDeser.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"
#include "fbs/meta/Service.h"

namespace hf3fs::meta::server {
/** Store transaction result to ensure idempotency during retries. Currently used for remove operations.
 */
// 删除和重命名可在元数据事务中保存最终结果，供相同请求重放。
struct Idempotent {
  // 独立键前缀让后台清理只扫描幂等记录。
  static constexpr auto keyPrefix = kv::KeyPrefix::MetaIdempotent;

  // 写入时携带具体结果类型，读取时先用空类型拆出公共字段和原始载荷。
  template <typename T>
  struct Record {
    // 只有读取用的空类型允许先构造占位记录，再从键值中填充字段。
    Record()
      requires(std::is_same_v<T, Void>)
    = default;
    // 写入用的载荷借用调用方结果，必须在该结果有效时完成序列化。
    explicit Record(const T &result)
        : result(result) {}

    // 客户端标识参与组键，防止不同客户端的同号请求共用结果。
    SERDE_STRUCT_FIELD(clientId, Uuid::zero());
    // 请求标识须在同一次操作的各次重发间保持不变。
    SERDE_STRUCT_FIELD(requestId, Uuid::zero());
    // 服务端写记录时取样，后台据此计算保留期限。
    SERDE_STRUCT_FIELD(timestamp, UtcTime());
    // 读取时保存指向原始字节的视图，写入时包装待编码结果的指针。
    SERDE_STRUCT_FIELD(result, serde::Payload<T>());

   public:
    // 键中没有操作名和路径，同一客户端不能把同一请求号分给不同操作。
    std::string packKey() const {
      // requestId + clientId to avoid hotspot
      // 组键前要求两个标识都已填充，任一仍为零都会触发致命检查。
      XLOGF_IF(FATAL, clientId == Uuid::zero() || requestId == Uuid::zero(), "invalid uuid");
      // 请求号排在客户端号之前，打散同一客户端连续操作的键位置。
      return Serializer::serRawArgs(keyPrefix, requestId, clientId);
    }
  };

  // 外层错误表示查询失败，空值表示未命中，命中时内层结果也可能是业务错误。
  template <class T, class ReqInfo>
  static CoTryTask<std::optional<Result<T>>> load(kv::IReadWriteTransaction &txn,
                                                  const Uuid clientId,
                                                  const Uuid requestId,
                                                  const ReqInfo &req) {
    // 在组键前拦截缺少有效身份的请求，避免走到致命检查。
    if (clientId == Uuid::zero() || requestId == Uuid::zero()) {
      XLOGF(CRITICAL, "Request invalid uuid {} {}", clientId, requestId);
      // 返回参数错误，驱动不能把无效标识当成首次请求继续执行。
      co_return makeError(StatusCode::kInvalidArg, "Invalid uuid");
    }

    // 先用空载荷类型组键，读到记录后再按本次调用的响应类型解码。
    Record<Void> record;
    // 填入客户端标识以限定重放范围。
    record.clientId = clientId;
    // 复用本次请求号定位之前提交的结果。
    record.requestId = requestId;
    // 使用普通事务读，让同键的并发写入参与提交冲突检测。
    auto res = co_await txn.get(record.packKey());
    // 存储读取失败交给外层重试策略判断，不能据此重复执行业务。
    CO_RETURN_ON_ERROR(res);
    // 首次查重读空才执行业务，失败后重置事务再读空则只保存错误。
    if (!res->has_value()) {
      // 用空可选值与已记录的失败结果区分开。
      co_return std::nullopt;
    }
    // 在查询结果仍持有字节时解出头部和指向内层结果的视图。
    auto desRes = serde::deserialize(record, res->value());
    // 外层格式损坏时无法可靠判断旧操作的结果。
    if (!desRes) {
      XLOGF(DFATAL, "IdempotentRecord deserialize failed, request {}, error {}", req, desRes.error());
      // 报告数据损坏，阻止用新操作覆盖无法解析的历史记录。
      co_return makeError(StatusCode::kDataCorruption, "IdempotentRecord des failed");
    }
    // 对照键中的两个标识核验值，避免重放其他请求的应答。
    if (record.clientId != clientId || record.requestId != requestId) {
      XLOGF(DFATAL, "IdempotentRecord mismatch, request {}, record {}", req, record);
      // 能解码但身份不符属于元数据不一致。
      co_return makeError(MetaCode::kInconsistent, "IdempotentRecord uuid mismatch");
    }

    // 先放入错误占位值，避免要求响应类型提供默认成功值。
    Result<T> result = makeError(StatusCode::kUnknown);
    // 按本次操作的响应类型还原包含成功值或错误状态的完整结果。
    auto desResult = serde::deserialize(result, record.result);
    // 记录头有效也可能遇到损坏或类型不匹配的内层载荷。
    if (!desResult) {
      XLOGF(DFATAL, "IdempotentRecord deserialize result failed, request {}, error {}", req, desResult.error());
      // 将解码失败作为查询错误返回，区别于成功解出的业务失败。
      co_return makeError(StatusCode::kDataCorruption, "IdempotentRecord deserialize result failed");
    }
    XLOGF(CRITICAL, "Duplicated request {}, result {}, prev {}, now {}", req, result, record.timestamp, UtcTime::now());
    // 只要记录仍可读就重放其中的成功值或错误，读取路径不按时间戳判过期。
    co_return std::optional(result);
  }

  // 只向借入的事务写入结果，提交时机由操作驱动决定。
  template <class T>
  static CoTryTask<Void> store(kv::IReadWriteTransaction &txn,
                               const Uuid clientId,
                               const Uuid requestId,
                               const Result<T> &result) {
    // 包装本次成功值或失败状态，使重试能还原同一业务结果。
    Record<Result<T>> record(result);
    // 保存客户端身份，供读取时与查找键交叉校验。
    record.clientId = clientId;
    // 保存原请求号，后续重放沿用同一键。
    record.requestId = requestId;
    // 清理期限从此处取得的服务端时间起算，未等待事务提交。
    record.timestamp = UtcClock::now();

    // 沿用普通读查过的键，两个事务同时读空后，先提交的写入会使另一方在提交时检测到冲突。
    auto key = record.packKey();
    // 将借用的结果编码为独立字节串，再交给事务写入。
    auto value = serde::serialize(record);
    // 等待写入接口返回，只有外层提交成功后其他事务才能读到记录。
    co_return co_await txn.set(key, value);
  }

  // 后台每次清理一页，返回续扫键和是否还有下一页，计数仅对应本次尝试。
  static CoTryTask<std::pair<std::string, bool>> clean(kv::IReadWriteTransaction &txn,
                                                       std::optional<std::string> prev,
                                                       Duration expire,
                                                       size_t limit,
                                                       size_t &total,
                                                       size_t &cleaned) {
    // 每次尝试重新取服务端时间，同一页重试时可能有更多记录过期。
    auto now = UtcClock::now();
    // 编码与写入相同的前缀以圈定扫描范围。
    auto prefix = Serializer::serRawArgs(keyPrefix);
    // 首次从前缀开始，后续从上一页最后访问的键继续。
    auto begin = prev.value_or(prefix);
    // 游标落在前缀之前可能扫到其他键空间，直接触发致命检查。
    XLOGF_IF(FATAL, begin < prefix, "{} < {}", begin, prefix);
    // 用前缀范围的排他上界截断扫描。
    auto end = kv::TransactionHelper::prefixListEndKey(prefix);
    // 起点不包含游标本身，即使上一页末条未过期也不会重复统计。
    kv::IReadOnlyTransaction::KeySelector selBegin{begin, false};
    // 终点同样排除，避免读入下一个键空间。
    kv::IReadOnlyTransaction::KeySelector selEnd{end, false};
    // 按调用方给定的条数上限读取一页，使用同一事务执行后续删除。
    auto res = co_await txn.getRange(selBegin, selEnd, limit);
    // 范围读取失败时不生成续扫位置，外层可重试这一页。
    CO_RETURN_ON_ERROR(res);

    // 本页总数包括未过期和无法解码的记录。
    total = res->kvs.size();
    // 每次尝试重新计数，避免把上次未提交的删除累计进来。
    cleaned = 0;
    // 逐条检查时间戳，键按请求号排列，遇到新记录也不能提前结束。
    for (const auto &kv : res->kvs) {
      // 清理只需记录头，无须知道每个请求的响应类型。
      Record<Void> record;
      // 从当前键值解出时间戳，结果载荷留作字节视图。
      auto des = serde::deserialize(record, kv.value);
      // 无法解析时缺少可靠的过期依据，保留原记录并告警。
      if (!des) {
        XLOGF(CRITICAL, "IdempotentRecord deserialize failed {}", des.error());
        // 跳过损坏项，继续清理本页其他记录。
        continue;
      }
      // 仅删除过期时刻早于当前时间的记录，刚好到期的记录仍保留。
      if (record.timestamp + expire < now) {
        // 先记下本次拟删除数，调用方只在整页事务成功后累计。
        cleaned++;
        // 按扫描所得原键清除，任一失败都会中断本次事务尝试。
        CO_RETURN_ON_ERROR(co_await txn.clear(kv.key));
      }
    }

    // 空页保留原游标，否则以末条已扫描的键推进，与是否删除无关。
    auto nextPrev = res->kvs.empty() ? begin : res->kvs.back().key;
    // MetaOperator 只在本页提交成功后推进游标，重试耗尽则下次定时清理从前缀重扫。
    co_return std::pair<std::string, bool>{nextPrev, res->hasMore};
  }
};

}  // namespace hf3fs::meta::server