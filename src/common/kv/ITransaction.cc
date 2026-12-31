#include "ITransaction.h"

#include <folly/logging/xlog.h>

#include "common/utils/StringUtils.h"

namespace hf3fs::kv {
// 引擎执行范围删除前先检查它是否可能绕过元数据逐键登记。
Result<Void> IReadWriteTransaction::beforeClearRange(std::string_view begin, std::string_view end) {
  // 分别检查 inode 和目录项，两类键都可能被共享缓存引用。
  for (const auto family : {KeyPrefix::Inode, KeyPrefix::Dentry}) {
    // 以键族的四字节前缀作为该族最小的候选键。
    const auto prefix = toStr(family);
    // 只比较两端与键族边界，不查实际键，也不先判断 begin 是否小于 end。
    if (begin < TransactionHelper::prefixListEndKey(prefix) && end > prefix) {
      // 无法从范围参数列出被删键的依赖，错误会经 checkClearRange 记入本轮事务。
      return makeError(StatusCode::kInvalidArg, "Range deletion of INOD/DENT cannot track individual dependencies");
    }
  }
  // 两个键族都避开后，引擎才可继续处理删除。
  return Void{};
}

// FDB 重试策略先按状态码所属类别排除业务错误。
bool TransactionHelper::isTransactionError(const Status &error) {
  // 属于事务类别只代表需要进一步判断，取消等错误也在这一类中。
  return StatusCode::typeOf(error.code()) == StatusCodeType::Transaction;
}

// FDBRetryStrategy 在非 FDB 事务或原生错误码为零时走此判断，有原生码时改用 FDB 谓词。
bool TransactionHelper::isRetryable(const Status &error, bool allowMaybeCommitted) {
  // 对可恢复的事务错误逐项放行，未列出的错误保守返回失败。
  switch (error.code()) {
    // 读集与并发写入冲突时需在新一轮重新验证读取依据。
    case TransactionCode::kConflict:
    // 限流后可等待负载下降再试。
    case TransactionCode::kThrottled:
    // 原读版本已过期，重置事务后可取得新版本。
    case TransactionCode::kTooOld:
    // 后端明确要求重试时允许重新执行业务回调。
    case TransactionCode::kRetryable:
    // 资源紧张时交由调用方退避后重试。
    case TransactionCode::kResourceConstrained:
    // 处理进度落后时给后端时间追赶。
    case TransactionCode::kProcessBehind:
    // 目标版本尚不可读时也允许稍后再试。
    case TransactionCode::kFutureVersion:
      // 这些错误都可进入策略的重置和等待流程。
      return true;

    // 提交结果未知意味着前一轮写入可能已经生效。
    case TransactionCode::kMaybeCommitted:
      // DefaultRetryStrategy 固定传 false，管理服务在外层换新事务前则传 true。
      return allowMaybeCommitted;

    // 通用策略不依据网络故障自行判断事务是否可重放。
    case TransactionCode::kNetworkError:
    // 取消请求应结束当前重试循环。
    case TransactionCode::kCanceled:
    // 重放同一批变更无法缩小超限事务。
    case TransactionCode::kTooLarge:
      // 这三类错误直接交还调用方处置。
      return false;
  }
  // 未识别的状态码没有重试依据。
  return false;
}

// 构造紧跟单个二进制键的边界，供点冲突转换为半开区间。
String TransactionHelper::keyAfter(std::string_view key) {
  String after;
  // 为原键和一个额外的字节一次留足空间。
  after.reserve(key.size() + 1);
  // 按长度复制以保留键中已有的零字节。
  after.append(key.begin(), key.size());
  // 追加最小字节后，原键与新边界之间再无其他键。
  after.push_back('\0');

  // 返回自有字符串，调用方可在原键视图失效后使用。
  return after;
}

// 找出整族键的排他上界，使扫描能覆盖所有带该前缀的后缀。
String TransactionHelper::prefixListEndKey(std::string_view prefix) {
  // 复制前缀后再从末尾进位，保留调用方的起始键。
  String endKey(prefix);
  // 逐字节向前寻找还能增大的位置，全部移除时返回空串。
  while (!endKey.empty()) {
    // 直接引用当前末字节，让进位结果留在边界字符串中。
    auto &c = endKey.back();
    // 非最大字节可直接承接进位。
    if (c != '\xff') {
      // 将该位加一后，原前缀下的任意键都排在新边界之前。
      ++c;
      // 更高位必须保持原值，继续增加会把邻近键族也扫入。
      break;
    } else {
      // 末字节已是最大值，去掉它再向前进位。
      endKey.pop_back();
    }
  }

  // 空前缀或全为最大字节时没有可返回的有限后继前缀。
  return endKey;
}

// 在调用方提供的同一事务中逐页扫描，任一页失败都放弃本轮累积结果。
auto TransactionHelper::listByPrefix(IReadOnlyTransaction &txn,
                                     std::string_view prefix,
                                     ListByPrefixOptions options) -> CoTryTask<std::vector<KeyValue>> {
  // 要求非空且首字节不为 0xff，确保能构造非空上界。
  assert(!prefix.empty() && prefix[0] != '\xff');
  // 整轮固定使用快照读或普通读，后者在读写事务中登记读冲突。
  auto loadFunc = options.snapshot ? &IReadOnlyTransaction::snapshotGetRange : &IReadOnlyTransaction::getRange;
  // 起点会随翻页改写，另借用原 prefix 逐条校验，调用方须保留其底层字节直到扫描结束。
  String beginKey(prefix);
  // 只按原前缀计算一次终点，翻页时不能随起点移动。
  String endKey = prefixListEndKey(beginKey);
  // 首次是否包含恰等于前缀的键由调用方指定。
  IReadOnlyTransaction::KeySelector begin(beginKey, options.inclusive);
  // 排除下一个前缀本身，防止越界读取。
  IReadOnlyTransaction::KeySelector end(endKey, false);
  // 累积各页持有的键值，同时用已收条数计算剩余额度。
  std::vector<KeyValue> res;
  // 保存全程条数上限，零表示由后端分页直到范围耗尽。
  auto limit = options.limit;
  // 达到非零上限即停止，即便最后一页还提示有后续记录。
  while (limit == 0 || limit > res.size()) {
    // 无上限时传零，否则剩余条数直接传给 int32_t 形参，调用方须保证首轮额度可表示。
    auto result = co_await (txn.*loadFunc)(begin, end, limit ? limit - res.size() : 0);
    // 读取错误直接返回调用者，不能把前几页当成完整结果。
    CO_RETURN_ON_ERROR(result);
    // 顺序接收本页记录，使结果末项可以充当下一页游标。
    for (auto &kv : result->kvs) {
      // 返回键若越出请求前缀就触发致命错误，日志按十六进制保留二进制键。
      XLOGF_IF(FATAL,
               !kv.key.starts_with(prefix),
               "key {} not start with {}",
               toHexString(kv.key),
               toHexString(prefix));
      // 把键值移入累计结果，翻页时须从这里取末键。
      res.push_back(std::move(kv));
    }
    // 以后端的续页标志判断是否读完，短页也可能还要继续。
    if (!result->hasMore) {
      // 范围耗尽后即使仍有额度也不再发请求。
      break;
    }
    // 声明还有下一页时必须已返回记录，否则无法推进游标。
    assert(!result->kvs.empty());
    // 从移入结果的末项复制键，避免依赖结果向量后续扩容前的地址。
    beginKey = res.back().key;
    // 字符串重新赋值可能改变存储位置，须重新绑定起点视图。
    begin.key = beginKey;
    // 上页末键已交付，下一次只取严格大于它的键。
    begin.inclusive = false;
  }
  // 将完整范围或达到上限的有序结果交给调用方解码。
  co_return res;
}
}  // namespace hf3fs::kv
