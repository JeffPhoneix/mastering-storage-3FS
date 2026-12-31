#include "client/blob_kv/TableFeatures.h"

namespace hf3fs::blob_kv {

// 按类别列出表已启用的能力，同时保留当前程序不认识的位。
std::string TableFeatures::toString() const {
  // 全零时没有任何类别需要展开。
  if (empty()) {
    // 用明确的空集标记区分无特性与遗漏输出。
    return std::string(kNoneName);
  }
  // 在同一个字符串中累积各个非空组。
  std::string out;
  // 按预定顺序遍历三类掩码，保证相同记录的输出顺序稳定。
  for (const Category category : kCategories) {
    // 读取整组原始位，避免预先过滤掉未知特性。
    const uint64_t mask = slot(category);
    // 当前组没有置位时无需输出类别名。
    if (mask == 0) {
      // 连同组间分隔符一起跳过空组。
      continue;
    }
    // 只有前面已经输出过非空组才需要空格。
    if (!out.empty()) {
      out.push_back(' ');
    }
    // 写入组名，随后用冒号引出该组特性。
    out.append(categoryName(category));
    out.push_back(':');
    // 每组重新判断首项，避免在冒号后多写逗号。
    bool first = true;
    // 用副本追踪尚未翻译成名称的位。
    uint64_t remaining = mask;
    // 按注册顺序枚举已知名称，同一位号可能在不同组出现。
    for (const auto &feature : kKnown) {
      // 类别一致且该位已开启时才输出名称。
      if (feature.category == category && (mask & feature.bit) != 0) {
        // 从第二个名称起在同组内加逗号。
        if (!first) {
          out.push_back(',');
        }
        // 输出注册名称，便于按特性定位所需客户端能力。
        out.append(feature.name);
        // 清除已解释的位，防止它再次计入未知掩码。
        remaining &= ~feature.bit;
        // 本组后续的名称或未知掩码都需要分隔符。
        first = false;
      }
    }
    // 仍有置位说明表使用了注册表之外的能力。
    if (remaining != 0) {
      // 若整组都未知，掩码就是首项，无需前导逗号。
      if (!first) {
        out.push_back(',');
      }
      // 合并显示本组全部未知位，保留具体位号供升级排查。
      out.append(fmt::format("{}{:#x}", kUnknownPrefix, remaining));
    }
  }
  // 交给格式化器或错误消息直接使用。
  return out;
}

// 打开表时检查当前程序能否理解表的读取格式。
Result<Void> TableFeatures::checkReadable(std::string_view tableName) const {
  // 只取未知的不兼容位，允许缺少仅写入方需要的能力。
  const uint64_t unknownIncompat = unsupported().incompat;
  // 任一必需的读取能力缺失就阻止继续使用该表。
  if (unknownIncompat != 0) {
    // 用表名、缺失位和本机支持范围说明为何需要升级。
    return makeError(StatusCode::kNotImplemented,
                     fmt::format("Table {} requires unsupported features [{}] (supported: {}); upgrade BlobKV",
                                 tableName,
                                 TableFeatures{.incompat = unknownIncompat},
                                 supported()));
  }
  // 读取门槛已满足，写权限仍由单独的检查决定。
  return Void{};
}

// 表句柄根据检查结果保存拒绝后续写入的原因。
Result<Void> TableFeatures::checkWritable(std::string_view tableName) const {
  // 优先传播读取格式不支持的错误，避免误报成只读表。
  RETURN_ON_ERROR(checkReadable(tableName));
  // 在可读前提下筛出写入方尚未实现的能力。
  const uint64_t unknownRoCompat = unsupported().roCompat;
  // 未知只读兼容位会阻止 PUT 和 DELETE。
  if (unknownRoCompat != 0) {
    // 返回只读错误并列出缺失位，让调用方仍能通过读接口访问数据。
    return makeError(StatusCode::kReadOnlyMode,
                     fmt::format("Table {} requires unsupported features [{}] (supported: {}); upgrade BlobKV to write",
                                 tableName,
                                 TableFeatures{.roCompat = unknownRoCompat},
                                 supported()));
  }
  // 两道能力检查都已通过，未知兼容位不会阻止写入。
  return Void{};
}

}  // namespace hf3fs::blob_kv
