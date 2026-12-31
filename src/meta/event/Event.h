#pragma once

#include <algorithm>
#include <cstdint>
#include <folly/Utility.h>
#include <folly/dynamic.h>
#include <folly/hash/Checksum.h>
#include <folly/json.h>
#include <folly/logging/Logger.h>
#include <folly/logging/xlog.h>
#include <limits>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

#include "common/serde/Serde.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/Path.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Schema.h"
#include "fbs/mgmtd/MgmtdTypes.h"

namespace hf3fs::meta {
// 这里只借用请求基类读取来源地址，完整定义留给实现文件引入。
struct ReqBase;
}

namespace hf3fs::meta::server {

// Operation 成功收尾时输出暂存事件，直接调用 log 的路径不受事务回滚影响。
struct Event {
  // 文本日志和结构化追踪共用类别，但同一操作未必同时生成两种记录。
  enum class Type {
    // 批量创建成功时，新建文件或同一等待者重试认出先前创建的文件才记这一项。
    Create,
    // 递归建目录时每个新建层级各记一项，已有层级跳过。
    Mkdir,
    // 为已有 inode 增加一个名字，记录增加后的链接数。
    HardLink,
    // 普通空目录直接删除时暂存两种记录，走 removeEntry 时则在其成功后、事务提交前输出，重试可能重复。
    Remove,
    // 文件同步请求携带截断信息时记录更新后的长度和截断版本。
    Truncate,
    // 标识以非只读方式打开文件，尚不能据此推断写入了多少数据。
    OpenWrite,
    // 写会话和无会话写入都可产生关闭记录，重放已完成的关闭时跳过。
    CloseWrite,
    // 用源和目标两组目录项坐标描述改名或跨目录移动。
    Rename,
    // 同时记录新建的链接名和链接指向的路径。
    Symlink,
    // 后台回收目录时记录目录位置，回收文件时记录块数。
    GC,
    // 请求指定属主、属组、权限位或 inode 标志时记录结果 ACL，即使指定值与原值相同也可能记录。
    SetPermission,
    // 会话超时且客户端失活，或会话被点名清理时先记录，随后删除会话的事务仍可能失败。
    PruneSession,
    // 未重放的普通文件同步成功且未携带截断信息时，只追加结构化追踪。
    Sync,
    // 记录移往孤儿目录的尝试，事务重试时同一源项可能出现多次。
    GCOrphan,
    // 创建特殊节点时仅 JSON 保留具体 kind，追踪中的节点类型统一为 Special。
    Mknod,
    // Event log only: progress of a directory GC task, not an audit record of a removal.
    // 目录回收任务按阶段报告进展，不能按这些记录累计删除数。
    GCProgress,
  };

  // 日志分类取自这个枚举，不从可修改的 JSON 字段反推。
  Type type;
  // 事件自身持有字段对象，操作可以先缓存事件再统一输出。
  folly::dynamic data;

  // 从空对象构造时自动补齐类别和事件生成时间。
  Event(Type type)
      : Event(type, folly::dynamic::object()) {
    // 以枚举符号名标识操作，让文本日志无需依赖枚举序号。
    addField("event", magic_enum::enum_name(type));
    // ts 取构造时距纪元的微秒数，不能据此确定事务提交时间。
    addField("ts", UtcClock::now().toMicroseconds());
  }
  // 接收现成载荷时原样接管内容，调用方自行提供类别名和时间字段。
  Event(Type type, folly::dynamic data)
      : type(type),
        data(std::move(data)) {}

  // Always log the observed socket peer; only forwarded requests log the claimed IP.
  // 总是写入 peerIp，直连时跳过 clientIp，已有的同名字段不会被清除。
  Event &addRequestIps(const ReqBase &req);

  // 以紧凑 JSON 写入事件对应的日志分类，接口不返回持久化状态。
  void log() const;
  // 允许调用方指定 JSON 格式，序列化打印错误只记入错误日志。
  void log(const folly::json::serialization_opts &opts) const;

  // 按操作需要扩展载荷，调用方应在对象类型的载荷上添加字段。
  Event &addField(folly::dynamic key, folly::dynamic value) {
    // 将键和值移入事件，延迟输出无需再访问传入的临时对象。
    data.insert(std::move(key), std::move(value));
    // 链式调用借用原对象，若事件存放在操作的向量中须留意扩容失效。
    return *this;
  }
};

// 各类追踪共用一套列，未填写的字段保留默认值，须按事件类别解读。
// Operation::retry 只清空文本事件，先前尝试的追踪可能随最终成功的结果一起追加。
// StructuredTraceLog 禁用时直接跳过追加，启用时另取追加时的纪元秒数作为时间戳。
struct MetaEventTrace {
  // 生产者显式指定操作类别，省略时会被解释为创建文件。
  SERDE_STRUCT_FIELD(eventType, Event::Type::Create);
  // 通常指向操作对象，Symlink 未填此列，需用父目录和名字定位链接。
  SERDE_STRUCT_FIELD(inodeId, InodeId());
  // 标识目录项所在的父目录，移动操作在此保存源父目录。
  SERDE_STRUCT_FIELD(parentId, InodeId());
  // 与父目录一起定位名字，保留文件系统允许的原始字节。
  SERDE_STRUCT_FIELD(entryName, std::string());
  // 改名或孤儿迁移的目标父目录可与源目录不同。
  SERDE_STRUCT_FIELD(dstParentId, InodeId());
  // 目标名字与目标父目录配对，不能由源名字推断。
  SERDE_STRUCT_FIELD(dstEntryName, std::string());
  // 保存操作对象的属主，例如写打开时取自 inode 的访问控制信息。
  SERDE_STRUCT_FIELD(ownerId, Uid(0));
  // 多数请求取调用者的用户编号，Mkdir 取新目录 ACL 中的属主编号。
  SERDE_STRUCT_FIELD(userId, Uid());
  // 关联请求客户端或被清理会话的客户端，未填时使用全零标识。
  SERDE_STRUCT_FIELD(client, ClientId{Uuid::zero()});
  // Create 和 Mkdir 分别从新文件和新目录的布局中取链表编号。
  SERDE_STRUCT_FIELD(tableId, flat::ChainTableId());
  // Remove 和 GCOrphan 填实际类型，目录 GC 也沿用默认的 File，不能单凭此列判定类型。
  SERDE_STRUCT_FIELD(inodeType, InodeType::File);
  // 硬链接记录递增后的计数，删除追踪取移除前的计数，与删除日志中的减一值不同。
  SERDE_STRUCT_FIELD(nlink, uint16_t(0));
  // 记录当时文件的逻辑字节长度，不能用它计算本次写入量。
  SERDE_STRUCT_FIELD(length, uint64_t(0));
  // 写打开、写关闭和截断记录文件的截断版本，普通 Sync 虽有长度却未填写版本。
  SERDE_STRUCT_FIELD(truncateVer, uint64_t(0));
  // 动态条带宽度以布局槽位数计，零可表示文件未启用动态条带或该事件未采集此值。
  SERDE_STRUCT_FIELD(dynStripe, uint32_t(0));
  // 写打开保存打开标志，改名复用此列保存改名标志，解读前须看类别。
  SERDE_STRUCT_FIELD(oflags, OpenFlags());
  // 反映删除请求是否指定递归，不能据此判断后台是否已经清空目录。
  SERDE_STRUCT_FIELD(recursiveRemove, false);
  // 文件回收路径填入移除的块数，计量单位与文件长度不同。
  SERDE_STRUCT_FIELD(removedChunks, size_t(0));
  // 关闭写会话时沿用请求中的清理标记，用以区分清理触发的关闭。
  SERDE_STRUCT_FIELD(pruneSession, false);
  // 保存符号链接自身携带的目标路径，无需解析到目标节点。
  SERDE_STRUCT_FIELD(symLinkTarget, Path());
  // 删除目录走回收路径时才拼出原路径，孤儿迁移和移入回收站的改名也可填此列。
  SERDE_STRUCT_FIELD(origPath, Path());
  // Remove 沿用请求 UUID，普通删除可为零，非零也不代表已启用幂等记录。
  SERDE_STRUCT_FIELD(requestId, Uuid::zero());
  // 按类别承载补充内容，例如权限信息、会话时间或孤儿迁移的尝试标记。
  SERDE_STRUCT_FIELD(extraInfo, std::string());
  // Append fields to preserve binary serde compatibility; Parquet carries its schema.
  // 接收端观察到的连接对端，无传输上下文时可为空串。
  SERDE_STRUCT_FIELD(peerIp, std::string());
  // 仅转发请求携带上一跳报告的来源，缺值和报告空串可区分。
  SERDE_STRUCT_FIELD(clientIp, std::optional<std::string>());

 public:
  // 从同一请求更新两列地址，直连时清除可选来源。
  void setRequestIps(const ReqBase &req);

  // entry names and paths are arbitrary bytes, not necessarily UTF-8: the trace log stores
  // them as parquet BINARY so they are kept verbatim (see StructuredTraceLog)
  // StructuredTraceLog 创建写入器时用这些字段名配置 Parquet 二进制列。
  static std::vector<std::string> traceBinaryColumns() {
    return {"entryName", "dstEntryName", "symLinkTarget", "origPath"};
  }
};

}  // namespace hf3fs::meta::server
