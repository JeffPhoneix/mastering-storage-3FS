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

// Operation 在成功收尾时输出缓存事件，RemoveOp 则在提交前直接记录，重试可能重复输出。
struct Event {
  // 枚举名写入 JSON，同时作为结构化追踪区分各组有效字段的依据。
  enum class Type {
    // 批量创建路径仅在实际新建文件时记录，打开已有文件另行判断。
    Create,
    // 记录新建目录的父目录和名称，便于定位新增的目录项。
    Mkdir,
    // 为已有 inode 增加一个名字，记录增加后的链接数。
    HardLink,
    // 删除目录项时记录被移除的名字，文件块可能留待后台回收。
    Remove,
    // 文件同步请求携带截断信息时记录更新后的长度和截断版本。
    Truncate,
    // 标识以非只读方式打开文件，尚不能据此推断写入了多少数据。
    OpenWrite,
    // 记录写会话关闭时的文件状态，也可来自后台清理。
    CloseWrite,
    // 用源和目标两组目录项坐标描述改名或跨目录移动。
    Rename,
    // 同时记录新建的链接名和链接指向的路径。
    Symlink,
    // 后台回收目录时记录目录位置，回收文件时记录块数。
    GC,
    // 权限变更可在追踪附加信息中携带更新后的访问控制信息。
    SetPermission,
    // 会话管理器在尝试清理失效会话前记录，后续清理仍可能失败。
    PruneSession,
    // 批量同步成功且未截断时为文件追加结构化记录。
    Sync,
    // 记录移往孤儿目录的尝试，事务重试时同一源项可能出现多次。
    GCOrphan,
    // 创建特殊节点时用独立类别保留节点种类。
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
    // 采集构造时的 UTC 微秒时间戳，延迟输出时仍保留这一时刻。
    addField("ts", UtcClock::now().toMicroseconds());
  }
  // 接收现成载荷时原样接管内容，调用方自行提供类别名和时间字段。
  Event(Type type, folly::dynamic data)
      : type(type),
        data(std::move(data)) {}

  // Always log the observed socket peer; only forwarded requests log the claimed IP.
  // 追加本跳对端和有条件的转发来源，返回当前事件供继续填字段。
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

// 各事件共用一套追踪列，读取时应按类别区分实测值和未填写的默认值。
// Operation 重试时只清空文本事件，已缓存的追踪仍可能随最终成功的操作一起追加。
struct MetaEventTrace {
  // 生产者显式指定操作类别，省略时会被解释为创建文件。
  SERDE_STRUCT_FIELD(eventType, Event::Type::Create);
  // 关联发生操作的 inode，同一节点有多个硬链接时还需目录项坐标。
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
  // 记录发起操作的用户，可能与对象属主不同。
  SERDE_STRUCT_FIELD(userId, Uid());
  // 关联请求客户端或被清理会话的客户端，未填时使用全零标识。
  SERDE_STRUCT_FIELD(client, ClientId{Uuid::zero()});
  // 创建文件时从布局取复制链表的标识，用于关联文件的数据放置配置。
  SERDE_STRUCT_FIELD(tableId, flat::ChainTableId());
  // 删除等操作可填入实际节点类型，缺省的文件类型不足以判定对象种类。
  SERDE_STRUCT_FIELD(inodeType, InodeType::File);
  // 硬链接记录递增后的计数，删除追踪取移除前的计数，与删除日志中的减一值不同。
  SERDE_STRUCT_FIELD(nlink, uint16_t(0));
  // 记录当时文件的逻辑字节长度，不能用它计算本次写入量。
  SERDE_STRUCT_FIELD(length, uint64_t(0));
  // 与文件长度配对的截断版本，用于区分截断前后的长度状态。
  SERDE_STRUCT_FIELD(truncateVer, uint64_t(0));
  // 取自文件的动态条带设置，文件中零表示未启用，未采集时也默认为零。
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
  // 记录删除目录或迁移前可还原的原路径，改名未取得路径时留空。
  SERDE_STRUCT_FIELD(origPath, Path());
  // 删除请求填入其 UUID，便于关联同一请求的多次记录。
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
  // 向结构化日志写入器声明需按二进制列保存的名字和路径。
  static std::vector<std::string> traceBinaryColumns() {
    // 列名与序列化字段逐一对应，避免把任意路径字节当作 UTF-8 文本。
    return {"entryName", "dstEntryName", "symLinkTarget", "origPath"};
  }
};

}  // namespace hf3fs::meta::server
