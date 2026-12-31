#include "meta/event/Event.h"

#include <cassert>
#include <folly/json.h>
#include <folly/logging/Logger.h>
#include <folly/logging/LoggerDB.h>
#include <folly/logging/xlog.h>

#include "common/utils/MagicEnum.hpp"
#include "common/utils/Result.h"
#include "fbs/meta/Service.h"

namespace hf3fs::meta::server {
namespace {
// 各类文本事件复用文件内的日志器，可按 eventlog 下的分类分别配置输出。
folly::Logger create("eventlog.Create");
// 单独接收创建目录的事件，便于与普通文件创建分开筛选。
folly::Logger mkdir("eventlog.Mkdir");
// 按硬链接分类查看同一节点新增名字时的链接计数。
folly::Logger hardLink("eventlog.HardLink");
// 目录项移除在此输出，后台释放资源另有回收分类。
folly::Logger remove("eventlog.Remove");
// 按截断分类查找长度和截断版本的变化。
folly::Logger truncate("eventlog.Truncate");
// 写打开分类保留打开时的长度及是否请求截断。
folly::Logger openWrite("eventlog.OpenWrite");
// 写关闭的 prune 字段来自关闭请求，与清理前的 PruneSession 事件分开记录。
folly::Logger closeWrite("eventlog.CloseWrite");
// 改名分类将源位置与目标位置放在同一条记录中。
folly::Logger rename("eventlog.Rename");
// 符号链接分类保留链接目标，区别于增加硬链接计数。
folly::Logger symlink("eventlog.Symlink");
// 文件和目录的后台回收共用此分类。
folly::Logger gc("eventlog.GC");
// 孤儿迁移尝试单列，避免与直接回收混在一起。
folly::Logger gcOrphan("eventlog.GCOrphan");
// 权限事件的 perm 字段保存整个结果 ACL 的 JSON 字符串。
folly::Logger setPermission("eventlog.SetPermission");
// 会话清理分类记录被选中清理的会话。
folly::Logger pruneSession("eventlog.PruneSession");
// 保留同步日志分类，当前批量同步的 Sync 追踪不经过这里。
folly::Logger sync("eventlog.Sync");
// 特殊节点创建在此记录具体种类。
folly::Logger mknod("eventlog.Mknod");
// 将目录回收进度与具体对象的回收记录分开。
folly::Logger gcProgress("eventlog.GCProgress");
// 未知枚举触发诊断后若进程继续运行，仍有可用的输出分类。
folly::Logger unknown("eventlog.Unknown");
}  // namespace

// 按事件类型选择日志器，JSON 载荷中的 event 字段不参与路由。
static folly::Logger &getLogger(Event::Type type) {
  switch (type) {
    case Event::Type::Create:
      return create;
    case Event::Type::Mkdir:
      return mkdir;
    case Event::Type::HardLink:
      return hardLink;
    case Event::Type::Remove:
      return remove;
    case Event::Type::Truncate:
      return truncate;
    case Event::Type::OpenWrite:
      return openWrite;
    case Event::Type::CloseWrite:
      return closeWrite;
    case Event::Type::Rename:
      return rename;
    case Event::Type::Symlink:
      return symlink;
    case Event::Type::GC:
      return gc;
    case Event::Type::SetPermission:
      return setPermission;
    case Event::Type::PruneSession:
      return pruneSession;
    case Event::Type::Sync:
      return sync;
    case Event::Type::GCOrphan:
      return gcOrphan;
    case Event::Type::Mknod:
      return mknod;
    case Event::Type::GCProgress:
      return gcProgress;
  }
  // 未识别的类型报告原始数值，调试构建下致命诊断可能终止进程。
  XLOGF(DFATAL, "Unknown type {}", (int)type);
  // 诊断返回时将事件送入兜底分类，避免误归到已知操作。
  return unknown;
}

// 按请求的转发标记补充地址，区分接收端观察值与上一跳传来的值。
Event &Event::addRequestIps(const ReqBase &req) {
  // 接收服务按当前连接填写对端，即使没有传输上下文也保留该字段。
  addField("peerIp", req.peerIp);
  // 仅转发时采纳请求中的来源字段，直连请求不据此声明客户端地址。
  if (req.forward) {
    // 正常转发时上游把所见对端复制到 clientIp，接收端仅凭转发标记无法验证该地址。
    addField("clientIp", req.clientIp);
  }
  // 返回同一事件，让调用方继续追加操作特有的字段。
  return *this;
}

// 结构化记录沿用文本事件的地址来源规则，以可选值表示缺失。
void MetaEventTrace::setRequestIps(const ReqBase &req) {
  // 复制当前连接的对端，追踪写入时无需保留请求对象。
  peerIp = req.peerIp;
  // 转发时保留来源字符串，直连时显式置空以免沿用先前的地址。
  clientIp = req.forward ? std::make_optional(req.clientIp) : std::nullopt;
}

// 默认输出紧凑 JSON，不保证字段顺序。
void Event::log() const {
  folly::json::serialization_opts opts;
  // 关闭美化缩进，避免为排版把单个事件拆成多行。
  opts.pretty_formatting = false;
  // 省去按键排序的开销，消费者应按字段名取值。
  opts.sort_keys = false;
  return log(opts);
}

// 将完整载荷编码后交给对应日志分类，日志调用不提供落盘确认。
void Event::log(const folly::json::serialization_opts &opts) const {
  try {
    // 先生成 JSON 字符串，打印失败时不会向事件分类发送部分内容。
    auto msg = folly::json::serialize(data, opts);
    // 序列化先于日志级别检查，即使分类关闭也可能触发打印异常。
    auto logger = getLogger(type);
    // 按信息级别提交消息，实际输出受该分类的日志配置控制。
    FB_LOG(logger, INFO, msg);
  // 这里只捕获 JSON 打印异常，记录错误后正常返回，调用方仍可继续追加结构化追踪。
  } catch (folly::json::print_error &exception) {
    XLOGF(ERR, "Event failed to serialize to json, type {}, error {}", magic_enum::enum_name(type), exception.what());
  }
}

}  // namespace hf3fs::meta::server