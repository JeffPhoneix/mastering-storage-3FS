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
// 各类别复用文件内的日志器，创建文件的记录可按独立分类配置输出。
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
// 写关闭分类可结合清理标记区分会话关闭来源。
folly::Logger closeWrite("eventlog.CloseWrite");
// 改名分类将源位置与目标位置放在同一条记录中。
folly::Logger rename("eventlog.Rename");
// 符号链接分类保留链接目标，区别于增加硬链接计数。
folly::Logger symlink("eventlog.Symlink");
// 文件和目录的后台回收共用此分类。
folly::Logger gc("eventlog.GC");
// 孤儿迁移尝试单列，避免与直接回收混在一起。
folly::Logger gcOrphan("eventlog.GCOrphan");
// 按权限变更分类查找访问控制信息的修改。
folly::Logger setPermission("eventlog.SetPermission");
// 会话清理分类记录被选中清理的会话。
folly::Logger pruneSession("eventlog.PruneSession");
// 为显式输出的同步事件保留分类，结构化追踪走独立写入器。
folly::Logger sync("eventlog.Sync");
// 特殊节点创建在此记录具体种类。
folly::Logger mknod("eventlog.Mknod");
// 将目录回收进度与具体对象的回收记录分开。
folly::Logger gcProgress("eventlog.GCProgress");
// 未知枚举触发诊断后若进程继续运行，仍有可用的输出分类。
folly::Logger unknown("eventlog.Unknown");
}  // namespace

// 按事件类型返回静态日志器的引用，调用方无需管理分类的生命周期。
static folly::Logger &getLogger(Event::Type type) {
  // 逐项映射类别，未匹配的枚举值落到末尾诊断路径。
  switch (type) {
    // 仅新建文件的事件进入创建分类。
    case Event::Type::Create:
      return create;
    // 目录创建与文件创建使用不同的过滤配置入口。
    case Event::Type::Mkdir:
      return mkdir;
    // 将新增目录项指向已有节点的操作归入硬链接。
    case Event::Type::HardLink:
      return hardLink;
    // 这里记录移除动作，不能据此确认事务最终提交。
    case Event::Type::Remove:
      return remove;
    // 带截断版本的长度变更走截断分类。
    case Event::Type::Truncate:
      return truncate;
    // 写会话开启和关闭分别路由，便于按阶段筛选。
    case Event::Type::OpenWrite:
      return openWrite;
    // 即使由清理触发，关闭事件仍按写关闭输出。
    case Event::Type::CloseWrite:
      return closeWrite;
    // 跨父目录移动也沿用改名分类。
    case Event::Type::Rename:
      return rename;
    // 将携带目标路径的链接创建送入符号链接分类。
    case Event::Type::Symlink:
      return symlink;
    // 目录和文件回收均由生产者用载荷字段区分。
    case Event::Type::GC:
      return gc;
    // 权限修改按独立类别输出，避免混入文件内容变动。
    case Event::Type::SetPermission:
      return setPermission;
    // 清理尝试与实际关闭写会话各自记录。
    case Event::Type::PruneSession:
      return pruneSession;
    // 只有调用文本日志接口的同步事件才会经过此分支。
    case Event::Type::Sync:
      return sync;
    // 孤儿迁移保留独立类别，以便按源和目标核对尝试结果。
    case Event::Type::GCOrphan:
      return gcOrphan;
    // 特殊节点的具体类型留在事件内容中。
    case Event::Type::Mknod:
      return mknod;
    // 任务阶段变化进入进度分类，避免计作逐项回收。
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
    // 转发端把它观察到的对端复制到此字段，本端仍单独保留转发端地址。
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

// 默认输出紧凑格式，具体序列化和错误处理共用带选项的重载。
void Event::log() const {
  // 为本次输出创建独立选项，其他设置沿用库默认值。
  folly::json::serialization_opts opts;
  // 关闭美化缩进，避免为排版把单个事件拆成多行。
  opts.pretty_formatting = false;
  // 省去按键排序的开销，消费者应按字段名取值。
  opts.sort_keys = false;
  // 将格式选项传给同步调用，局部选项在序列化期间有效。
  return log(opts);
}

// 将完整载荷编码后交给对应日志分类，日志调用不提供落盘确认。
void Event::log(const folly::json::serialization_opts &opts) const {
  try {
    // 先生成 JSON 字符串，打印失败时不会向事件分类发送部分内容。
    auto msg = folly::json::serialize(data, opts);
    // 使用构造时保存的类别选择日志器，载荷中的同名字段不参与路由。
    auto logger = getLogger(type);
    // 按信息级别提交消息，实际输出受该分类的日志配置控制。
    FB_LOG(logger, INFO, msg);
  // 仅捕获 JSON 打印异常，记录错误后放弃本条输出，不向元数据操作返回错误。
  } catch (folly::json::print_error &exception) {
    XLOGF(ERR, "Event failed to serialize to json, type {}, error {}", magic_enum::enum_name(type), exception.what());
  }
}

}  // namespace hf3fs::meta::server