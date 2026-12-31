#pragma once

#include <folly/Utility.h>
#include <folly/experimental/coro/AsyncGenerator.h>

#include "MetaClient.h"
#include "common/utils/Path.h"

namespace hf3fs::meta::client {

// 一次产出同时携带相对路径、目录项和属性，迁移任务据此筛选文件并记录进度。
struct DirEntryInode {
  // 从遍历根以下开始拼接，调用方可接回任务根路径或保存为续扫位置。
  SERDE_STRUCT_FIELD(path, Path{});  // relative to base path
  // 保留父目录中的名称、类型和目标编号，供调用方区分普通文件与目录。
  SERDE_STRUCT_FIELD(entry, DirEntry{});
  // 取自同一页对应下标，迁移筛选直接读取修改时间和文件长度。
  SERDE_STRUCT_FIELD(inode, Inode{});
};

// 由调用方串行推进的深度优先遍历器，各层生成器共用对象内的错误状态。
class RecursiveDirectoryIterator : public folly::MoveOnly {
 public:
  // 构造时只保存遍历条件，调用 open 后才有可供续扫的根目录编号。
  RecursiveDirectoryIterator(MetaClient &metaClient,
                             const flat::UserInfo &userInfo,
                             const Path &basePath,
                             uint32_t bufferSize = 128)
      // 借用客户端发送属性和目录请求，遍历期间须保持客户端存活。
      : metaClient_(metaClient),
        // 复制身份，后续子目录仍使用同一用户检查权限。
        userInfo_(userInfo),
        // 保留任务根路径，生成的相对路径不含这一段。
        basePath_(basePath),
        // 默认每页提示取 128 项，实际页长由服务端决定。
        bufferSize_(bufferSize),
        // 初始无错误，后续 seek 不会清除已记录的失败。
        statusCode_(StatusCode::kOK) {}

  // 校验根路径确为目录并初始化生成器，首个目录页留给 next 请求。
  CoTryTask<Void> open();

  // 每次返回一项，生成器耗尽时以 kIterEnd 区分正常结束和列举失败。
  CoTryTask<DirEntryInode> next();

  // 用相对路径替换当前遍历进度，迁移任务每批从已记录的文件位置重建遍历。
  CoTryTask<Void> seek(Path relativeToBasePath);

  // 从 nodeId 列举，pattern 提供起始位置，prefix 记录到当前目录的相对路径。
  folly::coro::AsyncGenerator<DirEntryInode> dfs(InodeId nodeId, Path pattern, Path prefix = Path());

 private:
  // 各递归层都通过该引用访问同一客户端。
  MetaClient &metaClient_;
  // 每次 stat 和 list 都传递这份身份快照。
  const flat::UserInfo userInfo_;
  // 用于首次解析以及在出错时还原当前目录路径。
  const Path basePath_;
  // 以目录项数为单位传给 list，零值由服务端采用默认页长。
  const uint32_t bufferSize_;
  // 任一层 list 失败都写入这里，外层生成器结束后由 next 读取。
  Status statusCode_;
  // 仅在 open 验证目录成功后赋值，后续 seek 复用该编号。
  InodeId baseInodeId_;
  // 持有当前遍历的挂起点，替换生成器会放弃旧遍历剩余的结果。
  folly::coro::AsyncGenerator<DirEntryInode> currentEntries_;
};

}  // namespace hf3fs::meta::client
