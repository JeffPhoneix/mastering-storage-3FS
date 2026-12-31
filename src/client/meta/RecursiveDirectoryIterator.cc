#include "RecursiveDirectoryIterator.h"

namespace hf3fs::meta::client {

// 先解析遍历根，避免在每次恢复迁移进度时重新按路径查找。
CoTryTask<Void> RecursiveDirectoryIterator::open() {
  // 从文件系统根查询任务路径，末段为符号链接时读取链接本身。
  auto statRes = co_await metaClient_.stat(userInfo_, InodeId::root(), basePath_, false);
  // 路径不存在或查询失败时直接交回原错误，不初始化遍历。
  CO_RETURN_ON_ERROR(statRes);

  // 只接受目录，因此指向目录的末段符号链接也无法通过检查。
  if (!statRes->isDirectory()) {
    XLOGF(ERR, "Base path '{}' is not a directory", basePath_);
    // 将类型错误与稍后遍历到末尾的信号分开。
    co_return makeError(MetaCode::kNotDirectory);
  }

  // 记住已验证的目录编号，子目录遍历和重新定位都无需重复解析根路径。
  baseInodeId_ = statRes->id;
  XLOGF(DBG3, "Found inode id of base path '{}': {}", basePath_, baseInodeId_);

  // 空路径让首层从空名称游标起步。
  auto seekRes = co_await seek(Path());
  // 复用曾经失败的遍历器时，保留的错误也会在此返回。
  CO_RETURN_ON_ERROR(seekRes);

  // CopyTask 随后还会按作业进度重新 seek，首次 list 才检查目录读权限。
  co_return Void{};
}

// 迁移任务按剩余并发名额逐次拉取，停止拉取时生成器停在当前产出点。
CoTryTask<DirEntryInode> RecursiveDirectoryIterator::next() {
  // 恢复顶层协程，可能连带等待子目录分页或子项产出。
  auto item = co_await currentEntries_.next();
  // 只要有产出就先交付，错误状态留到生成器无值时检查。
  if (item) {
    // 将本项交给调用方，下一次恢复后才继续扫描。
    co_return item.value();
  } else {
    // 列举失败同样会结束生成器，优先向调用方传回保存的错误。
    if (!statusCode_) co_return makeError(statusCode_);
    // CopyTask 收到 kIterEnd 仍会处理本批已选文件，其他错误则在本批入库前返回。
    co_return makeError(MetaCode::kIterEnd);
  }
}

// 丢弃原挂起位置，从同一个根目录按传入的相对路径重新开始。
CoTryTask<Void> RecursiveDirectoryIterator::seek(Path relativeToBasePath) {
  // 创建惰性生成器，新的 list 请求要等 next 驱动才会发出。
  currentEntries_ = dfs(baseInodeId_, relativeToBasePath);
  // 此处只能看到此前留下的错误，重建生成器没有重置状态。
  if (!statusCode_) co_return makeError(statusCode_);
  // 定位成功不保证下一页可读。
  co_return Void{};
}

// 每层协程保留本目录的页和游标，先产出目录项再进入它的子树。
folly::coro::AsyncGenerator<DirEntryInode> RecursiveDirectoryIterator::dfs(InodeId nodeId, Path pattern, Path prefix) {
  // 整段路径用作本层排他游标，例如传入 a/b 时，根目录中排在它之前的 a 已被跳过。
  std::string lastEntryName = pattern.string();
  XLOGF(DBG3, "DFS: inode {} pattern '{}' prefix '{}'", nodeId, pattern, prefix);

  // 每轮请求当前目录的一页，页内子树遍历结束后再检查是否续页。
  for (int loop = 1;; loop++) {
    // 按目录编号请求一页及对应属性，只有同时启用 inode_routing 和 inode_routing_reads 才用该编号预测归属。
    auto listRes = co_await metaClient_.list(userInfo_, nodeId, std::nullopt, lastEntryName, bufferSize_, true);
    // 包括客户端补查延迟文件长度失败在内，整页出错就停止本层。
    if (!listRes) {
      // 生成器没有单独的错误返回值，借遍历器成员把失败传给外层。
      statusCode_ = std::move(listRes.error());
      XLOGF(ERR, "Failed to list entries in {} #{}, error: {}", basePath_ / prefix, nodeId, statusCode_);
      // 子层结束只让父层的拉取循环退出，父层仍可能继续产出同页兄弟项。
      co_return;
    }

    XLOGF(DBG3,
          "Loop #{}: inode {} pattern '{}' prefix '{}' last entry '{}'",
          loop,
          nodeId,
          pattern,
          prefix,
          lastEntryName);

    // 按服务端返回顺序遍历本页，递归挂起期间本层仍持有响应。
    for (size_t entryIdx = 0; entryIdx < listRes->entries.size(); entryIdx++) {
      // 目录项提供名称和递归所需的 inode 编号。
      const auto &entry = listRes->entries[entryIdx];
      // 请求了属性，服务端过滤条目时会同步压缩两个数组。
      const auto &inode = listRes->inodes[entryIdx];
      // 拼出相对作业根的路径，进入子目录时再把它作为下一层前缀。
      auto fullPath = prefix / entry.name;
      // 空模式接纳全部条目，否则以整个剩余路径字符串为比较下界。
      bool match = pattern.empty() || entry.name >= pattern.string();

      XLOGF(DBG1,
            "Entry #{}/{} {} '{}' {} {}",
            entryIdx + 1,
            listRes->entries.size(),
            entry.type,
            entry.name,
            inode.id,
            match ? "matched" : "skipped");

      // 匹配的目录先交给调用者，恢复执行后才读取其内容。
      if (match) {
        // 复制本页的名称、属性和相对路径，调用者无需持有整页响应。
        co_yield DirEntryInode{.path = fullPath, .entry = entry, .inode = inode};
      // 只有本页实际返回了与首段同名的项，才有机会沿未匹配的目录继续下钻。
      } else if (entry.name != pattern.begin()->string()) {
        // 其他未匹配条目连同可能的子树一起跳过。
        continue;
      }

      // 所有非目录项都在更新游标前跳过，指向目录的符号链接也不会被跟随。
      if (!entry.isDirectory()) continue;

      // 为当前子目录单独构造剩余定位路径。
      Path tailPath;
      // 从第二段开始复制，代码在空模式下也会递增起始迭代器。
      for (auto iter = ++pattern.begin(); iter != pattern.end(); iter++) {
        // 保留后续各段之间的路径分隔关系。
        tailPath /= *iter;
      }

      // 后续兄弟目录也沿用同一尾路径，例如以 a/b 定位后进入 c 仍从 b 之后列举。
      auto dirEntries = dfs(entry.id, tailPath, fullPath);
      // 首次拉取子项之前只检查已有错误，尚未执行新生成器的主体。
      if (!statusCode_) co_return;

      // 一次只向子树拉取一项，子生成器无值后回到本页。
      while (auto item = co_await dirEntries.next()) {
        // 向上逐层转交结果，外部再次调用 next 才会继续下钻。
        co_yield item.value();
      }

      // 游标只推进到最后走完的目录，若 more 为真，排在它后面的文件可能再次返回。
      lastEntryName = entry.name;
    }

    // 仅 more 为假才结束本层，整页没有目录且还有后页时会用原游标再读。
    if (!listRes->more) break;
  }
}

}  // namespace hf3fs::meta::client
