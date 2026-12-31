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

  // 此时只完成定位，目录读取权限还要等 list 检查。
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
    // 迁移任务将此错误码视为正常耗尽，其他错误会中断任务。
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
  // 首次请求直接用整个剩余路径作排他游标，多段路径也没有先拆出首段。
  std::string lastEntryName = pattern.string();
  XLOGF(DBG3, "DFS: inode {} pattern '{}' prefix '{}'", nodeId, pattern, prefix);

  // 每轮请求当前目录的一页，页内子树遍历结束后再检查是否续页。
  for (int loop = 1;; loop++) {
    // 按目录编号直接列举，要求同时取回属性，页长只作为提示。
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
      // 前缀从空路径开始累积，迁移任务用此相对路径更新断点。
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
      // 未达到下界时只允许与首段同名的条目继续尝试下钻。
      } else if (entry.name != pattern.begin()->string()) {
        // 其他未匹配条目连同可能的子树一起跳过。
        continue;
      }

      // 普通文件和符号链接到此结束，本轮不会更新分页游标。
      if (!entry.isDirectory()) continue;

      // 为当前子目录单独构造剩余定位路径。
      Path tailPath;
      // 从第二段开始复制，代码在空模式下也会递增起始迭代器。
      for (auto iter = ++pattern.begin(); iter != pattern.end(); iter++) {
        // 保留后续各段之间的路径分隔关系。
        tailPath /= *iter;
      }

      // 以子目录编号下钻，每个进入的目录都沿用去掉首段的模式。
      auto dirEntries = dfs(entry.id, tailPath, fullPath);
      // 首次拉取子项之前只检查已有错误，尚未执行新生成器的主体。
      if (!statusCode_) co_return;

      // 一次只向子树拉取一项，子生成器无值后回到本页。
      while (auto item = co_await dirEntries.next()) {
        // 向上逐层转交结果，外部再次调用 next 才会继续下钻。
        co_yield item.value();
      }

      // 只有走完目录分支才推进游标，整页无目录且仍有后页时可能重复请求同一页。
      lastEntryName = entry.name;
    }

    // 以服务端的 more 判断本层是否结束，不能根据本页条数推断。
    if (!listRes->more) break;
  }
}

}  // namespace hf3fs::meta::client
