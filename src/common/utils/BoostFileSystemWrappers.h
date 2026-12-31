#pragma once

#include "Path.h"
#include "Result.h"

namespace hf3fs {
// 查询时路径不存在可返回 false，查询本身失败则返回错误，结果不保证后续创建时路径仍空闲。
Result<bool> boostFilesystemExists(const Path &path);

// 检查路径指向的对象是否为目录，保留 Boost 报告的访问错误。
Result<bool> boostFilesystemIsDir(const Path &path);

// 返回单层目录迭代器，后续推进迭代器的错误由遍历方处理。
Result<boost::filesystem::directory_iterator> boostFilesystemDirIter(const Path &path);

// 默认仅创建末级目录，recursive 为真时补齐父目录，成功值表示是否新建。
Result<bool> boostFilesystemCreateDir(const Path &path, bool recursive = false);

// 删除单个目录项，遇到特定缺失错误也可能返回真，不能据此统计删除数。
Result<bool> boostFilesystemRemove(const Path &path);

// 递归删除路径并返回 Boost 统计的删除项数，失败时不回滚。
Result<boost::uintmax_t> boostFilesystemRemoveAll(const Path &path);

// 在 dst 建立以 src 为目标文本的符号链接。
Result<Void> boostFilesystemCreateSymlink(const Path &src, const Path &dst);

// 在 dst 为 src 所指文件增加硬链接，保留原名称。
Result<Void> boostFilesystemCreateHardLink(const Path &src, const Path &dst);

// 将 oldPath 改名为 newPath，失败时返回包含两端路径的错误。
Result<Void> boostFilesystemRename(const Path &oldPath, const Path &newPath);

}  // namespace hf3fs
