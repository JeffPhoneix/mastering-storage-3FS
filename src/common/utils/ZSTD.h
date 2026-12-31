#pragma once
// 在包含头文件前开放静态链接专用声明，供 ChainTable 解码等路径调用 ZSTD_isFrame 和 ZSTD_decompressBound。
#define ZSTD_STATIC_LINKING_ONLY
// 统一引用仓库指定的 Zstd 头文件，压缩级别和出错后的回退由各调用点决定。
#include "third_party/zstd/lib/zstd.h"
