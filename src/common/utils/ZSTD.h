#pragma once
// 在包含头文件前开放静态链接专用声明，供 ChainTable 解码等路径调用 ZSTD_isFrame 和 ZSTD_decompressBound。
#define ZSTD_STATIC_LINKING_ONLY
// SerdeBuffer::create 整包压缩失败可改发未超限的原文，decodeChainTableValue 识别出帧后解压失败则直接返回错误。
#include "third_party/zstd/lib/zstd.h"
