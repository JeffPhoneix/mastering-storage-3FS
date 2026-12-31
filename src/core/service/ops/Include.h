#pragma once

// CoreService.cc 通过此头文件取得六种操作的完整定义，以便在各 RPC 协程内按值构造操作。
#include "EchoOperation.h"
// 读取当前配置和查询最近更新记录分别返回配置文本与可选的执行结果。
#include "GetConfigOperation.h"
#include "GetLastConfigUpdateRecordOperation.h"
// 热更新需要服务额外传入鉴权器和调用上下文，使用独立的入口实现。
#include "HotUpdateConfigOperation.h"
// 渲染请求可在配置副本上试更新，供调用方预览变更。
#include "RenderConfigOperation.h"
// 关闭请求通过进程信号触发退出。
#include "ShutdownOperation.h"
