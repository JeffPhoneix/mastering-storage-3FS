#pragma once

// CoreService.cc 在各 RPC 协程内按值构造下列操作，NewCoreService 另行实现同一组接口。
#include "EchoOperation.h"
#include "GetConfigOperation.h"
#include "GetLastConfigUpdateRecordOperation.h"
// 只有热更新不走 DEFINE_CORE_METHOD，入口还要把鉴权器和调用上下文传给 handle。
#include "HotUpdateConfigOperation.h"
#include "RenderConfigOperation.h"
#include "ShutdownOperation.h"
