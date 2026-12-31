#include "meta/store/MetaStore.h"

#include <cassert>
#include <fmt/core.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <utility>

#include "common/app/NodeId.h"
#include "common/kv/ITransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "fbs/meta/Schema.h"
#include "fbs/mgmtd/ChainRef.h"
#include "meta/components/ChainAllocator.h"
#include "meta/store/DirEntry.h"
#include "meta/store/Inode.h"
#include "meta/store/Operation.h"
#include "meta/store/Utils.h"

namespace hf3fs::meta::server {

// 把用户目录树和回收目录树的初始化封装为可在同一事务内反复执行的操作。
class InitFsOp : public IOperation<Void> {
 public:
  // 借用调用方的链分配器，并保存一份独立的根布局供各次尝试使用。
  InitFsOp(IChainAllocator &chainAlloc, Layout rootLayout)
      : chainAlloc_(chainAlloc),
        rootLayout_(std::move(rootLayout)) {}

  // 向驱动声明可能写入，驱动在查询两棵树是否存在前就能执行只读检查。
  bool isReadOnly() final { return false; }
  // 只把缺失的根写入传入事务，提交由外部事务执行器负责。
  CoTryTask<Void> run(IReadWriteTransaction &txn) final {
    XLOGF(INFO, "MetaStore::initFs");
    // 先校验布局参数，非空链列表还要逐项确认路由中有链且包含目标。
    auto valid = co_await chainAlloc_.checkLayoutValid(rootLayout_);
    // 布局检查先于存在性检查，即使无需建根也可能在此失败。
    if (valid.hasError()) {
      XLOGF(ERR, "RootLayout is not valid, {}", valid.error());
      // 原样传播布局错误，两个根都还没有写入。
      co_return makeError(std::move(valid.error()));
    }

    // check tree roots exist
    // 只对成功读取的可选节点判断存在性，保留底层读取错误。
    auto exists = [](auto &val) { return val.has_value(); };
    // 普通事务读检查用户根，使并发创建同一根能在提交时发生冲突。
    auto root = (co_await Inode::load(txn, InodeId::root())).then(exists);
    // 在同一事务内独立检查回收根，允许只补齐缺失的一棵树。
    auto gcRoot = (co_await Inode::load(txn, InodeId::gcRoot())).then(exists);
    // 两次读取都已发出并返回，优先报告用户根的读取错误。
    CO_RETURN_ON_ERROR(root);
    // 回收根读取失败也要在任何建根写入之前退出。
    CO_RETURN_ON_ERROR(gcRoot);

    // 仅在用户根缺失时初始化，保留已有根的布局和时间。
    if (!*root) {
      // no root, need create a root
      // root Inode's parent is itself, this simplify path resolution: eg /../../../a -> /a
      // 以自身为父目录，配合根权限、指定布局和毫秒对齐的创建时间构造用户根。
      Inode root = Inode::newDirectory(InodeId::root(),
                                       InodeId::root(),
                                       "/",
                                       Acl::root(),
                                       rootLayout_,
                                       UtcClock::now().castGranularity(1_ms));
      // 写入前还会校验根目录类型和权限，失败时不再尝试创建回收根。
      CO_RETURN_ON_ERROR(co_await root.store(txn));
    }
    // 回收根存在与否独立于用户根，不要求两者同时缺失。
    if (!*gcRoot) {
      // no GC root, need create a GC root
      // 回收树也以自身为父目录，但采用专用权限和无效布局，不继承用户根布局。
      Inode gcRoot = Inode::newDirectory(InodeId::gcRoot(),
                                         InodeId::gcRoot(),
                                         "/",
                                         Acl::gcRoot(),
                                         Layout() /* Invalid layout */,
                                         UtcClock::now().castGranularity(1_ms));
      // 写入失败将使整个尝试报错，外层不会提交先前暂存的用户根。
      CO_RETURN_ON_ERROR(co_await gcRoot.store(txn));
    }

    // 两个根均已存在或已暂存，交由调用方完成事务。
    co_return Void();
  }

  // NOTE: these function won't be called in InitCluster.cc
  // 初始化不保留单次尝试的事件或响应，重试无需额外复位。
  void retry(const Status &) final {}
  // 初始化没有待唤醒的请求，完成回调无需发布结果。
  void finish(const Result<Void> &) final {}

 private:
  // 分配器由外部持有，须在布局校验协程结束前保持有效。
  IChainAllocator &chainAlloc_;
  // 按值保留用户根布局，重试时仍可用原参数构造目录。
  Layout rootLayout_;
};

// 允许集群初始化代码在没有完整元数据服务实例时构造建根操作。
MetaStore::OpPtr<Void> MetaStore::initFileSystem(IChainAllocator &chainAlloc, Layout rootLayout) {
  // 返回独占的操作对象，工厂本身不访问键值存储。
  return std::make_unique<InitFsOp>(chainAlloc, rootLayout);
}

class BenchRpcOp : public ReadOnlyOperation<TestRpcRsp> {
 public:
  BenchRpcOp(MetaStore &store)
      : ReadOnlyOperation<TestRpcRsp>::ReadOnlyOperation<TestRpcRsp>(store) {}
  CoTryTask<TestRpcRsp> run(IReadOnlyTransaction &) override { co_return TestRpcRsp{}; }
};

MetaStore::OpPtr<TestRpcRsp> MetaStore::testRpc(const TestRpcReq &) { return std::make_unique<BenchRpcOp>(*this); }

}  // namespace hf3fs::meta::server
