#pragma once

#include <cstddef>
#include <cstdint>
#include <fmt/core.h>
#include <folly/Random.h>
#include <folly/Synchronized.h>
#include <folly/logging/xlog.h>
#include <map>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "client/mgmtd/ICommonMgmtdClient.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/Shuffle.h"
#include "fbs/meta/Schema.h"
#include "fbs/mgmtd/MgmtdTypes.h"
namespace hf3fs::meta::server {

// 分配器通过管理客户端取得本地路由视图。
using ICommonMgmtdClient = hf3fs::client::ICommonMgmtdClient;
// 一次校验持有同一份客户端路由，供多个链引用共同查询。
using RoutingInfo = hf3fs::client::RoutingInfo;

// 为元数据操作提供既有布局校验和空布局选链两种入口。
class IChainAllocator {
 public:
  // 共享管理客户端，使派生分配器能够随请求读取路由。
  IChainAllocator(std::shared_ptr<ICommonMgmtdClient> mgmtdClient)
      : mgmtdClient_(mgmtdClient) {}
  // 允许通过接口指针释放具体分配器。
  virtual ~IChainAllocator() = default;

  // 允许尚未选链的布局，已有链时还要求每条引用能解析到含目标的链。
  virtual CoTryTask<void> checkLayoutValid(const Layout &layout) {
    // 先校验块大小、条带宽度、增长策略和布局形式，失败即返回原错误。
    CO_RETURN_ON_ERROR(layout.valid(true));

    // 空模板也须指定非零表号，但普通目录可在尚未查到这张表时保存模板。
    if (!layout.empty()) {
      // 保留路由共享指针，防止遍历期间所查表和链失去所属视图。
      auto routing = getRoutingInfo();

      // 显式列表直接取索引，范围布局则按持久化种子展开顺序。
      const auto &chains = layout.getChainIndexList();
      // 逐个验证条带槽位引用的链，遇到首个错误就停止。
      for (auto index : chains) {
        // 表号和版本同时为零时索引直指链号，否则按指定表版本解析。
        auto ref = flat::ChainRef{layout.tableId, layout.tableVersion, index};
        // 引用无法解析或对应链不存在时，拒绝将该布局交给后续文件操作。
        if (auto chain = routing->getChain(ref); !chain) {
          XLOGF(ERR, "Layout contains a not found ChainRef {}", ref);
          // 将无法解析的引用带回调用方，便于区分表版本和索引问题。
          co_return makeError(MetaCode::kInvalidFileLayout, fmt::format("{} not found", ref));
        // 即使链记录存在，空目标列表也无法承载数据。
        } else if (chain->targets.empty()) {
          XLOGF(ERR, "Chain {} has no target", chain->chainId);
          // 这里只要求链记录列出目标，不逐个查目标记录或检查副本是否在线。
          co_return makeError(MetaCode::kInvalidFileLayout, fmt::format("Chain {} has no target", chain->chainId));
        }
      }
    }
    // 已有布局到此完成检查，空模板随后选出的链不会自动再经过这段逐链校验。
    co_return Void{};
  }

  // 成功时原地补齐空布局，已选链的有效布局保持原样。
  virtual CoTryTask<void> allocateChainsForLayout(Layout &layout) = 0;

 protected:
  // 轮转路径借用 raw() 中的链表指针，须持有这份共享视图直到读完表。
  std::shared_ptr<RoutingInfo> getRoutingInfo() { return mgmtdClient_->getRoutingInfo(); }

  // 与服务及回退分配器共享客户端，路由更新由客户端管理。
  std::shared_ptr<ICommonMgmtdClient> mgmtdClient_;
};

// 不依赖磁盘采样，按链表和条带宽度分别轮转起始索引。
class RoundRobinChainAllocator : public IChainAllocator {
 public:
  // 把路由客户端交给基类，轮转位置由当前实例独立维护。
  RoundRobinChainAllocator(std::shared_ptr<ICommonMgmtdClient> mgmtdClient)
      : IChainAllocator(std::move(mgmtdClient)) {}

  // 用进程内游标为通过校验的空布局选择下一段链。
  CoTryTask<void> allocateChainsForLayout(Layout &layout) final {
    // 通用流程确认链数足够后才同步调用此回调，引用的布局仍在本次调用内。
    co_return co_await allocateChainsForLayout(layout, [&](size_t chainCnt) {
      // 取请求的表号，将不同链表的轮转进度隔离。
      auto tableId = layout.tableId;
      // 一次分配跨过一个条带所需的链数。
      auto stripeSize = layout.stripeSize;
      // 相同表和宽度共享游标，版本变化时按实际链数重新取模。
      auto key = RoundRobinKey(tableId, stripeSize);
      // 互斥覆盖查找、首次初始化和推进，防止并发请求读到同一轮旧游标。
      auto guard = roundRobin_.lock();
      // 查找该组合上一次留下的零基偏移。
      auto iter = guard->find(key);
      // 首次使用才随机选起点，后续请求沿已有位置继续。
      if (iter == guard->end()) {
        // start with random value
        // 将随机偏移向下对齐到条带宽度的整数倍。
        auto initial = folly::Random::rand32(chainCnt) / stripeSize * stripeSize;
        // 在锁内登记初始偏移，本次直接使用新建记录。
        iter = guard->insert({key, initial}).first;
      }
      // 把偏移折回当前表范围，再转成布局使用的一基索引。
      auto res = (iter->second % chainCnt) + 1;
      // 提前推进一个条带并环回，后续找种子失败也不回滚游标。
      iter->second = (iter->second + stripeSize) % chainCnt;
      // 交出本次起点，回调退出时释放互斥锁。
      return res;
    });
  }

  // 统一负责表版本解析和范围编码，把起点选择留给传入的策略。
  CoTryTask<void> allocateChainsForLayout(Layout &layout, auto &&roundRobin) {
    // 先拒绝非法请求，避免用零宽度推进游标。
    CO_RETURN_ON_ERROR(co_await checkLayoutValid(layout));
    // 已指定的链通过校验后无需重新选取。
    if (!layout.empty()) {
      // 保留已有顺序，也不消耗轮转位置。
      co_return Void{};
    }

    // 从待补全的布局读取目标表及调用者指定的版本。
    auto tableId = layout.tableId;
    // 版本为零表示在本次路由中取最新表。
    auto tableVersion = layout.tableVersion;

    // 持有路由直到表版本和链数使用完毕。
    auto routing = getRoutingInfo();
    // 精确版本不存在时查表失败，不自动改用其他版本。
    const auto *table = routing->raw()->getChainTable(tableId, tableVersion);
    // 找不到请求的链表时不能推算起点和轮转周期。
    if (!table) {
      XLOGF(ERR, "Failed to find ChainTable with {} and {}", tableId, tableVersion);
      // 把缺失的表号和版本作为布局错误返回。
      co_return makeError(MetaCode::kInvalidFileLayout,
                          fmt::format("ChainTable with {} and {} not found", tableId, tableVersion));
    // 范围布局要求持久化具体版本，查到版本零也不能使用。
    } else if (!table->chainTableVersion) {
      XLOGF(ERR, "Invalid table {} version {}", tableId, tableVersion);
      // 拒绝把仍表示最新版本的占位值写入链范围。
      co_return makeError(MetaCode::kInvalidFileLayout,
                          fmt::format("Invalid chain table {} version {}", tableId, tableVersion));
    }
    // 轮转只要求表能容纳一个完整条带，表长可以不是条带宽度的整数倍。
    auto chainCnt = table->chains.size();
    // 空表不能取模，链数不足则一个条带会重复经过同一表位置。
    if (chainCnt < layout.stripeSize || chainCnt == 0) {
      XLOGF(ERR,
            "Failed to allocate for layout {}, chain table {} have only {} chains.",
            layout,
            tableId.toUnderType(),
            chainCnt);
      // 在消耗轮转位置之前向上层报告容量不足的布局错误。
      co_return makeError(
          MetaCode::kInvalidFileLayout,
          fmt::format("try to allocate {} chains from {}, found {}", layout.stripeSize, tableId, chainCnt));
    }
    // 回调返回一基起点，越过表尾的后续索引由路由按链数环回。
    auto chainBegin = roundRobin(chainCnt);
    // pick a shuffle seed
    // 最多尝试一千个种子，要求兼容的洗牌实现给出相同排列。
    auto seed = find_safe_seed(layout.stripeSize);
    // 搜索耗尽会先记录 DFATAL，若继续执行则以空值表示失败。
    if (!seed) {
      // 轮转路径把种子耗尽报告为忙，此时尚未回填版本和范围。
      co_return makeError(MetaCode::kBusy, "Failed to find safe shuffle seed");
    }
    // 固定本轮查到的实际版本，避免以后随最新表改变位置含义。
    layout.tableVersion = table->chainTableVersion;
    // 只保存起点、洗牌算法和种子，读写时按条带宽度还原链序列。
    layout.chains = Layout::ChainRange(chainBegin, Layout::ChainRange::STD_SHUFFLE_MT19937, *seed);
    // 只复检新范围的布局结构，不再调用 checkLayoutValid 解析每条链。
    if (auto valid = layout.valid(false); valid.hasError()) {
      XLOGF(DFATAL, "Layout is not valid after alloc {}, error {}", layout, valid.error());
      // 透传校验错误，已经写入的布局字段不会在此恢复。
      CO_RETURN_ERROR(valid);
    }

    // 返回的是布局选择结果，文件元数据仍由调用者写入事务。
    co_return Void{};
  }

 private:
  // 用表号与条带宽度组成键，不同宽度各自推进。
  using RoundRobinKey = std::pair<flat::ChainTableId, size_t>;
  // 互斥表保存下次分配的零基偏移，仅在当前分配器实例内共享。
  folly::Synchronized<std::map<RoundRobinKey, uint32_t>, std::mutex> roundRobin_;
};

}  // namespace hf3fs::meta::server
