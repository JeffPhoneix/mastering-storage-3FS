// 使用块引擎的字节单位 Size 和组位图定义，容量换算与槽位分配共用同一组宽。
use super::super::*;
// 统计读取可绕过分配器互斥锁，每个数值单独通过原子操作访问。
use std::sync::atomic::{AtomicU64, Ordering};

// 每种块大小共享一份计数，组池维护整组容量，槽位分配器维护占用和引用变化。
#[derive(Default)]
pub struct AllocatorCounter {
    // 一个物理槽位对应的字节数，同一分配器内所有组共用。
    pub chunk_size: Size,
    // 按已登记的组数折算总槽数，后台已申请空间但尚未写成空位图的组不计入。
    pub allocated_chunks: AtomicU64,
    // 已分配组内未占用的槽数，包含空组的全部槽和冻结组中的空槽。
    pub reserved_chunks: AtomicU64,
    // 内存引用表中不同物理位置的数量，已持久化但无人引用的位置不计入。
    pub position_count: AtomicU64,
    // 所有位置的内存引用数之和，首块和附加块分别计数，克隆外层 Arc 不增加它。
    pub position_rc: AtomicU64,
    // 位图中全部槽位都已占用的组数，释放其中任一槽即转为活动组。
    /// Number of groups where all 256 slots are occupied.
    pub full_groups: AtomicU64,
    // 部分占用的组数，压缩期间从可分配集合移出的冻结组仍归此类。
    /// Number of groups that are partially used (1–255 slots occupied).
    pub active_groups: AtomicU64,
    // 已预分配且未占用的组数，后台摘走待打洞的组在回收成功前仍计入。
    /// Number of groups that have been fallocated but are fully empty (0 slots used),
    /// waiting to be handed out to the chunk allocator.
    pub empty_groups: AtomicU64,
}

// 按 C 布局输出统计值，字段顺序和宽度须与跨语言转换使用的 RawUsedSize 一致。
#[derive(Default, Clone, Copy, PartialEq, Eq, Debug)]
#[repr(C)]
pub struct UsedSize {
    // 整组已分配容量的字节总数，包含预留空间，不能直接当作有效数据长度。
    pub allocated_size: Size,
    // 未占用槽位折算的字节数，StorageTargets 将其加到文件系统空闲量中。
    pub reserved_size: Size,
    // 按物理位置去重后的引用表条目数，与持久化位图的置位数可以不同。
    /// Distinct positions with live in-memory Chunk objects.
    pub position_count: u64,
    // 每个非空物理段各计一次引用，一个多段 Chunk 可贡献多次，内联块不贡献引用。
    /// Number of live Chunk objects, independent of their Arc strong counts.
    pub position_rc: u64,
    // 已满组的个数，跨规格求和后各组对应的字节数可以不同。
    /// Number of fully occupied groups for this chunk size.
    pub full_groups: u64,
    // 部分占用组的个数，不能据此判断当前有多少组可接收新写入。
    /// Number of partially used groups for this chunk size.
    pub active_groups: u64,
    // 已保留空间的空组个数，未分配的编号空洞不占此项。
    /// Number of fallocated-but-empty groups waiting to be used.
    pub empty_groups: u64,
}

// 各规格先独立换算容量，再逐项相加，避免把不同大小的槽位当成同一单位。
impl std::ops::Add for UsedSize {
    // 合并后保留完整统计结构，便于继续叠加其他规格。
    type Output = Self;

    // 按值合并两份统计，不修改分配器中的原子计数。
    fn add(self, rhs: Self) -> Self {
        UsedSize {
            // 两项容量都以字节计，预留量已包含在分配量中。
            allocated_size: self.allocated_size + rhs.allocated_size,
            reserved_size: self.reserved_size + rhs.reserved_size,
            // 不同规格的物理位置分属各自的分配器，可直接累加条目数。
            position_count: self.position_count + rhs.position_count,
            // 累加各位置的引用次数，保留同一位置被多次引用的贡献。
            position_rc: self.position_rc + rhs.position_rc,
            // 三类组都按个数累加，冻结组仍算活动组。
            full_groups: self.full_groups + rhs.full_groups,
            active_groups: self.active_groups + rhs.active_groups,
            empty_groups: self.empty_groups + rhs.empty_groups,
        }
    }
}

// 让 Allocators::used_size 能对标准规格的统计迭代器直接求和。
impl std::iter::Sum for UsedSize {
    // 消费各分配器提供的统计值，生成可继续叠加精确规格的总计。
    fn sum<I: Iterator<Item = Self>>(iter: I) -> Self {
        // 用全零统计作起点，空迭代器也能返回有效结果。
        let mut s = UsedSize::default();
        // 逐档累加已换算的统计，调用方随后再加上精确档。
        for i in iter {
            s = s + i;
        }
        s
    }
}

// 把启动时的位图恢复、运行时的增减和对外采样集中到同一计数对象。
impl AllocatorCounter {
    // 按当前文件集合的块大小创建计数器，已有组的数量稍后由加载流程填入。
    pub fn new(chunk_size: Size) -> Self {
        Self {
            // 固定单槽容量，后续只需更新槽数即可换算字节。
            chunk_size,
            // 组数、槽数和内存引用统计均从零开始。
            ..Default::default()
        }
    }

    // 读取本规格已取得文件空间的槽位总数。
    pub fn allocated_chunks(&self) -> u64 {
        // 以 Acquire 读取初始化发布或后续更新的单项值，包含已用和预留两部分。
        self.allocated_chunks.load(Ordering::Acquire)
    }

    // 读取已分配空间中剩余的空闲槽数。
    pub fn reserved_chunks(&self) -> u64 {
        // 单独采样预留槽数，读取本身不会为调用方锁定任何空槽。
        self.reserved_chunks.load(Ordering::Acquire)
    }

    // 将预留槽数换算为字节，压缩选组时用它与预留上限比较。
    pub(crate) fn reserved_size(&self) -> Size {
        // 空组和冻结组的空槽都计入，超过上限后仍须有可冻结的活动组才能开始迁移。
        self.reserved_chunks() * self.chunk_size
    }

    // 逐项采样供引擎汇总或按规格上报，并发变更时各项可能来自不同瞬间。
    pub fn used_size(&self) -> UsedSize {
        // 构造独立值，调用方读取结果时无需继续持有计数器。
        UsedSize {
            // 整组总槽数乘以单槽字节数，包含尚未写入的预分配区间。
            allocated_size: self.allocated_chunks() * self.chunk_size,
            // 沿用压缩判断的换算方式得到预留字节数。
            reserved_size: self.reserved_size(),
            // 采样引用表中仍有持有者的位置数。
            position_count: self.position_count.load(Ordering::Acquire),
            // 另取全部位置的引用总数，便于观察同一位置的共享情况。
            position_rc: self.position_rc.load(Ordering::Acquire),
            // 读取当前全部槽位均已占用的组数。
            full_groups: self.full_groups.load(Ordering::Acquire),
            // 读取部分占用组数，包含本轮压缩尚未迁空的组。
            active_groups: self.active_groups.load(Ordering::Acquire),
            // 读取空组计数，实际能否领取仍由锁内的组池决定。
            empty_groups: self.empty_groups.load(Ordering::Acquire),
        }
    }

    // 用 ChunkAllocator::load 扫描本规格位图所得结果覆盖初值，内存位置引用由后续加载块时建立。
    pub fn init(
        &self,
        allocated_count: u64,
        reserved_count: u64,
        full_groups: u64,
        active_groups: u64,
        empty_groups: u64,
    ) {
        // 每条已存组位图贡献整组槽数，缺失的组号不贡献容量。
        self.allocated_chunks
            .store(allocated_count, Ordering::Release);
        // 写入各组未置位的槽数之和，满组对此项贡献为零。
        self.reserved_chunks
            .store(reserved_count, Ordering::Release);
        // 发布加载时全部置位的位图数量。
        self.full_groups.store(full_groups, Ordering::Release);
        // 发布部分置位的位图数量，启动时尚无冻结组。
        self.active_groups.store(active_groups, Ordering::Release);
        // 发布可直接领取的空位图数量，与初始空组集合对应。
        self.empty_groups.store(empty_groups, Ordering::Release);
    }

    // 前台申请文件空间成功即可记账，后台还要等 MetaStore::allocate_group 写入空位图成功。
    /// Called when a new group is fallocated and added to the empty pool.
    pub fn on_group_fallocated(&self) {
        // 一张位图由四个 64 位整数构成，每新增一组总容量增加 256 个槽位。
        self.allocated_chunks
            .fetch_add(GroupState::TOTAL_BITS as u64, Ordering::SeqCst);
        // 新组尚未占用任何槽，新增容量全部计入预留。
        self.reserved_chunks
            .fetch_add(GroupState::TOTAL_BITS as u64, Ordering::SeqCst);
        // 增加一个空组，三个顺序一致的原子更新仍可被读者分别观察。
        self.empty_groups.fetch_add(1, Ordering::SeqCst);
    }

    // 空组打洞成功后撤销整组容量，单纯把空组交回组池不会走这里。
    /// Called when a group is deallocated (returned to the OS / unallocated pool).
    pub fn on_group_deallocated(&self) {
        // 从文件已分配容量中扣除整组槽位。
        self.allocated_chunks
            .fetch_sub(GroupState::TOTAL_BITS as u64, Ordering::SeqCst);
        // 被回收的组完全空闲，同样多的预留槽也随之消失。
        self.reserved_chunks
            .fetch_sub(GroupState::TOTAL_BITS as u64, Ordering::SeqCst);
        // 组号随后只能重新申请空间，不再计入空组。
        self.empty_groups.fetch_sub(1, Ordering::SeqCst);
    }

    // 槽位分配器领走空组准备分配首槽时转移组别，槽位余量另行扣减。
    /// Called when an empty group is taken from the pool and the first chunk is allocated from it.
    /// Transitions: empty → active.
    pub fn on_group_empty_to_active(&self) {
        // 该组不再作为整组空闲空间统计。
        self.empty_groups.fetch_sub(1, Ordering::SeqCst);
        // ChunkAllocator 先将该组计为活动组，再扣一个预留槽并在新位图中置位。
        self.active_groups.fetch_add(1, Ordering::SeqCst);
    }

    // 活动组分出最后一个空槽后只改变分类，整组容量保持不变。
    /// Called when an active group becomes fully occupied.
    /// Transitions: active → full.
    pub fn on_group_active_to_full(&self) {
        // 该组已无法再接受新槽位分配。
        self.active_groups.fetch_sub(1, Ordering::SeqCst);
        // 转入满组统计，对应分配器以组号替代活动位图。
        self.full_groups.fetch_add(1, Ordering::SeqCst);
    }

    // 释放满组中的首个槽位时恢复部分占用状态。
    /// Called when a chunk is deallocated from a full group, making it active again.
    /// Transitions: full → active.
    pub fn on_group_full_to_active(&self) {
        // 出现一个空槽后该组即退出满组分类。
        self.full_groups.fetch_sub(1, Ordering::SeqCst);
        // 分配器为该组重建位图并将它放回可选集合。
        self.active_groups.fetch_add(1, Ordering::SeqCst);
    }

    // 普通活动组或冻结组释放最后一个占用槽时，都按活动组转空组统计。
    /// Called when the last chunk in an active group is freed, making it empty.
    /// Transitions: active → empty.
    pub fn on_group_active_to_empty(&self) {
        // 冻结时未扣活动组数，迁空时才在此扣一次。
        self.active_groups.fetch_sub(1, Ordering::SeqCst);
        // 空间仍由文件保留，整组可以交回空组池复用。
        self.empty_groups.fetch_add(1, Ordering::SeqCst);
    }

    // 每占用一个物理槽便消耗一份预留容量，与写入的实际字节数无关。
    pub fn allocate_chunk(&self) {
        // 只扣一个空槽，所在组的文件空间早已计入总量。
        self.reserved_chunks.fetch_sub(1, Ordering::SeqCst);
    }

    // 只有位置已无提交归属且引用数为零才归还空槽，仍标记为 alive 时最后一次解引用只移除引用表项。
    pub fn deallocate_chunk(&self) {
        // 位图释放一位后增加一个空槽，整组归还文件系统时再另行扣除。
        self.reserved_chunks.fetch_add(1, Ordering::SeqCst);
    }
}
