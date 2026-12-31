use super::super::*;
use std::collections::hash_map::Entry;
use std::collections::BTreeSet;

use std::sync::atomic::Ordering;
use std::sync::Arc;

// 一个槽位用高位记录提交归属，低位记录内存持有数，待提交和已删除都不置高位。
/// Tracks the state of a chunk position in the allocator.
///
/// Internally stored as a `u32`, combining a reference count with an "alive" flag:
/// - **Bit 31 (highest bit):** Alive flag. `1` means the chunk still exists in RocksDB;
///   `0` means it has been deleted from RocksDB.
/// - **Bits 0–30:** Reference count, supporting up to 2^31 − 1 concurrent references.
///
/// A position is only deallocated (freed for reuse) when **both** conditions are met:
/// 1. The alive flag is `0` (chunk deleted from RocksDB).
/// 2. The reference count is `0` (no in-memory references).
///
/// This design enables LRU eviction at the meta-cache layer: when a cached chunk is
/// evicted, its reference count drops to zero and its tracked state is removed,
/// but its bitmap bit remains reserved, preventing accidental reuse. It is reclaimed after the chunk is
/// explicitly deleted from RocksDB via [`ChunkAllocator::mark_deleted`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct PositionState(u32);

// 位运算由外层分配器互斥锁串行保护，状态字自身不提供原子更新。
impl PositionState {
    // 最高位使已提交位置在引用归零后仍能保留位图占用。
    /// Bit mask for the alive flag (bit 31).
    const ALIVE_BIT: u32 = 1 << 31;
    // 低三十一位只统计位置引用，不计同一块的 Arc 副本。
    /// Bit mask for the reference count (bits 0–30).
    const RC_MASK: u32 = Self::ALIVE_BIT - 1;

    // 从已提交元数据首次加载时同时建立持久归属和首个内存引用。
    /// Creates a new state with `alive = true` and `rc = 1`.
    ///
    /// Use for positions loaded from RocksDB that are already persisted.
    pub fn new_alive() -> Self {
        Self(Self::ALIVE_BIT | 1)
    }

    // 新分配或恢复的独立位置先仅由内存引用保留，未提交就释放可直接回收。
    /// Creates a new state with `alive = false` and `rc = 1`.
    ///
    /// Use for newly allocated positions that have not yet been committed
    /// to RocksDB. If the chunk is dropped before being committed, the
    /// position is automatically freed for reuse (since `alive = false`
    /// and `rc` will reach `0`).
    pub fn new_pending() -> Self {
        Self(1)
    }

    // 屏蔽提交位后才能判断是否还有读写对象持有位置。
    /// Returns the current reference count (bits 0–30).
    pub fn rc(&self) -> u32 {
        self.0 & Self::RC_MASK
    }

    // 仅检查提交位，引用仍在的待写位置也会返回假。
    /// Returns `true` if the chunk is still alive (exists in RocksDB).
    pub fn is_alive(&self) -> bool {
        self.0 & Self::ALIVE_BIT != 0
    }

    // 元数据写入成功后保留原计数并置位，后续淘汰缓存不会释放槽位。
    /// Marks the chunk as alive (persisted in RocksDB) by setting the alive flag.
    ///
    /// Called after a chunk has been successfully committed to RocksDB.
    pub fn mark_alive(&mut self) {
        self.0 |= Self::ALIVE_BIT;
    }

    // 旧版本失去持久归属时只清高位，让尚未结束的读取继续占用槽位。
    /// Marks the chunk as deleted from RocksDB by clearing the alive flag.
    pub fn mark_deleted(&mut self) {
        self.0 &= !Self::ALIVE_BIT;
    }

    // 同一所有者再持有一次位置时增加低位计数。
    /// Increments the reference count by one.
    ///
    /// # Panics
    /// Panics if the reference count would overflow (exceed 2^31 − 1).
    pub fn inc_rc(&mut self) {
        let rc = self.rc();
        // 在加一前阻止进位污染提交标志。
        assert!(rc < Self::RC_MASK, "reference count overflow");
        self.0 += 1;
    }

    // 释放一次持有并返回剩余引用数，供调用者决定是否删除跟踪项。
    /// Decrements the reference count by one and returns the new count.
    ///
    /// # Panics
    /// Panics if the reference count is already zero.
    pub fn dec_rc(&mut self) -> u32 {
        let rc = self.rc();
        // 零引用再次释放会破坏状态字，按内部不变量失败处理。
        assert!(rc > 0, "reference count underflow");
        self.0 -= 1;
        // 返回扣减后的纯计数，提交位仍留在状态字中。
        rc - 1
    }

    // 只有提交位和引用数同时为零，位图槽位才可复用。
    /// Returns `true` when the position can be safely deallocated:
    /// both deleted (`alive = false`) and unreferenced (`rc = 0`).
    pub fn should_deallocate(&self) -> bool {
        self.0 == 0
    }
}

// 每个尺寸档独立管理组位图和位置引用，外层 Allocator 在同一把锁内修改两者。
pub struct ChunkAllocator {
    // 满组只保存组号，首次释放槽位时再还原全满位图。
    pub full_groups: ShardsSet<GroupId>,
    // 部分占用且允许分配的组按组号保存实时位图。
    pub active_groups: ShardsMap<GroupId, GroupState>,
    // 有序索引与活动位图同步增删，低编号用于分配，高编号用于迁移。
    /// Ordered set of active group IDs. Allocation picks the smallest GroupId
    /// (to pack data into lower groups), while compaction picks the largest
    /// GroupId (to free higher groups first).
    pub(super) active_set: BTreeSet<GroupId>,
    // 冻结组保留原位图供读取和释放，迁移期间不接受新分配。
    pub(super) frozen_groups: ShardsMap<GroupId, GroupState>,
    // 整组分配器区分已有磁盘空间的空组和仍需申请空间的组号。
    pub(super) group_allocator: GroupAllocator,
    // 按物理位置记录当前持有者，已提交但无人持有的位置只占位图。
    /// Only positions with in-memory references are tracked here. When the last
    /// reference is dropped, committed positions remain reserved in the bitmap.
    pub(super) position_rc: ShardsMap<Position, TrackedPosition, 256>,
    // 与整组分配器共享容量、组状态和内存引用统计。
    pub(super) counter: Arc<AllocatorCounter>,
}

// 把引用状态与所有者指纹放在同一表项，变更前可核实归属。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct TrackedPosition {
    // 同时记录该位置是否已提交以及仍有多少对象持有它。
    state: PositionState,
    // 从块 ID 派生的指纹跨版本不变，只在跟踪项存在时可供比对。
    owner: ChunkOwner,
}

// The 32-bit owner fills the padding of the original (Position, PositionState)
// entry, so ownership tracking does not enlarge hash buckets on 64-bit targets.
// 在六十四位目标上编译期检查新增指纹没有扩大键值对布局。
#[cfg(target_pointer_width = "64")]
static_assertions::const_assert_eq!(
    std::mem::size_of::<(Position, TrackedPosition)>(),
    std::mem::size_of::<(Position, PositionState)>()
);

// 引用来源决定能否新建跟踪项以及应保留哪种提交状态。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReferenceKind {
    // 从已提交记录加载时允许重建被缓存淘汰的跟踪项。
    /// Metadata loaded from the committed store.
    Persisted,
    // 克隆块或复用未改写的分片时，须有同一所有者的在用引用，提交位可为零。
    /// Another object referencing a position already held by this chunk ID.
    Shared,
    // 启动恢复时仅待写版本独占的槽用此来源，与已提交版本共享的槽仍用 Persisted。
    /// An uncommitted position temporarily reserved during startup recovery.
    Recovered,
}

// 将组的空间分配与单个位置的提交、引用和回收联动。
impl ChunkAllocator {
    // 构造空的尺寸档，尚未从磁盘恢复任何占用位。
    pub fn with_chunk_size(chunk_size: Size) -> Self {
        // 以单槽字节数初始化统计，后续可把空闲槽数换算为容量。
        let counter = Arc::new(AllocatorCounter::new(chunk_size));
        Self {
            full_groups: Default::default(),
            active_groups: Default::default(),
            active_set: BTreeSet::new(),
            frozen_groups: Default::default(),
            // 空组池与槽位分配共用统计对象，避免分别计算整组空间。
            group_allocator: GroupAllocator::init(counter.clone()),
            position_rc: Default::default(),
            counter,
        }
    }

    // 按尺寸前缀扫描持久位图，恢复组分类和可再次使用的组号。
    pub fn load(
        mut it: RocksDBIterator,
        counter: Arc<AllocatorCounter>,
        chunk_size: Size,
    ) -> Result<Self> {
        // 满组无需常驻位图，活动组则需要定位下一处空位。
        let mut full_groups = ShardsSet::with_capacity(4096);
        let mut active_groups = ShardsMap::with_capacity(4096);
        // 冻结只描述当前进程的迁移任务，启动时从空集合开始。
        let frozen_groups = ShardsMap::with_capacity(4096);
        // 有序候选集只收录可以继续放入数据的部分占用组。
        let mut active_set = BTreeSet::new();

        // 有位图的空组已有空间，缺失的组号需重新申请后才能使用。
        let mut allocated_groups = ShardsSet::with_capacity(4096);
        let mut unallocated_groups = ShardsSet::with_capacity(4096);
        // 游标指向尚未分类的最小组号，从该尺寸档的起点开始。
        let mut current = GroupId::new(chunk_size, 0, 0);

        // 总槽数按已分配整组累加，预留槽数只计其中尚未占用的部分。
        let mut allocated_count: u64 = 0;
        let mut reserved_count: u64 = 0;

        // 限定组位图键和尺寸档，避免把不同槽宽的组混在一起。
        let prefix = MetaKey::group_bits_chunk_size_prefix(current);
        // 逐条恢复组状态，迭代或解码失败时不发布这份分配器。
        it.iterate(prefix, |key, value| {
            // 从有序键恢复组号，值中还原该组各槽的占用情况。
            let group_id = MetaKey::parse_group_bits_key(key)?;
            let group_state = GroupState::from(value)?;

            // 游标已越过先前记录，重复或倒序组号会破坏缺口推断。
            assert!(
                current <= group_id,
                "current {current:?} > next {group_id:?}"
            );
            // 逐个补齐游标到当前记录之间没有位图的组号。
            while current < group_id {
                // 缺口只回收到未分配池，不能直接当作已有空间的空组。
                unallocated_groups.insert(current);
                // 每登记一个缺口就推进到下一个合法组号。
                current.next();
            }
            // 跳过当前已读取的组，扫描结束时这里就是新组起点。
            current.next();

            // 只要存在组记录，就将整组槽位计入已分配空间。
            allocated_count += GroupState::TOTAL_BITS as u64;
            // 全空位图对应可直接发放的空组。
            if group_state.is_empty() {
                // 将组号交回空组池并计入整组可用槽数。
                allocated_groups.insert(group_id);
                reserved_count += GroupState::TOTAL_BITS as u64;
            // 全满组没有预留槽位，记住组号即可隐含所有占用位。
            } else if group_state.is_full() {
                full_groups.insert(group_id);
            } else {
                // 部分占用组只把总槽数减去已用数的差额计为预留。
                reserved_count += GroupState::TOTAL_BITS as u64 - group_state.count() as u64;
                // 同步建立选组索引与位图表，后续才能按编号分配。
                active_set.insert(group_id);
                active_groups.insert(group_id, group_state);
            }

            Ok(())
        })?;

        // 扫描全部成功后一次初始化容量以及满组、活动组和空组数量。
        counter.init(
            allocated_count,
            reserved_count,
            full_groups.len() as u64,
            active_groups.len() as u64,
            allocated_groups.len() as u64,
        );
        // 交给槽位层和整组层的状态来自同一次位图扫描。
        let chunk_allocator = ChunkAllocator {
            full_groups,
            active_groups,
            active_set,
            frozen_groups,
            counter: counter.clone(),
            // 整组层优先复用已有空组，再从缺口或游标取新组号。
            group_allocator: GroupAllocator {
                allocated_groups,
                unallocated_groups,
                // 没有更早缺口可用时从最后一条记录之后扩展。
                next_group_id: current,
                counter,
            },
            // 预留跟踪表容量，具体引用在加载块或恢复待写记录时建立。
            position_rc: ShardsMap::with_capacity(1 << 20),
        };

        Ok(chunk_allocator)
    }

    // 在当前尺寸档领一个槽位并登记首个待提交引用。
    pub fn allocate(
        &mut self,
        clusters: &Clusters,
        owner: ChunkOwner,
        allow_to_allocate: bool,
    ) -> Result<Position> {
        // Pick the smallest GroupId from the active set so that chunks are
        // packed into lower groups, leaving higher groups free for release.
        // 优先填低编号活动组，把高编号组留给压缩迁移。
        if let Some(&group_id) = self.active_set.iter().next() {
            // 有序集合中的组必须有对应位图且至少剩一个空槽。
            let state = self.active_groups.get_mut(&group_id).unwrap();
            // 取组内下标最小的空槽并置位，直到登记完待提交引用才释放外层分配锁。
            let index = state.allocate().unwrap();
            // 最后一个空位被占用后，该组不能再参加分配。
            if state.is_full() {
                // active → full
                // 将一个活动组转为满组，整组已分配容量保持不变。
                self.counter.on_group_active_to_full();
                // 用满组编号替代位图并撤销有序候选项。
                self.full_groups.insert(group_id);
                self.active_groups.remove(&group_id);
                self.active_set.remove(&group_id);
            }
            // 组号与组内下标共同编码出物理位置。
            let pos = Position::new(group_id, index);
            // 在返回前绑定请求所有者，未提交就丢弃时可依引用回收。
            self.reference_pending(pos, owner);
            // 每领取一个槽就扣减一个预留槽。
            self.counter.allocate_chunk();
            return Ok(pos);
        }

        // No active groups available; take an empty group from the pool.
        // group_allocator.allocate() removes it from allocated_groups (empty pool).
        // 前台持锁调用时只取现成空组，池空就把 NoSpace 交回 allocate_position_with。
        // 即使本次禁止扩组，外层也会等待在途的前台扩组，醒来后重新选槽。
        let group_id = self.group_allocator.allocate(clusters, allow_to_allocate)?;
        // empty → active
        // 空组开始承载首个块，同时扣减一个可用槽。
        self.counter.on_group_empty_to_active();
        self.counter.allocate_chunk();
        // 检查空组池与活动表互斥，避免覆盖仍在使用的位图。
        let state = match self.active_groups.entry(group_id) {
            // 同一组同时属于两个池说明内部分类已损坏。
            Entry::Occupied(_) => panic!("should not be active groups: {group_id:?}"),
            // 为刚取出的空组建立全空位图。
            Entry::Vacant(entry) => entry.insert(GroupState::empty()),
        };
        // 标记首个槽后把剩余空间加入后续分配的候选集。
        let index = state.allocate().unwrap();
        self.active_set.insert(group_id);
        // 将新组的首个占用位转换为带所有者引用的待提交位置。
        let pos = Position::new(group_id, index);
        self.reference_pending(pos, owner);
        Ok(pos)
    }

    // 新领的槽必须没有旧引用，提交前由首个对象独立保留。
    /// Creates a pending position entry (alive = false, rc = 1).
    ///
    /// Used for newly allocated positions that have not yet been committed to
    /// RocksDB. If the chunk is dropped before commit, the position is
    /// automatically freed because `should_deallocate()` returns `true` when
    /// both `alive = false` and `rc = 0`.
    fn reference_pending(&mut self, pos: Position, owner: ChunkOwner) {
        // 以位置为键检查空缺，避免重复分配重置原持有者的状态。
        match self.position_rc.entry(pos) {
            Entry::Vacant(entry) => {
                // 将所有者和未置提交位的初始引用一并登记。
                entry.insert(TrackedPosition {
                    state: PositionState::new_pending(),
                    owner,
                });
            }
            // 发现旧引用说明槽位仍在使用，立即暴露分配不变量冲突。
            Entry::Occupied(_) => panic!("allocated position still has reference state: {pos:?}"),
        }
        // 新位置同时增加一个被跟踪的位置和一次内存持有。
        self.counter.position_count.fetch_add(1, Ordering::AcqRel);
        self.counter.position_rc.fetch_add(1, Ordering::AcqRel);
    }

    // 依据组分类查询占用，引用表本身无法覆盖已淘汰的提交记录。
    fn is_occupied(&self, pos: Position) -> bool {
        let group_id = pos.group_id();
        // 活动组要逐位判断，不能仅靠组号存在就允许引用。
        if let Some(state) = self.active_groups.get(&group_id) {
            state.check(pos.index())
        // 冻结期间仍可读取尚未迁走的槽位，按保留的位图判断。
        } else if let Some(state) = self.frozen_groups.get(&group_id) {
            state.check(pos.index())
        } else {
            // 满组的所有槽均占用，空组和未分配组在这里返回假。
            self.full_groups.contains(&group_id)
        }
    }

    // 为加载、克隆或恢复取得一次引用，所有可恢复的校验失败都先于计数修改。
    pub fn reference(
        &mut self,
        pos: Position,
        owner: ChunkOwner,
        kind: ReferenceKind,
    ) -> Result<()> {
        // 位图未占用时拒绝悬空元数据，不能靠创建引用替它补分配。
        if !self.is_occupied(pos) {
            return Err(Error::MetaError(format!(
                "reference to unallocated position: {pos:?}, owner {owner:?}"
            )));
        }

        // 先只读检查已有跟踪项，失败时保留原所有者及状态。
        let tracked = self.position_rc.get(&pos);
        // 最后一个引用退出后表中不再保留指纹，重新加载时这里不会查磁盘反向索引核对完整键。
        if let Some(tracked) = tracked {
            // 最后一次释放应已移除表项，零计数留在表中属于内部错误。
            assert!(
                tracked.state.rc() > 0,
                "tracked position has no references: {pos:?}"
            );
            // 指纹不同就拒绝引用，指纹相同仍不能证明两个完整键相同。
            if tracked.owner != owner {
                return Err(Error::MetaError(format!(
                    "position owner mismatch: {pos:?}, existing owner {:?}, new owner {owner:?}",
                    tracked.owner
                )));
            }
        }
        // 即使归属一致，也须核对引用来源与提交状态是否相容。
        match kind {
            // 已提交加载不能把未提交或删除后仍在读的位置重新变成有效记录。
            ReferenceKind::Persisted if tracked.is_some_and(|p| !p.state.is_alive()) => {
                return Err(Error::MetaError(format!(
                    "persisted reference to uncommitted or deleted position: {pos:?}, owner {owner:?}"
                )));
            }
            // 共享引用必须从现有对象派生，不能仅凭位图猜测所有者。
            ReferenceKind::Shared if tracked.is_none() => {
                return Err(Error::MetaError(format!(
                    "shared reference without a live owner: {pos:?}, owner {owner:?}"
                )));
            }
            // 恢复独占位置不能覆盖已跟踪的提交归属，否则丢弃时可能误释放。
            ReferenceKind::Recovered if tracked.is_some_and(|p| p.state.is_alive()) => {
                return Err(Error::MetaError(format!(
                    "recovery reference to committed position: {pos:?}, owner {owner:?}"
                )));
            }
            // 其余组合可以沿用原状态或按来源创建首个引用。
            _ => {}
        }

        // 校验通过后才取得可变表项并开始记账。
        match self.position_rc.entry(pos) {
            // 已有跟踪项只增加引用，不改变提交位或所有者。
            Entry::Occupied(mut entry) => {
                entry.get_mut().state.inc_rc();
            }
            // 首次跟踪时根据恢复来源区分临时占位和持久占位。
            Entry::Vacant(entry) => {
                entry.insert(TrackedPosition {
                    // 独立恢复位置在待写记录丢弃后应能随最后一次释放回收。
                    state: if kind == ReferenceKind::Recovered {
                        PositionState::new_pending()
                    } else {
                        // 共享来源已排除，此处只剩从已提交元数据重建引用。
                        PositionState::new_alive()
                    },
                    owner,
                });
                // 仅新建表项才增加不同物理位置的数量。
                self.counter.position_count.fetch_add(1, Ordering::AcqRel);
            }
        }
        // 每次成功引用都计入总持有次数，包括同位置的多个版本。
        self.counter.position_rc.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    // 由块析构归还一次引用，区分撤销内存跟踪与真正释放磁盘槽位。
    pub fn dereference(&mut self, pos: Position, owner: ChunkOwner) {
        // 每次释放都必须对应现存跟踪项，先查表再核对所有者。
        let tracked = self.position_rc.get_mut(&pos).unwrap();
        // 阻止其他块错误扣减此位置的计数。
        assert_eq!(tracked.owner, owner, "position owner mismatch: {pos:?}");
        // 扣减后先保存回收条件，最后一个引用可能随即移除整个表项。
        let rc = tracked.state.dec_rc();
        let deallocate = tracked.state.should_deallocate();
        // 总持有数随每次释放减少，与位置是否仍在数据库中无关。
        self.counter.position_rc.fetch_sub(1, Ordering::AcqRel);
        // 缓存淘汰可能使引用归零，已提交槽只移除跟踪项，组内占用位仍保留。
        if rc == 0 {
            // 移除所有者记录并扣减不同位置数，重新加载时再建立。
            self.position_rc.remove(&pos).unwrap();
            self.counter.position_count.fetch_sub(1, Ordering::AcqRel);
        }
        // 仅未提交或已删除且无人持有的位置允许重新分配。
        if deallocate {
            // 在同一临界区更新组分类和剩余容量。
            self.deallocate(pos);
        }
    }

    // 提交写批成功后，publish_positions 只给新布局独有的槽置位，暂存待写记录不会触发此操作。
    /// Marks a referenced position as persisted. Its bitmap bit remains reserved
    /// after the last in-memory reference is released.
    pub fn mark_alive(&mut self, pos: Position, owner: ChunkOwner) {
        // 发布时新版本仍须持有引用，缺项说明生命周期已失配。
        let tracked = self.position_rc.get_mut(&pos).unwrap();
        // 先核对所有者，防止给别的块留下永久占位。
        assert_eq!(tracked.owner, owner, "position owner mismatch: {pos:?}");
        // 保留全部内存引用，后续归零时只移除跟踪项。
        tracked.state.mark_alive();
    }

    // 旧布局独有的槽撤销提交归属后，旧读者或待写副本仍可把回收推迟到最后一次释放。
    /// Marks a position as deleted from RocksDB. With no in-memory references,
    /// the bitmap reservation is released immediately; otherwise it is retained
    /// until the last reference is dropped.
    pub fn mark_deleted(&mut self, pos: Position, owner: ChunkOwner) {
        // 有跟踪项说明仍有对象可能读取原数据。
        if let Some(tracked) = self.position_rc.get_mut(&pos) {
            // 核实归属后才能清除持久占位标记。
            assert_eq!(tracked.owner, owner, "position owner mismatch: {pos:?}");
            // 此时保留位图，最终由释放引用的路径清位。
            tracked.state.mark_deleted();
        } else {
            // 无跟踪项时只能核对位图，重复删除空位属于内部状态错误。
            assert!(
                self.is_occupied(pos),
                "deleted position is not allocated: {pos:?}"
            );
            // 没有读者需要等待，直接归还槽位。
            self.deallocate(pos);
        }
    }

    // 按所在组的当前分类清位，必要时改变整组的可分配状态。
    pub fn deallocate(&mut self, pos: Position) {
        // 从物理位置拆出组号，组内下标只用于对应位图。
        let group_id = pos.group_id();
        // 活动组本就在候选集中，释放后非空则无需改变分类。
        if let Some(state) = self.active_groups.get_mut(&group_id) {
            // 清除已占用位，重复释放会违反位图约束。
            state.deallocate(pos.index()).unwrap();
            // 最后一个占用位消失后，整组可重新进入空组池。
            if state.is_empty() {
                // active → empty
                // 活动组数转入空组数，磁盘空间仍保留。
                self.counter.on_group_active_to_empty();
                // 同时删除位图与有序索引，避免同一空组被领用两次。
                self.active_groups.remove(&group_id);
                self.active_set.remove(&group_id);
                // 归还的是整组使用权，实际释放磁盘空间由整组任务决定。
                self.group_allocator.deallocate(group_id);
            }
        // 冻结组允许迁移或旧读者退出时释放，但不开放剩余槽位。
        } else if let Some(state) = self.frozen_groups.get_mut(&group_id) {
            // 清掉对应占用位，保留尚未释放的其他迁移位置。
            state.deallocate(pos.index()).unwrap();
            // 冻结组清空后可直接入池，任务结束时无需再解冻。
            if state.is_empty() {
                // frozen → empty: frozen groups are still counted as active,
                // so decrement active_groups here.
                // 冻结期间仍按活动组统计，此处才转为空组。
                self.counter.on_group_active_to_empty();
                // 从冻结表撤下组号，再交还整组分配器。
                self.frozen_groups.remove(&group_id);
                self.group_allocator.deallocate(group_id);
            }
        // 满组首次出现空位时需要重新建立可分配位图。
        } else if self.full_groups.contains(&group_id) {
            // full → active
            // 统计上从满组转回活动组，已分配总量不变。
            self.counter.on_group_full_to_active();
            // 从全满状态重建并只清除这一次归还的槽。
            let mut state = GroupState::full();
            state.deallocate(pos.index()).unwrap();
            // 恢复有序候选项和位图，同时移除满组标记。
            self.active_set.insert(group_id);
            self.active_groups.insert(group_id, state);
            self.full_groups.remove(&group_id);
        } else {
            // 三类占用组都未命中，说明待释放位置不属于有效分配。
            unreachable!(
                "deallocate position failed! not found this position: {:?}",
                pos
            );
        }
        // 每次成功清位统一增加一个预留槽，与是否整组清空无关。
        self.counter.deallocate_chunk();
    }

    // 当本尺寸档的空闲容量超过阈值时冻结一个迁移源组。
    pub fn get_compact_task(&mut self, max_reserved_bytes: u64) -> Option<GroupId> {
        // 按槽宽乘空闲槽数比较字节上限，空组和冻结组的余量也计入，恰好达到上限时跳过。
        if self.counter.reserved_size() <= Size::new(max_reserved_bytes) {
            return None;
        }

        // Pick the largest GroupId so that compaction frees higher groups first,
        // concentrating live data into lower groups.
        // 优先迁出最高编号活动组，与从低编号开始填充的策略配合。
        if let Some(&group_id) = self.active_set.iter().next_back() {
            // 先撤出分配索引，再把当前位图从活动表转交冻结表。
            self.active_set.remove(&group_id);
            let state = self.active_groups.remove(&group_id).unwrap();
            // active → frozen: frozen groups are still counted as active
            // so that full + active + empty covers all allocated disk space.
            // 冻结不改变容量统计，其他路径仍可查位和归还槽位。
            self.frozen_groups.insert(group_id, state);
            // 返回组号供外层在分配锁之外执行实际迁移。
            return Some(group_id);
        }

        // 即使空闲容量超限，也可能只有整组空闲而无活动组可迁。
        None
    }

    // compact_groups 在扫描成功或报错后都会收尾，是否解冻只看组内是否还有占用。
    pub fn finish_compact_task(&mut self, group_id: GroupId) {
        // 仍有位图说明尚未清空，旧引用未释放也可能延迟清位。
        if let Some(state) = self.frozen_groups.remove(&group_id) {
            // frozen → active (compact aborted or failed).
            // No counter change needed: frozen groups are still counted as active.
            // 原样放回有序索引和活动表，冻结期间未扣减活动组数。
            self.active_set.insert(group_id);
            self.active_groups.insert(group_id, state);
            tracing::info!("finish compact task and move back {:?}", group_id);
        } else {
            // compact completed successfully: all chunks were migrated and the group
            // was already returned to the empty pool via deallocate() calls above.
            // 冻结记录已随最后一个槽释放而移除，无需再次归还整组。
            tracing::info!("finish compact task successful!");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_owner() -> ChunkOwner {
        ChunkOwner::from_chunk_id(b"test-chunk")
    }

    fn create_allocator() -> (tempfile::TempDir, Clusters, ChunkAllocator) {
        let dir = tempfile::tempdir().unwrap();
        let clusters = Clusters::open(&ClustersConfig {
            path: dir.path().into(),
            chunk_size: CHUNK_SIZE_NORMAL,
            create: true,
        })
        .unwrap();
        let allocator = ChunkAllocator::with_chunk_size(CHUNK_SIZE_NORMAL);
        (dir, clusters, allocator)
    }

    #[test]
    fn test_reload_same_owner_rejects_other_owner_without_mutation() {
        let (_dir, clusters, mut alloc) = create_allocator();
        let owner = ChunkOwner::from_chunk_id(b"prefix-a/chunk");
        let other = ChunkOwner::from_chunk_id(b"prefix-b/chunk");
        let pos = alloc.allocate(&clusters, owner, true).unwrap();
        alloc.mark_alive(pos, owner);

        // A metadata-cache miss may reload a chunk still held by the hot cache.
        alloc
            .reference(pos, owner, ReferenceKind::Persisted)
            .unwrap();
        assert_eq!(alloc.position_rc.get(&pos).unwrap().state.rc(), 2);
        let before = *alloc.position_rc.get(&pos).unwrap();
        for kind in [
            ReferenceKind::Persisted,
            ReferenceKind::Shared,
            ReferenceKind::Recovered,
        ] {
            assert!(matches!(
                alloc.reference(pos, other, kind),
                Err(Error::MetaError(_))
            ));
            assert_eq!(*alloc.position_rc.get(&pos).unwrap(), before);
            assert_eq!(alloc.counter.position_rc.load(Ordering::Acquire), 2);
            assert_eq!(alloc.counter.position_count.load(Ordering::Acquire), 1);
        }

        alloc.mark_deleted(pos, owner);
        // Old readers can still clone the deleted chunk, but metadata cannot reload it.
        alloc.reference(pos, owner, ReferenceKind::Shared).unwrap();
        assert!(matches!(
            alloc.reference(pos, owner, ReferenceKind::Persisted),
            Err(Error::MetaError(_))
        ));
        alloc.dereference(pos, owner);
        alloc.dereference(pos, owner);
        assert!(alloc.is_occupied(pos));
        // Another owner cannot allocate a position pinned by the remaining reader.
        let other_pos = alloc.allocate(&clusters, other, true).unwrap();
        assert_ne!(other_pos, pos);
        alloc.dereference(pos, owner);
        assert!(!alloc.is_occupied(pos));
        assert!(alloc.position_rc.get(&pos).is_none());
        let reused = alloc.allocate(&clusters, other, true).unwrap();
        assert_eq!(reused, pos);
        assert_eq!(alloc.position_rc.get(&reused).unwrap().owner, other);
        alloc.dereference(reused, other);
        alloc.dereference(other_pos, other);
        assert_eq!(alloc.counter.position_count.load(Ordering::Acquire), 0);
        assert_eq!(alloc.counter.position_rc.load(Ordering::Acquire), 0);
    }

    #[test]
    fn test_duplicate_allocation_does_not_replace_owner_or_reference_state() {
        let (_dir, clusters, mut alloc) = create_allocator();
        let owner = test_owner();
        let other = ChunkOwner::from_chunk_id(b"other-chunk");
        let pos = alloc.allocate(&clusters, owner, true).unwrap();
        let before = *alloc.position_rc.get(&pos).unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            alloc.reference_pending(pos, other);
        }));
        assert!(result.is_err());
        assert_eq!(*alloc.position_rc.get(&pos).unwrap(), before);
        assert_eq!(alloc.counter.position_count.load(Ordering::Acquire), 1);
        assert_eq!(alloc.counter.position_rc.load(Ordering::Acquire), 1);
        alloc.dereference(pos, owner);
    }

    #[test]
    fn test_owner_checks_precede_lifecycle_mutation() {
        let (_dir, clusters, mut alloc) = create_allocator();
        let owner = test_owner();
        let other = ChunkOwner::from_chunk_id(b"other-chunk");
        let pos = alloc.allocate(&clusters, owner, true).unwrap();
        let before = *alloc.position_rc.get(&pos).unwrap();
        for operation in [
            ChunkAllocator::mark_alive,
            ChunkAllocator::mark_deleted,
            ChunkAllocator::dereference,
        ] {
            assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                operation(&mut alloc, pos, other);
            }))
            .is_err());
            assert_eq!(*alloc.position_rc.get(&pos).unwrap(), before);
            assert_eq!(alloc.counter.position_rc.load(Ordering::Acquire), 1);
        }
        alloc.dereference(pos, owner);
    }

    #[test]
    fn test_recovery_reserves_pending_position_until_final_reference() {
        let (_dir, clusters, mut alloc) = create_allocator();
        let owner = test_owner();
        let pos = alloc.allocate(&clusters, owner, true).unwrap();
        // Startup restores the bitmap before recovering independent uncommitted writes.
        alloc.position_rc.remove(&pos).unwrap();
        alloc.counter.position_count.fetch_sub(1, Ordering::AcqRel);
        alloc.counter.position_rc.fetch_sub(1, Ordering::AcqRel);

        alloc
            .reference(pos, owner, ReferenceKind::Recovered)
            .unwrap();
        assert!(!alloc.position_rc.get(&pos).unwrap().state.is_alive());
        assert!(matches!(
            alloc.reference(pos, owner, ReferenceKind::Persisted),
            Err(Error::MetaError(_))
        ));
        alloc.reference(pos, owner, ReferenceKind::Shared).unwrap();
        alloc.dereference(pos, owner);
        assert!(alloc.is_occupied(pos));
        alloc.dereference(pos, owner);
        assert!(!alloc.is_occupied(pos));
        assert!(alloc.position_rc.is_empty());
        assert_eq!(alloc.counter.position_count.load(Ordering::Acquire), 0);
        assert_eq!(alloc.counter.position_rc.load(Ordering::Acquire), 0);
    }

    #[test]
    fn test_recovery_cannot_reference_committed_position() {
        let (_dir, clusters, mut alloc) = create_allocator();
        let owner = test_owner();
        let pos = alloc.allocate(&clusters, owner, true).unwrap();
        alloc.mark_alive(pos, owner);
        assert!(matches!(
            alloc.reference(pos, owner, ReferenceKind::Recovered),
            Err(Error::MetaError(_))
        ));
        assert_eq!(alloc.position_rc.get(&pos).unwrap().state.rc(), 1);
        alloc.dereference(pos, owner);
        alloc.mark_deleted(pos, owner);
    }

    #[test]
    fn test_reference_rejects_unallocated_position_without_mutation() {
        let mut alloc = ChunkAllocator::with_chunk_size(CHUNK_SIZE_NORMAL);
        for kind in [
            ReferenceKind::Persisted,
            ReferenceKind::Shared,
            ReferenceKind::Recovered,
        ] {
            assert!(matches!(
                alloc.reference(Position::default(), test_owner(), kind),
                Err(Error::MetaError(_))
            ));
        }
        assert!(alloc.position_rc.is_empty());
        assert_eq!(alloc.counter.position_count.load(Ordering::Acquire), 0);
        assert_eq!(alloc.counter.position_rc.load(Ordering::Acquire), 0);
    }

    #[test]
    fn test_chunk_allocator() {
        let dir = tempfile::tempdir().unwrap();

        let config = ClustersConfig {
            path: dir.path().into(),
            chunk_size: CHUNK_SIZE_NORMAL,
            create: true,
        };

        let clusters = Clusters::open(&config).unwrap();
        let mut chunk_allocator = ChunkAllocator::with_chunk_size(CHUNK_SIZE_NORMAL);
        assert!(chunk_allocator.active_groups.is_empty());
        assert!(chunk_allocator.active_set.is_empty());
        assert!(chunk_allocator.full_groups.is_empty());

        // Allocate 63 slots: group stays active.
        for i in 0..63 {
            let pos = chunk_allocator
                .allocate(&clusters, test_owner(), true)
                .unwrap();
            assert_eq!(pos, Position::new(GroupId::default(), i as _));
        }
        assert_eq!(chunk_allocator.active_groups.len(), 1);
        assert_eq!(chunk_allocator.active_set.len(), 1);

        // Allocate slot 63.
        let pos = chunk_allocator
            .allocate(&clusters, test_owner(), true)
            .unwrap();
        assert_eq!(pos, Position::new(GroupId::default(), 63));
        assert_eq!(chunk_allocator.active_groups.len(), 1);
        // Group is still active (64/256), still in active_set.
        assert_eq!(chunk_allocator.active_set.len(), 1);

        let used_size = chunk_allocator.counter.used_size();
        assert_eq!(
            used_size.allocated_size,
            CHUNK_SIZE_NORMAL * GroupState::TOTAL_BITS
        );
        assert_eq!(
            used_size.reserved_size,
            CHUNK_SIZE_NORMAL * (GroupState::TOTAL_BITS - 64)
        );

        // Fill the rest: group becomes full.
        for i in 64..GroupState::TOTAL_BITS {
            let pos = chunk_allocator
                .allocate(&clusters, test_owner(), true)
                .unwrap();
            assert_eq!(pos, Position::new(GroupId::default(), i as _));
        }
        assert!(chunk_allocator.active_groups.is_empty());
        assert!(chunk_allocator.active_set.is_empty());
        assert_eq!(chunk_allocator.full_groups.len(), 1);
    }

    #[test]
    #[should_panic(expected = "not found this position")]
    fn test_chunk_invalid_deallocate() {
        let mut allocator = ChunkAllocator::with_chunk_size(CHUNK_SIZE_NORMAL);
        allocator.deallocate(Position::default());
    }

    #[test]
    fn test_position_state_basic() {
        let mut ps = PositionState::new_alive();
        assert!(ps.is_alive());
        assert_eq!(ps.rc(), 1);
        assert!(!ps.should_deallocate());

        // Increment rc.
        ps.inc_rc();
        assert_eq!(ps.rc(), 2);
        assert!(ps.is_alive());
        assert!(!ps.should_deallocate());

        // Decrement rc.
        assert_eq!(ps.dec_rc(), 1);
        assert_eq!(ps.rc(), 1);
        assert!(!ps.should_deallocate());

        // Mark deleted while rc > 0.
        ps.mark_deleted();
        assert!(!ps.is_alive());
        assert_eq!(ps.rc(), 1);
        assert!(!ps.should_deallocate());

        // Decrement to 0: now should_deallocate.
        assert_eq!(ps.dec_rc(), 0);
        assert!(ps.should_deallocate());
    }

    #[test]
    fn test_position_state_alive_rc_zero() {
        let mut ps = PositionState::new_alive();
        // rc 1 -> 0, still alive.
        ps.dec_rc();
        assert_eq!(ps.rc(), 0);
        assert!(ps.is_alive());
        assert!(!ps.should_deallocate());
    }

    #[test]
    fn test_position_state_mark_deleted_then_deref() {
        let mut ps = PositionState::new_alive();
        ps.inc_rc(); // rc = 2
        ps.mark_deleted();
        assert!(!ps.is_alive());
        assert_eq!(ps.rc(), 2);

        ps.dec_rc(); // rc = 1
        assert!(!ps.should_deallocate());

        ps.dec_rc(); // rc = 0
        assert!(ps.should_deallocate());
    }

    #[test]
    #[should_panic(expected = "reference count overflow")]
    fn test_position_state_rc_overflow() {
        let mut ps = PositionState(PositionState::RC_MASK);
        ps.inc_rc();
    }

    #[test]
    #[should_panic(expected = "reference count underflow")]
    fn test_position_state_rc_underflow() {
        let mut ps = PositionState::new_alive();
        ps.dec_rc(); // rc 1 -> 0
        ps.dec_rc(); // should panic
    }

    #[test]
    fn test_mark_deleted_deferred_deallocation() {
        let dir = tempfile::tempdir().unwrap();
        let config = ClustersConfig {
            path: dir.path().into(),
            chunk_size: CHUNK_SIZE_NORMAL,
            create: true,
        };
        let clusters = Clusters::open(&config).unwrap();
        let mut alloc = ChunkAllocator::with_chunk_size(CHUNK_SIZE_NORMAL);

        // Allocate a position (pending: alive=false, rc=1).
        let pos = alloc.allocate(&clusters, test_owner(), true).unwrap();
        assert_eq!(alloc.position_rc.len(), 1);
        assert!(!alloc.position_rc.get(&pos).unwrap().state.is_alive());

        // Simulate commit: mark alive.
        alloc.mark_alive(pos, test_owner());
        assert!(alloc.position_rc.get(&pos).unwrap().state.is_alive());

        // Add a second reference.
        alloc
            .reference(pos, test_owner(), ReferenceKind::Persisted)
            .unwrap();
        assert_eq!(alloc.position_rc.get(&pos).unwrap().state.rc(), 2);

        // Mark deleted while references still exist.
        alloc.mark_deleted(pos, test_owner());
        assert!(!alloc.position_rc.get(&pos).unwrap().state.is_alive());
        // Position is NOT deallocated yet.
        assert_eq!(alloc.position_rc.len(), 1);

        // Drop one reference: rc 2 -> 1, still not deallocated.
        alloc.dereference(pos, test_owner());
        assert_eq!(alloc.position_rc.len(), 1);

        // Drop last reference: rc 1 -> 0, now deallocated.
        alloc.dereference(pos, test_owner());
        assert_eq!(alloc.position_rc.len(), 0);
    }

    #[test]
    fn test_mark_deleted_immediate_deallocation() {
        let dir = tempfile::tempdir().unwrap();
        let config = ClustersConfig {
            path: dir.path().into(),
            chunk_size: CHUNK_SIZE_NORMAL,
            create: true,
        };
        let clusters = Clusters::open(&config).unwrap();
        let mut alloc = ChunkAllocator::with_chunk_size(CHUNK_SIZE_NORMAL);

        // Allocate, mark alive, then dereference so rc -> 0, alive stays true.
        let pos = alloc.allocate(&clusters, test_owner(), true).unwrap();
        alloc.mark_alive(pos, test_owner());
        alloc.dereference(pos, test_owner());
        // No owner or reference-count entry remains, but the slot stays reserved.
        assert!(alloc.position_rc.is_empty());
        assert!(alloc.is_occupied(pos));
        assert_eq!(alloc.counter.position_count.load(Ordering::Acquire), 0);

        // Now mark_deleted with rc already 0 -> immediate deallocation.
        alloc.mark_deleted(pos, test_owner());
        assert_eq!(alloc.position_rc.len(), 0);
        assert!(!alloc.is_occupied(pos));
    }

    #[test]
    fn test_dereference_alive_keeps_bitmap_only() {
        let dir = tempfile::tempdir().unwrap();
        let config = ClustersConfig {
            path: dir.path().into(),
            chunk_size: CHUNK_SIZE_NORMAL,
            create: true,
        };
        let clusters = Clusters::open(&config).unwrap();
        let mut alloc = ChunkAllocator::with_chunk_size(CHUNK_SIZE_NORMAL);

        // Allocate (pending: alive=false, rc=1), then mark alive.
        let pos = alloc.allocate(&clusters, test_owner(), true).unwrap();
        alloc.mark_alive(pos, test_owner());
        assert_eq!(alloc.position_rc.len(), 1);

        // Dereference to rc=0 while alive: drop tracking, retain the bitmap bit.
        alloc.dereference(pos, test_owner());
        assert!(alloc.position_rc.is_empty());
        assert!(alloc.is_occupied(pos));
        assert!(matches!(
            alloc.reference(pos, test_owner(), ReferenceKind::Shared),
            Err(Error::MetaError(_))
        ));
        assert!(alloc.position_rc.is_empty());

        // The position should NOT have been returned to the group (still full/active).
        // We can re-reference it later without re-allocation.
        alloc
            .reference(pos, test_owner(), ReferenceKind::Persisted)
            .unwrap();
        assert_eq!(alloc.position_rc.get(&pos).unwrap().state.rc(), 1);
    }

    #[test]
    fn test_pending_position_auto_freed() {
        let dir = tempfile::tempdir().unwrap();
        let config = ClustersConfig {
            path: dir.path().into(),
            chunk_size: CHUNK_SIZE_NORMAL,
            create: true,
        };
        let clusters = Clusters::open(&config).unwrap();
        let mut alloc = ChunkAllocator::with_chunk_size(CHUNK_SIZE_NORMAL);

        // Allocate (pending: alive=false, rc=1).
        let pos = alloc.allocate(&clusters, test_owner(), true).unwrap();
        assert!(!alloc.position_rc.get(&pos).unwrap().state.is_alive());

        // Dereference without ever marking alive: auto-freed.
        alloc.dereference(pos, test_owner());
        assert_eq!(alloc.position_rc.len(), 0);
    }

    #[test]
    #[should_panic(expected = "deleted position is not allocated")]
    fn test_mark_deleted_unallocated_position() {
        let mut alloc = ChunkAllocator::with_chunk_size(CHUNK_SIZE_NORMAL);
        alloc.mark_deleted(Position::default(), test_owner());
    }
}
