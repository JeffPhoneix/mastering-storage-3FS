// 组池与槽位分配器通过 Arc 共享同一份计数，移交组时无需复制统计值。
use std::sync::Arc;

// 从块引擎引入组号、分片集合、文件集合及统一的错误类型。
use super::super::*;

// 管理一种块大小下的整组空间，生产路径由 Allocator 的互斥锁串行修改组池和槽位状态。
pub struct GroupAllocator {
    // 只收纳已预分配且可立即领取的空组，部分占用和已满的组由 ChunkAllocator 跟踪。
    pub(super) allocated_groups: ShardsSet<GroupId>,
    // 保存加载位图时发现的编号空洞、回收成功或预分配失败的组号，复用前仍要申请空间。
    pub(super) unallocated_groups: ShardsSet<GroupId>,
    // 没有可复用编号时从此处发号，加载时从最后一个位图键的后继继续。
    pub(super) next_group_id: GroupId,
    // 整组容量变化和单槽占用变化都记入同一块大小的统计。
    pub(super) counter: Arc<AllocatorCounter>,
}

// 任务携带锁内选定的组号，调用方在锁外操作文件，再带回原任务结算一次。
#[derive(Debug, Clone, Copy)]
pub enum AllocateTask {
    // 空组数在允许范围内，后台可结束该分配器的本批工作。
    None,
    // 编号已从可选范围取走，文件空间申请成功后才能把组交给写入方。
    Allocate(GroupId),
    // 空组已从可领取集合摘除，防止文件打洞期间又被分给新写入。
    Deallocate(GroupId),
}

// 将组号选择、空组交接和文件操作完成后的记账分开。
impl GroupAllocator {
    // 构造尚无组记录的分配器，已有位图的加载路径由 ChunkAllocator::load 直接填充字段。
    pub fn init(counter: Arc<AllocatorCounter>) -> Self {
        Self {
            // 初始没有可跳过预分配直接使用的空组。
            allocated_groups: Default::default(),
            // 尚未扫描到编号空洞，也没有回收的旧组号。
            unallocated_groups: Default::default(),
            // 默认组号从普通块大小的第零个文件、第零组开始。
            next_group_id: Default::default(),
            // 接管调用方传入的共享计数句柄。
            counter,
        }
    }

    // 活动组无槽可分时领取整组，开关只控制池空时能否在此同步申请空间。
    pub fn allocate(&mut self, clusters: &Clusters, allow_to_allocate: bool) -> Result<GroupId> {
        // 取分片哈希集合遍历到的首个空组，遍历顺序不保证组号最小。
        if let Some(&group_id) = self.allocated_groups.iter().next() {
            // 先摘除再交给槽位分配器，避免同一空组被再次领取。
            self.allocated_groups.remove(&group_id);
            // 调用方负责把空组转为活动组并扣除首个槽位。
            Ok(group_id)
        // 仅在允许直接扩容时走此分支，Allocator 的常规写入先传 false 探测库存。
        } else if allow_to_allocate {
            // 为这次同步申请独占一个待分配组号。
            let group_id = self.get_unallocated_group_id();
            tracing::info!("allocate group slow path {:?}", group_id);
            // 按组号选定文件和字节区间执行 fallocate，此处不写 RocksDB 位图。
            let result = clusters.allocate(group_id);
            // 文件申请失败时不能把该编号当成已有空间的空组。
            if let Err(err) = result {
                // 把编号退回待分配集合，后续可重试且无需倒退发号游标。
                self.unallocated_groups.insert(group_id);
                // 保留底层 I/O 错误返回，跳过整组容量记账。
                return Err(err);
            }
            // 先按完整空组增加容量，调用方随后按首槽占用更新组别和余量。
            self.counter.on_group_fallocated();
            // 新组直接交给当前请求，无需先插入空组集合。
            Ok(group_id)
        // 池空且禁止在此同步扩容时，外层若发现前台补组在途就释放锁等待，醒来后重新探测。
        } else {
            // 这里的 NoSpace 仅说明没有现成空组，尚未向文件系统申请空间。
            Err(Error::NoSpace)
        }
    }

    // 最后一槽释放后由调用方完成组别计数转换，此处只归还仍保留文件空间的组。
    /// Return a group back to the empty pool (it will be handed out again on next allocate).
    pub fn deallocate(&mut self, group_id: GroupId) {
        // 重新加入可领取集合，后续写入可直接复用，后台也可选它打洞。
        self.allocated_groups.insert(group_id);
    }

    // 优先填补已有编号空洞，耗尽后才推进连续发号的游标。
    fn get_unallocated_group_id(&mut self) -> GroupId {
        // 只需一个可重新申请空间的编号，无需按文件偏移排序。
        if let Some(&group_id) = self.unallocated_groups.iter().next() {
            // 任务执行期间该编号不能再被其他补组请求选中。
            self.unallocated_groups.remove(&group_id);
            // 复用旧号不会改变下一次发新号的位置。
            group_id
        // 没有空洞可用时才扩展已发放的编号范围。
        } else {
            // 保留推进前的组号作为本次文件操作的目标。
            let group_id = self.next_group_id;
            // 编码低八位是文件编号，加一先轮换文件，低八位回绕后进到下一组。
            self.next_group_id = self.next_group_id.plus_one();
            // 返回已取走的编号，若申请失败由调用方将其放回待分配集合。
            group_id
        }
    }

    // 在锁内按可领取空组数决定单次增减，前台缺组时用下限一和最大上限只请求补组。
    pub fn get_allocate_task(&mut self, min_remain: usize, max_remain: usize) -> AllocateTask {
        // 低于下限才补充，正在申请但尚未回填的组不计入集合长度。
        if self.allocated_groups.len() < min_remain {
            // 预留一个编号后交给外层执行，成功前不增加容量。
            AllocateTask::Allocate(self.get_unallocated_group_id())
        // 严格超过上限才回收，恰在上限时保留现有空组。
        } else if self.allocated_groups.len() > max_remain {
            // 集合长度大于非负上限，且持有独占借用，因此一定能取到一个空组。
            let group_id = *self.allocated_groups.iter().next().unwrap();
            // 在释放外层锁前撤下该组，期间计数仍保留这组空间直至操作成功。
            self.allocated_groups.remove(&group_id);
            // 交由后台先删除组位图，再对文件中的整组区间打洞。
            AllocateTask::Deallocate(group_id)
        // 上下限都未触发时不取走任何编号。
        } else {
            // 通知调用方本轮无需文件操作。
            AllocateTask::None
        }
    }

    // 外层重新加锁后用任务和执行结果结算，失败仅恢复内存集合，不撤销已成功的文件或元数据操作。
    pub fn finish_allocate_task(&mut self, task: AllocateTask, succ: bool) {
        // 按操作方向和成败确定编号去向，集合插入返回值不作为任务结果。
        match (task, succ) {
            // 前台以文件申请结果为准，后台还要求空位图写入成功。
            (AllocateTask::Allocate(group_id), true) => {
                // 整组空间可用后再增加总槽数、空闲槽数和空组数。
                self.counter.on_group_fallocated();
                // 发布空组，前台补组者唤醒等待者后仍持锁重试分配，等待者无法抢先取组。
                self.allocated_groups.insert(group_id)
            }
            // 后台删除位图和文件打洞都成功后才确认空间已归还。
            (AllocateTask::Deallocate(group_id), true) => {
                // 从总容量和预留容量中同时扣掉这一整组。
                self.counter.on_group_deallocated();
                // 保留编号供将来重新申请，不能再直接领取该组。
                self.unallocated_groups.insert(group_id)
            }
            // 补组失败退回编号，前台仍会清除在途标志并唤醒等待者，后台写位图失败也不增加计数。
            (AllocateTask::Allocate(group_id), false) => self.unallocated_groups.insert(group_id),
            // 回收失败恢复空组可领状态，即使打洞前已删除位图也不会在此补写。
            (AllocateTask::Deallocate(group_id), false) => self.allocated_groups.insert(group_id),
            // 无操作任务不改变任一集合或容量计数。
            _ => false,
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_group_allocator() {
        let dir = tempfile::tempdir().unwrap();

        let config = ClustersConfig {
            path: dir.path().into(),
            chunk_size: CHUNK_SIZE_NORMAL,
            create: true,
        };

        let clusters = Clusters::open(&config).unwrap();
        let counter = Arc::new(AllocatorCounter::new(CHUNK_SIZE_NORMAL));
        let mut group_allocator = GroupAllocator::init(counter);

        let group_id_1 = group_allocator.allocate(&clusters, true).unwrap();
        assert_eq!(group_id_1, GroupId::default());
        assert_eq!(group_allocator.next_group_id, group_id_1.plus_one());
        assert!(group_allocator.allocated_groups.is_empty());
        assert!(group_allocator.unallocated_groups.is_empty());

        let group_id_2 = group_allocator.allocate(&clusters, true).unwrap();
        assert_eq!(group_id_1.plus_one(), group_id_2);
        assert_eq!(group_allocator.next_group_id, group_id_2.plus_one());
        assert!(group_allocator.allocated_groups.is_empty());
        assert!(group_allocator.unallocated_groups.is_empty());

        group_allocator.deallocate(group_id_1);
        assert_eq!(group_allocator.next_group_id, group_id_2.plus_one());
        assert_eq!(group_allocator.allocated_groups.len(), 1);
        assert!(group_allocator.unallocated_groups.is_empty());

        let group_id_3 = group_allocator.allocate(&clusters, true).unwrap();
        assert_eq!(group_id_1, group_id_3);
        assert_eq!(group_allocator.next_group_id, group_id_2.plus_one());
        assert!(group_allocator.allocated_groups.is_empty());
        assert!(group_allocator.unallocated_groups.is_empty());

        group_allocator.allocate(&clusters, false).unwrap_err();
    }

    #[test]
    fn test_group_allocator_task() {
        let counter = Arc::new(AllocatorCounter::new(CHUNK_SIZE_NORMAL));
        let mut group_allocator = GroupAllocator::init(counter);
        assert!(group_allocator.allocated_groups.is_empty());
        assert!(group_allocator.unallocated_groups.is_empty());
        assert_eq!(group_allocator.next_group_id.cluster(), 0);

        let task = group_allocator.get_allocate_task(2, 4);
        assert!(matches!(task, AllocateTask::Allocate(_)));
        assert!(group_allocator.allocated_groups.is_empty());
        assert!(group_allocator.unallocated_groups.is_empty());
        assert_eq!(group_allocator.next_group_id.cluster(), 1);

        group_allocator.finish_allocate_task(task, false);
        let task = group_allocator.get_allocate_task(2, 4);
        assert!(matches!(task, AllocateTask::Allocate(_)));
        assert!(group_allocator.allocated_groups.is_empty());
        assert!(group_allocator.unallocated_groups.is_empty());
        assert_eq!(group_allocator.next_group_id.cluster(), 1);

        group_allocator.finish_allocate_task(task, true);
        assert_eq!(group_allocator.allocated_groups.len(), 1);
        assert_eq!(group_allocator.unallocated_groups.len(), 0);
        assert_eq!(group_allocator.next_group_id.cluster(), 1);

        let task = group_allocator.get_allocate_task(2, 4);
        assert!(matches!(task, AllocateTask::Allocate(_)));
        group_allocator.finish_allocate_task(task, true);
        assert_eq!(group_allocator.allocated_groups.len(), 2);
        assert_eq!(group_allocator.unallocated_groups.len(), 0);
        assert_eq!(group_allocator.next_group_id.cluster(), 2);

        let task = group_allocator.get_allocate_task(2, 4);
        assert!(matches!(task, AllocateTask::None));
        group_allocator.finish_allocate_task(task, true);
        assert_eq!(group_allocator.allocated_groups.len(), 2);
        assert_eq!(group_allocator.unallocated_groups.len(), 0);
        assert_eq!(group_allocator.next_group_id.cluster(), 2);

        let task = group_allocator.get_allocate_task(3, 4);
        assert!(matches!(task, AllocateTask::Allocate(_)));
        group_allocator.finish_allocate_task(task, false);
        assert_eq!(group_allocator.allocated_groups.len(), 2);
        assert_eq!(group_allocator.unallocated_groups.len(), 1);
        assert_eq!(group_allocator.next_group_id.cluster(), 3);

        let task = group_allocator.get_allocate_task(1, 1);
        assert!(matches!(task, AllocateTask::Deallocate(_)));
        group_allocator.finish_allocate_task(task, false);
        assert_eq!(group_allocator.allocated_groups.len(), 2);
        assert_eq!(group_allocator.unallocated_groups.len(), 1);
        assert_eq!(group_allocator.next_group_id.cluster(), 3);
    }
}
