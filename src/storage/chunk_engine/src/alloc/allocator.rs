use super::super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};

// 每个槽位大小对应一个分配器，同档的块句柄共享组位图和位置引用记录。
pub struct Allocator {
    // 这把进程内互斥锁把选槽、修改位图和登记所有者串在一起，也保护空组池和冻结组。
    allocator: Mutex<ChunkAllocator>,
    // 标志只协调本档前台缺槽时的扩组，后台维护另行领取组号。
    allocating_group: AtomicBool,
    // 缺槽的线程在这里等前台扩组结束，唤醒后仍须重新查找可用槽。
    group_allocation_done: Condvar,
    // 与槽位和组分配器共享原子计数，供引擎按档统计容量及引用。
    pub counter: Arc<AllocatorCounter>,
    // 持有本档的簇文件，组号选择文件，位置决定文件内偏移。
    pub clusters: Clusters,
}

// 同档的内存状态由锁串行更新，耗时的组空间申请留在锁外。
impl Allocator {
    // 打开一个大小档时按 RocksDB 组位图恢复可分配空间，位置引用随后由块句柄建立。
    pub fn load(clusters: Clusters, it: RocksDBIterator) -> Result<Arc<Allocator>> {
        // 用本档槽宽把槽数换算成字节，恢复和运行期更新使用同一份计数。
        let counter = Arc::new(AllocatorCounter::new(clusters.chunk_size));
        // 只有位图加载成功才向调用方交出可共享的分配器。
        Ok(Arc::new(Self {
            // 按槽宽前缀扫描组记录，重建满组、活跃组和空组，解析失败直接返回错误。
            allocator: Mutex::new(ChunkAllocator::load(
                it,
                counter.clone(),
                clusters.chunk_size,
            )?),
            // 刚加载时没有前台线程持有扩组任务。
            allocating_group: AtomicBool::new(false),
            // 等待队列与本实例的位图锁配对，其他大小档的扩组不会唤醒这里的线程。
            group_allocation_done: Condvar::new(),
            counter,
            clusters,
        }))
    }

    // 为所有者预留一个槽，返回的单槽块既可直接写入，也可把引用转交给多段布局。
    pub fn allocate(self: &Arc<Self>, owner: ChunkOwner, allow_to_allocate: bool) -> Result<Chunk> {
        // 仅在现有槽耗尽且本次获准扩组时才调用这个一次性闭包。
        let pos = self.allocate_position_with(owner, allow_to_allocate, |group_id| {
            // 在组号指定的簇文件中预留连续 256 个槽，前台扩组不单独写空组位图。
            self.clusters.allocate(group_id)
        })?;
        // 新槽已经登记一次待提交引用，构造句柄时直接接管它。
        Ok(Chunk::new(
            ChunkMeta {
                // 此时只确定磁盘位置，数据长度和校验信息随后由写入路径填写。
                pos,
                ..Default::default()
            },
            // 分配器随句柄保留，若首槽已转给附加段，归还引用的责任也随之转移。
            self.clone(),
            owner,
        ))
    }

    // 优先复用已有空间，缺槽时让一个前台线程在锁外扩组，其余线程醒来重试。
    fn allocate_position_with(
        &self,
        owner: ChunkOwner,
        allow_to_allocate: bool,
        allocate_group: impl FnOnce(GroupId) -> Result<()>,
    ) -> Result<Position> {
        // 每轮都先尝试领槽，只有负责扩组的线程才带着锁和任务离开循环。
        let (mut allocator, task, group_id) = loop {
            // 同时保护空闲检查和扩组资格的取得，避免两个前台线程为同一次短缺同时领任务。
            let mut allocator = self.allocator.lock().unwrap();
            // 禁止底层在持锁时扩组，先从编号最小的活跃组或已有空组取槽。
            match allocator.allocate(&self.clusters, owner, false) {
                // 槽位图和待提交引用都已更新，返回时释放互斥锁。
                Ok(pos) => return Ok(pos),
                // 此处的 NoSpace 只说明没有现成槽位，尚未向文件系统申请空间。
                Err(Error::NoSpace) => {}
                // 其他错误直接交给调用者，扩组不能替代原错误的处理。
                Err(err) => return Err(err),
            }

            // 先检查是否已有前台扩组，即使本次无权新建组也可以等待这次结果。
            if self.allocating_group.load(Ordering::Acquire) {
                // 等待时原子地释放位图锁，醒来重新取得锁后立即释放，下一轮会再次加锁。
                drop(self.group_allocation_done.wait(allocator).unwrap());
                // 通知不授予槽位，扩组失败、其他线程抢先取槽或虚假唤醒都需要复查。
                continue;
            }
            // 没有正在进行的前台扩组时，禁止扩组的请求只能把缺槽交给上层处理。
            if !allow_to_allocate {
                // 只有经过 Allocators::allocate 的小请求才可能换档，直接指定本档的调用会收到原错误。
                return Err(Error::NoSpace);
            }
            // 在释放互斥锁前声明本线程负责扩组，使后来缺槽的前台线程进入等待。
            self.allocating_group.store(true, Ordering::Release);

            // 空组下限设为一且不触发缩容，先取回可复用的组号或推进新组号。
            let task = allocator.group_allocator.get_allocate_task(1, usize::MAX);
            // 同一临界区内已确认空组耗尽，此处若没有拿到扩组任务就违反了该前提。
            let AllocateTask::Allocate(group_id) = task else {
                unreachable!("empty allocator should request group allocation: {task:?}");
            };
            // 将预留的组号和原任务一起带出循环，供文件操作和结果登记分别使用。
            break (allocator, task, group_id);
        };

        // 在申请文件空间前解锁，让其他线程仍可释放旧槽或从新空出的槽分配。
        drop(allocator);
        // 同步调用一次扩组闭包，暂存错误以便先恢复组号和唤醒等待者。
        let result = allocate_group(group_id);

        // 重新锁住当前组池，保留文件操作期间其他线程对位图所做的更新。
        allocator = self.allocator.lock().unwrap();
        // 成功把组放入可用空组池并更新计数，失败把组号退回未分配集合。
        allocator
            .group_allocator
            .finish_allocate_task(task, result.is_ok());
        // 无论文件申请是否成功都交还前台扩组资格。
        self.allocating_group.store(false, Ordering::Release);
        // 持锁通知全部等待者，它们要等本线程释放锁后才能再次选槽。
        self.group_allocation_done.notify_all();
        // 扩组失败时仅发起者返回文件错误，等待者醒来仍缺槽且获准扩组时可再领任务。
        result?;

        // Publish and consume the newly allocated group while holding the same lock,
        // so a waking waiter cannot take it first.
        // 仍按活跃组优先的规则取槽，锁外期间腾出的槽也可能被选中。
        allocator.allocate(&self.clusters, owner, false)
    }

    // 加载和克隆先取得首段引用，按 64 KiB 改写时也用此入口单独复用未改动的槽。
    /// Build only the first extent's guard. This is an intermediate handle:
    /// `Allocators` and `Chunk::clone` must attach all remaining extent guards
    /// before publishing it. Full metadata loads use `Allocators::reference`.
    pub(crate) fn reference_first(
        self: &Arc<Self>,
        owner: ChunkOwner,
        meta: ChunkMeta,
        kind: ReferenceKind,
    ) -> Result<Chunk> {
        // 先核对首段的占用与引用来源，失败时尚未构造会在析构时减引用的句柄。
        self.reference_position(owner, meta.pos, kind)?;
        // 把首段引用交给块对象，后续补段出错时该对象析构会归还首段。
        Ok(Chunk::new(meta, self.clone(), owner))
    }

    // 为一个物理段登记引用，引用来源决定是否允许新建跟踪记录。
    pub(crate) fn reference_position(
        &self,
        owner: ChunkOwner,
        pos: Position,
        kind: ReferenceKind,
    ) -> Result<()> {
        // 空位置表示没有磁盘槽，内联块无需修改组位图或引用计数。
        if !pos.is_null() {
            // 槽须已占用且已有记录的所有者须匹配，Shared 还要求记录存在，允许共享待提交槽。
            // Persisted 拒绝已有的非存活记录，Recovered 拒绝已存活记录，检查失败返回 MetaError。
            self.allocator.lock().unwrap().reference(pos, owner, kind)?;
        }
        Ok(())
    }

    // 块或附加段句柄析构时交还一次引用，已提交的槽即使无人引用也继续占用。
    pub fn dereference(&self, pos: Position, owner: ChunkOwner) {
        // 内联块和已把首槽转给附加段的临时块都留下空位置，析构时无需扣减。
        if !pos.is_null() {
            // 与提交和删除共用位图锁，防止最后一次减引用与存活标志更新交错。
            let mut allocator = self.allocator.lock().unwrap();
            // 最后一次减引用会移除跟踪记录，只有待提交或已删除的槽才同时清除占用位。
            allocator.dereference(pos, owner)
        }
    }

    // 元数据移除位置后撤销其持久占用，仍在读取旧版本的句柄可以继续持有槽。
    /// Marks a position as deleted from RocksDB.
    ///
    /// See [`ChunkAllocator::mark_deleted`] for details.
    pub fn mark_deleted(&self, pos: Position, owner: ChunkOwner) {
        // 只对真实磁盘位置执行删除后的内存更新。
        if !pos.is_null() {
            // 检查引用和撤销占用须在同一临界区完成，最后一个旧句柄也可能正在析构。
            let mut allocator = self.allocator.lock().unwrap();
            // 有引用时只清除存活标志，无跟踪记录时直接释放已占用的位图位。
            allocator.mark_deleted(pos, owner)
        }
    }

    // 提交成功后将待提交的槽转为持久占用，保留现有句柄的引用数。
    /// Marks a position as alive (persisted in RocksDB).
    ///
    /// See [`ChunkAllocator::mark_alive`] for details.
    pub fn mark_alive(&self, pos: Position, owner: ChunkOwner) {
        // 空位置没有需要跨句柄保留的磁盘空间。
        if !pos.is_null() {
            // 在位图锁内设置存活标志，让随后取得锁的析构路径看到新的占用状态。
            let mut allocator = self.allocator.lock().unwrap();
            // 底层要求记录存在且所有者匹配，因此发布时必须仍有句柄持有该槽。
            allocator.mark_alive(pos, owner)
        }
    }

    // 按空组数上下限领取一次后台维护任务，实际文件操作由领任务者执行。
    pub fn get_allocate_task(&self, min_remain: usize, max_remain: usize) -> AllocateTask {
        // 持锁检查空组数并取走候选组号，防止前台同时消费待回收的空组。
        let mut allocator = self.allocator.lock().unwrap();
        // 只统计池中可领取的空组，在途补组尚未计入，因此多个维护线程可能各领一个组号。
        allocator
            .group_allocator
            .get_allocate_task(min_remain, max_remain)
    }

    // 将锁外维护的结果登记回本档组池，失败时恢复组号原来的用途。
    pub fn finish_allocate_task(&self, task: AllocateTask, succ: bool) {
        // 重新取得组池锁，与其他任务的领取和前台取组互斥。
        let mut allocator = self.allocator.lock().unwrap();
        // 扩组失败退回组号，缩组失败放回空组，后台补组成功也不唤醒等待前台扩组的线程。
        allocator.group_allocator.finish_allocate_task(task, succ);
    }

    // 执行一次后台扩缩组，文件和元数据分步更新，出错时仍须归还任务。
    pub fn do_allocate_task(
        &self,
        min_remain: usize,
        max_remain: usize,
        meta_store: &MetaStore,
    ) -> Result<AllocateTask> {
        // 领取后锁已释放，后续文件和数据库操作不会一直占用位图锁。
        let task = self.get_allocate_task(min_remain, max_remain);

        // 用闭包承接各步骤的错误，确保中途失败也能走到统一的组池收尾。
        let result = match task {
            // 空组数已在目标范围，调用方可以提前结束本档的维护循环。
            AllocateTask::None => return Ok(task),
            // 新组先准备物理空间，再让重启扫描能找到它的空位图。
            AllocateTask::Allocate(group_id) => (|| {
                // 文件预分配失败时跳过数据库登记，组号稍后可重新领取。
                self.clusters.allocate(group_id)?;
                // 写入空组位图失败时此处不会撤销已经完成的文件预分配。
                meta_store.allocate_group(group_id)
            })(),
            // 回收任务领取时已将该空组移出可供前台分配的集合。
            AllocateTask::Deallocate(group_id) => (|| {
                tracing::warn!("deallocate group: {:?}", group_id);
                // 先删除 RocksDB 组位图，删除失败就保留文件空间。
                meta_store.remove_group(group_id)?;
                // 对整组文件区间打洞，失败时组号会回到空组池，此处不重写已删位图。
                self.clusters.deallocate(group_id)
            })(),
        };

        // 将两步操作的合并结果交给组池，错误也不能让组号一直悬空。
        self.finish_allocate_task(task, result.is_ok());

        // 先完成内存收尾，再把文件或数据库错误交回本档维护循环。
        result?;
        // 上层将扩组和缩组合计为完成次数，只有 None 和错误会提前结束本档循环。
        Ok(task)
    }

    // 预留字节数超过阈值时尝试冻结一个活跃组，供引擎迁移其中的块。
    pub fn get_compact_task(&self, max_reserved_bytes: u64) -> Option<GroupId> {
        // 持锁完成候选选择和冻结，避免前台继续向待迁移组分配新槽。
        let mut allocator = self.allocator.lock().unwrap();
        // 空组和冻结组的空槽也计入预留字节，超过阈值后只能从活跃组中选编号最大的一组。
        allocator.get_compact_task(max_reserved_bytes)
    }

    // 引擎结束迁移尝试后交还组号，迁移中途出错也走这条路径。
    pub fn finish_compact_task(&self, group_id: GroupId) {
        // 与旧句柄释放槽位共用一把锁，按收尾时的实际剩余占用决定去向。
        let mut allocator = self.allocator.lock().unwrap();
        // 仍冻结的组恢复参与分配，已清空并归池的组无需再次插入。
        allocator.finish_compact_task(group_id)
    }
}

// 最后一个共享引用释放后才进入本档分配器的析构流程。
impl Drop for Allocator {
    // 此处只记录退出，簇文件随字段析构关闭，磁盘上的组仍保留。
    fn drop(&mut self) {
        tracing::info!("Allocator {:?} is dropping...", self.clusters);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_owner() -> ChunkOwner {
        ChunkOwner::from_chunk_id(b"test-chunk")
    }

    fn create_allocator() -> (tempfile::TempDir, Arc<Allocator>) {
        let dir = tempfile::tempdir().unwrap();
        let clusters = Clusters::open(&ClustersConfig {
            path: dir.path().into(),
            chunk_size: CHUNK_SIZE_NORMAL,
            create: true,
        })
        .unwrap();
        let meta_store = MetaStore::open(&MetaStoreConfig {
            rocksdb: RocksDBConfig {
                path: dir.path().join("meta"),
                create: true,
                ..Default::default()
            },
            ..Default::default()
        })
        .unwrap();
        let allocator = Allocator::load(clusters, meta_store.iterator()).unwrap();
        (dir, allocator)
    }

    #[test]
    fn test_allocator() {
        use rand::seq::SliceRandom;
        let dir = tempfile::tempdir().unwrap();

        let cluster_config = ClustersConfig {
            path: dir.path().into(),
            chunk_size: CHUNK_SIZE_NORMAL,
            create: true,
        };
        let clusters = Clusters::open(&cluster_config).unwrap();

        let meta_store_config = MetaStoreConfig {
            rocksdb: RocksDBConfig {
                path: dir.path().join("meta"),
                create: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let meta_store = Arc::new(MetaStore::open(&meta_store_config).unwrap());

        let allocator = Allocator::load(clusters, meta_store.iterator()).unwrap();

        for _ in 0..10000 {
            let chunk = allocator.allocate(test_owner(), true).unwrap();
            assert_eq!(chunk.meta().pos, Position::new(GroupId::default(), 0));
        }

        const N: usize = 1000;
        let mut chunks = vec![];
        for _ in 0..N {
            let chunk = allocator.allocate(test_owner(), true).unwrap();
            chunks.push(std::sync::Arc::new(chunk));
        }

        {
            let allocator = allocator.allocator.lock().unwrap();
            assert_eq!(allocator.full_groups.len(), N / 256);
            assert_eq!(allocator.active_groups.len(), 1);
            assert_eq!(
                allocator.active_groups.iter().next().unwrap().1.count() as usize,
                N % 256
            );
        }

        const T: usize = 8;
        (0..T)
            .map(|i| {
                let chunks = chunks.clone();
                std::thread::spawn(move || {
                    let mut vec = create_aligned_vec(ALIGN_SIZE);
                    vec.fill(0);
                    for chunk in chunks.iter() {
                        if chunk.meta().pos.index() as usize % T == i {
                            vec.fill(chunk.meta().pos.index());
                            chunk.pwrite(&vec[..], 0, false).unwrap();
                        }
                    }
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .for_each(|t| t.join().unwrap());

        chunks.shuffle(&mut rand::rng());

        (0..T)
            .map(|i| {
                let chunks = chunks.clone();
                std::thread::spawn(move || {
                    let mut buf = [0u8; 8];
                    for chunk in chunks.iter() {
                        if chunk.meta().pos.index() as usize % T == i {
                            assert!(chunk.pread(&mut buf, 0, false).is_ok());
                            assert_eq!(buf, [chunk.meta().pos.index(); 8]);
                        }
                    }
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .for_each(|t| t.join().unwrap());

        chunks.clear();

        {
            let allocator = allocator.allocator.lock().unwrap();
            assert!(allocator.full_groups.is_empty());
            assert!(allocator.active_groups.is_empty());
        }

        {
            allocator.mark_alive(Position(0), test_owner());
            allocator.mark_deleted(Position(0), test_owner());
        }
    }

    #[test]
    fn test_allocate_group_without_holding_allocator_lock() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::mpsc;
        use std::time::Duration;

        let (_dir, allocator) = create_allocator();

        let allocation_calls = Arc::new(AtomicUsize::new(0));
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        let (started_tx, started_rx) = mpsc::channel();

        let first = {
            let allocator = allocator.clone();
            let allocation_calls = allocation_calls.clone();
            let release = release.clone();
            std::thread::spawn(move || {
                allocator.allocate_position_with(test_owner(), true, |_| {
                    allocation_calls.fetch_add(1, Ordering::Relaxed);
                    started_tx.send(()).unwrap();
                    let (lock, condvar) = &*release;
                    let mut released = lock.lock().unwrap();
                    while !*released {
                        released = condvar.wait(released).unwrap();
                    }
                    Ok(())
                })
            })
        };
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        // The allocation I/O is blocked, but unrelated allocator operations can still lock it.
        let (probe_tx, probe_rx) = mpsc::channel();
        let probe_allocator = allocator.clone();
        let probe = std::thread::spawn(move || {
            probe_allocator.get_compact_task(0);
            probe_tx.send(()).unwrap();
        });
        probe_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        probe.join().unwrap();

        let second = {
            let allocator = allocator.clone();
            let allocation_calls = allocation_calls.clone();
            std::thread::spawn(move || {
                allocator.allocate_position_with(test_owner(), false, |_| {
                    allocation_calls.fetch_add(1, Ordering::Relaxed);
                    panic!("waiter should reuse the in-flight group allocation")
                })
            })
        };

        {
            let (lock, condvar) = &*release;
            *lock.lock().unwrap() = true;
            condvar.notify_one();
        }

        let first_pos = first.join().unwrap().unwrap();
        let second_pos = second.join().unwrap().unwrap();
        assert_eq!(allocation_calls.load(Ordering::Relaxed), 1);
        assert_eq!(first_pos.group_id(), second_pos.group_id());

        allocator.dereference(first_pos, test_owner());
        allocator.dereference(second_pos, test_owner());
    }

    #[test]
    fn test_waiter_retries_failed_group_allocation() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::mpsc;

        let (_dir, allocator) = create_allocator();
        let allocation_calls = Arc::new(AtomicUsize::new(0));
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        let (started_tx, started_rx) = mpsc::channel();

        let first = {
            let allocator = allocator.clone();
            let allocation_calls = allocation_calls.clone();
            let release = release.clone();
            std::thread::spawn(move || {
                allocator.allocate_position_with(test_owner(), true, |_| {
                    allocation_calls.fetch_add(1, Ordering::Relaxed);
                    started_tx.send(()).unwrap();
                    let (lock, condvar) = &*release;
                    let mut released = lock.lock().unwrap();
                    while !*released {
                        released = condvar.wait(released).unwrap();
                    }
                    Err(Error::IoError("injected allocation failure".into()))
                })
            })
        };
        started_rx.recv().unwrap();

        let second = {
            let allocator = allocator.clone();
            let allocation_calls = allocation_calls.clone();
            std::thread::spawn(move || {
                allocator.allocate_position_with(test_owner(), true, |_| {
                    allocation_calls.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                })
            })
        };

        {
            let (lock, condvar) = &*release;
            *lock.lock().unwrap() = true;
            condvar.notify_one();
        }

        assert!(matches!(first.join().unwrap(), Err(Error::IoError(_))));
        let second_pos = second.join().unwrap().unwrap();
        assert_eq!(allocation_calls.load(Ordering::Relaxed), 2);
        allocator.dereference(second_pos, test_owner());
    }

    #[test]
    fn test_allocator_do_allocate_task() {
        let dir = tempfile::tempdir().unwrap();
        const S: Size = CHUNK_SIZE_NORMAL;

        let cluster_config = ClustersConfig {
            path: dir.path().into(),
            chunk_size: S,
            create: true,
        };
        let clusters = Clusters::open(&cluster_config).unwrap();

        let meta_store_config = MetaStoreConfig {
            rocksdb: RocksDBConfig {
                path: dir.path().join("meta"),
                create: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let meta_store = Arc::new(MetaStore::open(&meta_store_config).unwrap());

        let allocator = Allocator::load(clusters, meta_store.iterator()).unwrap();

        for _ in 0..4 {
            assert!(matches!(
                allocator.do_allocate_task(4, 8, &meta_store).unwrap(),
                AllocateTask::Allocate(_)
            ));
        }
        assert!(matches!(
            allocator.do_allocate_task(4, 8, &meta_store).unwrap(),
            AllocateTask::None
        ));

        let s = allocator.counter.used_size();
        assert_eq!(s.allocated_size, S * GroupState::TOTAL_BITS as u64 * 4);
        assert_eq!(s.reserved_size, S * GroupState::TOTAL_BITS as u64 * 4);

        for _ in 2..4 {
            assert!(matches!(
                allocator.do_allocate_task(1, 2, &meta_store).unwrap(),
                AllocateTask::Deallocate(_)
            ));
        }
        assert!(matches!(
            allocator.do_allocate_task(1, 2, &meta_store).unwrap(),
            AllocateTask::None
        ));

        let s = allocator.counter.used_size();
        assert_eq!(s.allocated_size, S * GroupState::TOTAL_BITS as u64 * 2);
        assert_eq!(s.reserved_size, S * GroupState::TOTAL_BITS as u64 * 2);
    }
}
