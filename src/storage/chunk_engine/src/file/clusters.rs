// 复用引擎中的簇文件、组号、槽位位置和跨语言描述符结构。
use super::super::*;
// 恢复路径通过扩展方法按文件区间查询映射并读取底层设备。
use blkreader::{BlkReader, Options};
// 文件表持有目录路径，对外只借出描述符编号，调试输出单独实现。
use std::{fmt::Debug, os::fd::AsRawFd, path::PathBuf};

// 分配器按槽位容量构造一份打开参数，默认构造时不允许创建缺失文件。
#[derive(Debug, Default)]
pub struct ClustersConfig {
    // 上层在存储根目录下按容量命名子目录，这里接收已拼好的子目录路径。
    pub path: PathBuf,
    // 指定本套文件中每个槽位的字节容量，供加载分配器和统计空间使用。
    pub chunk_size: Size,
    // 为真时允许补建目录和簇文件，为假时要求已有文件可读写。
    pub create: bool,
}

// 一个分配器持有一套固定编号的簇文件，块通过共享分配器维持句柄生命周期。
pub struct Clusters {
    // 调试输出用目录标识这套文件，读写时直接按簇号查表。
    pub path: PathBuf,
    // 分配器用这个容量加载组状态，实际读写偏移由传入的位置编码计算。
    pub chunk_size: Size,
    // 下标就是八位簇号，构造后通过共享引用访问，整表释放时关闭各文件句柄。
    files: Vec<Cluster>,
}

// 按组号或槽位位置选择文件，将空间管理、读写和恢复请求转交给对应簇。
impl Clusters {
    // 簇号占八位，完整文件表覆盖从 00 到 FF 的全部取值。
    const COUNT: u32 = 256;

    // 为指定容量打开完整文件表，全部成功后才交给分配器加载组状态。
    pub fn open(config: &ClustersConfig) -> Result<Self> {
        // 先在局部容器收集已打开的簇，途中返回错误会自动关闭此前取得的句柄。
        let mut files: Vec<Cluster> = vec![];

        // 只有允许创建时才补齐目录层级，恢复已有目录时不主动创建。
        if config.create {
            // 先准备目录，使接下来的文件系统探测能针对实际存放路径进行。
            std::fs::create_dir_all(&config.path)
                // 目录创建失败就携带路径返回，不再尝试打开簇文件。
                .map_err(|e| Error::IoError(format!("create dir {:?} fail: {e:?}", config.path)))?;
        }

        // 同目录的所有簇复用一次探测结果，统一决定第二个句柄的打开标志。
        let support_direct_io = FsType::check(&config.path).support_direct_io();
        // 按簇号递增打开每个文件，保证追加顺序与位置编码中的下标一致。
        for cluster_id in 0..Self::COUNT {
            // 使用两位大写十六进制文件名，低编号也保留前导零。
            let file_path = config.path.join(format!("{cluster_id:02X}"));
            // 每个簇的两个句柄都打开后才入表，失败时已创建的磁盘文件仍会保留。
            files.push(Cluster::open(&file_path, config.create, support_direct_io)?);
        }

        // 只发布完整文件表，后续八位簇号可直接作为下标。
        Ok(Clusters {
            // 复制目录路径，使文件表的生命周期独立于临时配置。
            path: config.path.clone(),
            // 保存本套文件的槽位容量，供上层建立对应的空间计数器。
            chunk_size: config.chunk_size,
            // 把已打开的全部簇移入返回值，后续请求无需按次打开文件。
            files,
        })
    }

    // 为整组预留一段连续的文件偏移，底层设备上的物理区间未必连续。
    pub fn allocate(&self, group_id: GroupId) -> Result<()> {
        // 前台缺槽且允许扩容时，Allocator 在锁内认领扩组任务，解锁后才来这里预留空间。
        // 返回后前台重新持锁登记成败并通知等待者，成功时先取槽再解锁，等待者拿锁后重新查找空槽。
        // 后台预分配还需写入空位图，写库失败时组号退回未分配集合，已预留的区间不会自动打洞。
        self.files[group_id.cluster() as usize].fallocate(group_id, false)
    }

    // 后台回收先移除组元数据，再请求释放对应簇中的文件区间。
    pub fn deallocate(&self, group_id: GroupId) -> Result<()> {
        // 打洞失败时分配器把组放回内存中的空组池，先前删除的位图记录不会在这里重建。
        self.files[group_id.cluster() as usize].fallocate(group_id, true)
    }

    // 读取单个物理块内的一段数据，内部重写可用它取回需要保留的旧字节。
    pub fn pread(
        &self,
        pos: Position,
        buf: &mut [u8],
        offset: u32,
        use_normal_fd: bool,
    ) -> Result<()> {
        // 按位置中的簇号选文件，保留槽内偏移和强制普通读标志，由底层循环读满。
        self.files[pos.cluster() as usize].pread(pos, buf, offset, use_normal_fd)
    }

    // 把上层按物理块边界切好的连续数据写入对应槽位。
    pub fn pwrite(
        &self,
        pos: Position,
        buf: &[u8],
        offset: u32,
        use_normal_fd: bool,
    ) -> Result<()> {
        // Chunk 已按槽位容量裁剪切片，这里只选文件，不再检查槽内字节偏移和长度是否越界。
        self.files[pos.cluster() as usize].pwrite(pos, buf, offset, use_normal_fd)
    }

    // 接收属于同一物理块的多段借用数据，跨块切分已由 Chunk 完成。
    pub(crate) fn pwritev(
        &self,
        pos: Position,
        bufs: &mut [std::io::IoSlice<'_>],
        offset: u32,
        use_normal_fd: bool,
    ) -> Result<()> {
        // 下传可变描述符切片供原地整理和推进，写入失败会阻止调用方继续下一块。
        self.files[pos.cluster() as usize].pwritev(pos, bufs, offset, use_normal_fd)
    }

    // 向异步读路径提供槽位的两个描述符编号和基址，返回值本身不延长文件寿命。
    pub fn fd_and_offset(&self, pos: Position) -> FdAndOffset {
        // 通过槽位中的簇号借用文件，异步读任务靠持有块及其分配器维持句柄有效。
        let cluster = &self.files[pos.cluster() as usize];
        // Chunk::read_extents 为每个槽补上容量，服务端按读区间与各槽的交集生成读段。
        FdAndOffset {
            // 缓冲读选用这个编号，取原始值不会复制或转移文件所有权。
            normal_fd: cluster.normal_fd.as_raw_fd(),
            // 服务端关闭缓冲读时直接选这个编号，不经过 Cluster::pread 的对齐判断。
            direct_fd: cluster.direct_fd.as_raw_fd(),
            // 导出槽位在文件中的字节基址，服务端再加本次读段相对槽位的偏移。
            offset: pos.offset().into(),
        }
    }

    // Allocators 只同步首个容量档的零号簇所在的文件系统，前提是所有档位都在该文件系统上。
    /// Call syncfs to sync all filesystem metadata (all files share same filesystem).
    pub fn syncfs(&self) -> Result<()> {
        // 完整打开保证零号簇存在，这里不会逐目录检查挂载关系。
        self.files[0].syncfs()
    }

    // 校验恢复时从槽位起点探测或读取底层区间，把读取方式交给上层判断。
    /// Read data from raw block device using extent physical offsets.
    ///
    /// Recovers data from unwritten extents where data exists on block device
    /// but extent metadata hasn't been persisted.
    ///
    /// Uses the `blkreader` crate which provides:
    /// - Direct block device reading via FIEMAP extent information
    /// - Proper handling of unwritten extents (reads raw data from device)
    /// - Global block device cache for improved performance
    pub fn read_from_block_device(
        &self,
        chunk_id: &[u8],
        pos: Position,
        buf: &mut [u8],
        dry_run: bool,
    ) -> Result<blkreader::State> {
        // 位置决定要查询映射的簇文件，逻辑块标识只用于错误定位。
        let cluster = &self.files[pos.cluster() as usize];

        // 首轮探测和第二轮读取按相同的槽位边界分段，仅切换 dry_run。
        let options = Options::new()
            // 允许复用全局块设备缓存，减少逐块恢复时重复打开设备的开销。
            .with_cache(true) // Enable global block device cache
            // 允许回退到常规文件读取，上层检查返回状态以区分实际采用的路径。
            .with_allow_fallback(true) // Allow fallback to normal read if direct fails
            // 遇到标为未写入的区间也尝试取设备数据，以便按元数据校验和判断能否恢复。
            .with_zero_unwritten(false) // Don't zero unwritten extents - read raw data
            // 实际读取要求填满传入的分段缓冲区，避免用残缺数据做整块校验。
            .with_read_exact(true) // Ensure full buffer is read
            // 首轮若所有分段都回退且未强制校验，Chunk::verify_data 直接返回，跳过第二轮。
            .with_dry_run(dry_run); // Dry run mode if specified

        // 首轮任一段满足 !state.used_fallback，整块校验通过后就从块头回写到对齐后的长度。
        // 单独强制校验只要求实读并核对有效字节的 CRC32C，第二轮的回退状态不改变回写决定。
        cluster
            // 借用第二个文件句柄作为查询文件映射的入口，底层块设备由读取库解析。
            .direct_fd
            // 从槽位基址开始处理本段长度，返回的状态保留是否回退的信息。
            .blk_read_at_opt(buf, pos.offset().into(), &options)
            // 将读取库错误连同逻辑块标识封装，终止本轮校验恢复。
            .map_err(|e| Error::chunk_io_error(chunk_id, "blkreader error", e))
    }
}

impl Debug for Clusters {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Clusters")
            .field("path", &self.path)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_clusters() {
        let dir = tempfile::tempdir().unwrap();

        let config = ClustersConfig {
            path: dir.path().into(),
            chunk_size: CHUNK_SIZE_NORMAL,
            create: true,
        };

        let clusters = Clusters::open(&config).unwrap();

        let group_id = GroupId::new(CHUNK_SIZE_NORMAL, 0, 0);
        let cluster = &clusters.files[0];
        let meta = cluster.normal_fd.metadata().unwrap();
        assert_eq!(meta.len(), 0);

        clusters.allocate(group_id).unwrap();
        let meta = cluster.normal_fd.metadata().unwrap();
        assert_eq!(meta.len(), group_id.size());

        let group_id_3 = GroupId::new(CHUNK_SIZE_NORMAL, 0, 3);
        clusters.allocate(group_id_3).unwrap();
        let meta = cluster.normal_fd.metadata().unwrap();
        assert_eq!(meta.len(), group_id.size() * 4);

        clusters.deallocate(group_id).unwrap();
        let meta = cluster.normal_fd.metadata().unwrap();
        assert_eq!(meta.len(), group_id.size() * 4);

        clusters.deallocate(group_id_3).unwrap();
        let meta = cluster.normal_fd.metadata().unwrap();
        assert_eq!(meta.len(), group_id.size() * 4);

        let config = ClustersConfig {
            path: std::path::Path::new("/proc/test").into(),
            chunk_size: CHUNK_SIZE_NORMAL,
            create: true,
        };
        assert!(Clusters::open(&config).is_err());
    }
}
