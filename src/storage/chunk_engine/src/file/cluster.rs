// 两个打开实例都由 File 持有，离开作用域时各自关闭。
use std::fs::File;
// 向量写借用各段数据，只需移动切片描述符就能跳过已写前缀。
use std::io::IoSlice;
// 调用底层系统接口时只取描述符编号，文件所有权仍留在 Rust。
use std::os::fd::AsRawFd;
// 按绝对位置读写，使并发请求无需争用或调整共享文件游标。
use std::os::unix::fs::FileExt;
// 打开时借用上层拼好的簇文件路径。
use std::path::Path;
// 通过 Unix 扩展为同一路径的两次打开分别设置同步或直接读写标志。
use std::{fs::OpenOptions, os::unix::fs::OpenOptionsExt};

// 从块引擎取得位置编码、对齐判定和统一错误类型。
use super::super::*;

// 打洞时保留文件长度，使回收中间或尾部的组都不会改变其他槽位的寻址方式。
const PUNCH_HOLE_FLAGS: i32 = libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE;

// 一个簇对应一个数据文件，多个组按固定跨度共用其中的不同区间。
pub struct Cluster {
    // 普通句柄带同步写标志，负责空间管理、强制缓冲读写和未对齐请求。
    pub normal_fd: File,
    // 对齐请求优先走这个句柄，禁用直接读写时它也以同步模式打开。
    pub direct_fd: File,
}

// 单文件层只按位置操作字节，槽位分配与引用关系由上层分配器维护。
impl Cluster {
    // 先按创建策略打开普通句柄，再为同一路径建立独立的第二个读写句柄。
    pub fn open(path: &Path, create: bool, support_direct_io: bool) -> Result<Self> {
        // 第一次打开负责文件是否需要新建，已有文件的内容和长度保留。
        let normal_fd = OpenOptions::new()
            .read(true)
            .write(true)
            // 恢复时若未允许创建，缺失的簇文件会在这里导致打开失败。
            .create(create)
            // 普通路径要求写入按同步语义完成，未对齐写也沿用这一设置。
            .custom_flags(libc::O_SYNC)
            .open(path)
            // 将失败路径和系统错误一起交给文件表构造方，停止打开后续簇。
            .map_err(|err| Error::IoError(format!("open {path:?} failed: {err:?}")))?;

        // 第二次打开沿用已经存在的文件，不再请求创建。
        let direct_fd = OpenOptions::new()
            .read(true)
            .write(true)
            // 目录探测结果决定打开标志，具体请求的对齐检查留到读写时进行。
            .custom_flags(if support_direct_io {
                // 允许直接读写时绕过页缓存，该标志本身不提供同步持久化保证。
                libc::O_DIRECT
            } else {
                // 对识别出的 ZFS 使用同步普通读写，调用方仍可按原接口选择句柄。
                libc::O_SYNC
            })
            .open(path)
            // 第二次打开失败就返回错误并释放首个句柄，不会删除第一次创建的文件。
            .map_err(|err| Error::IoError(format!("open {path:?} failed: {err:?}")))?;

        // 集齐两种句柄后才把它们的所有权交给簇文件表。
        Ok(Self {
            normal_fd,
            direct_fd,
        })
    }

    // 对整个组预留或回收空间，调用方根据返回结果更新分配器中的组状态。
    /// Allocate or deallocate space for a group using fallocate.
    ///
    /// Uses normal_fd (with O_SYNC) to ensure metadata is persisted to disk.
    /// Since both normal_fd and direct_fd refer to the same inode, space allocation
    /// affects both file descriptors equally.
    pub fn fallocate(&self, group_id: GroupId, punch_hole: bool) -> Result<()> {
        // 同步调用期间借用普通句柄，内核返回后再判定组操作是否成功。
        let res = unsafe {
            // 一次操作覆盖同一簇文件中的连续区间，无需逐个槽位申请空间。
            libc::fallocate(
                self.normal_fd.as_raw_fd(),
                // 回收时打洞并保留长度，分配时模式为零，必要时文件会增长到组末尾。
                if punch_hole { PUNCH_HOLE_FLAGS } else { 0 },
                // 组号乘以每组字节数得到起点，簇号只参与选文件。
                group_id.offset().into(),
                // 每组有 256 个槽位，操作长度随该组的槽位容量变化。
                group_id.size().into(),
            )
        };
        // 系统调用以负一报告失败，此处没有读写循环对中断的重试。
        if res == -1 {
            // 保留失败的描述符和系统错误，分配器据此收到失败结果。
            Err(Error::IoError(format!(
                "fallocate {} error: {:?}",
                self.normal_fd.as_raw_fd(),
                std::io::Error::last_os_error()
            )))
        } else {
            // 空间操作成功后返回上层，后台预分配还需要登记组元数据。
            Ok(())
        }
    }

    // 从一个槽位的指定字节处填满目标切片，跨槽拆分由 Chunk 完成。
    pub fn pread(
        &self,
        pos: Position,
        mut buf: &mut [u8],
        offset: u32,
        use_normal_fd: bool,
    ) -> Result<()> {
        // 首次同时检查目标地址、长度和槽内偏移是否按 4096 字节对齐。
        let aligned = is_aligned_io(buf, offset);
        // 把调用方的槽内偏移加到槽位基址上，后续按文件绝对位置续读。
        let mut offset = pos.offset() + offset;
        // 每轮只读尚未填充的后缀，空切片直接成功。
        while !buf.is_empty() {
            // 仅在未强制普通读、初始条件满足且剩余长度仍对齐时选第二个句柄。
            let fd = if !use_normal_fd && aligned && is_aligned_len(buf.len() as u32) {
                // 借用簇中为对齐请求准备的句柄，读完后仍可供其他请求使用。
                &self.direct_fd
            } else {
                // 短读若留下不对齐的尾段，改用普通句柄继续填充。
                &self.normal_fd
            };

            // 按本轮起点读取，返回值只表示这一次实际填入的字节数。
            match fd.read_at(buf, offset.into()) {
                // 尚有目标空间却读到文件尾，按读取不完整报错，避免原地空转。
                Ok(0) => return Err(Error::IoError(format!("read {fd:?} return 0"))),
                Ok(n) => {
                    // 保留已读前缀，只把未填区域交给下一轮。
                    buf = &mut buf[n..];
                    // 文件起点和缓冲区同步前进，短读时不会跳过未读数据。
                    offset += n;
                }
                // 中断时保持当前位置重试，其他错误直接返回，已填入的前缀仍在缓冲区中。
                Err(e) => Self::handle_error(e)?,
            }
        }
        // 只有整个切片都已填满才向调用方报告成功。
        Ok(())
    }

    // 在单个槽位内连续写完借用的数据，部分写入后的错误不会回滚文件内容。
    pub fn pwrite(
        &self,
        pos: Position,
        mut buf: &[u8],
        offset: u32,
        use_normal_fd: bool,
    ) -> Result<()> {
        // 记录源地址、总长度和槽内起点是否全部满足直接写的对齐要求。
        let aligned = is_aligned_io(buf, offset);
        // 将相对槽位的写入起点换算为簇文件内的字节位置。
        let mut offset = pos.offset() + offset;
        // 逐次消耗待写切片，空输入无需发起系统调用。
        while !buf.is_empty() {
            // 调用方可强制普通写，否则初始对齐且本轮剩余长度对齐才走第二个句柄。
            let fd = if !use_normal_fd && aligned && is_aligned_len(buf.len() as u32) {
                // 对齐写复用打开时选定的直接或同步句柄。
                &self.direct_fd
            } else {
                // 初始未对齐或短写打破对齐时，通过普通句柄写剩余数据。
                &self.normal_fd
            };

            // 从指定文件位置写入，其他请求的文件游标变化不影响本轮起点。
            match fd.write_at(buf, offset.into()) {
                // 非空输入写入零字节无法推进，立即报错以免无限重试。
                Ok(0) => return Err(Error::IoError(format!("write {fd:?} return 0"))),
                Ok(n) => {
                    // 只丢弃内核确认写入的前缀，短写余量留待下一轮。
                    buf = &buf[n..];
                    // 按实际写入量推进文件位置，避免下一轮覆盖刚写入的数据。
                    offset += n as u64;
                }
                // 只有中断会原位重试，其他错误阻止上层把本次写入当作完整成功。
                Err(e) => Self::handle_error(e)?,
            }
        }
        // 返回成功表示本段已全部写完，块元数据由调用方另行更新。
        Ok(())
    }

    // 把补零段、用户数据和可选尾部填充按顺序写入，避免先拼成一块连续内存。
    /// Write all buffers consecutively, advancing across vectors on short writes.
    pub(crate) fn pwritev(
        &self,
        pos: Position,
        bufs: &mut [IoSlice<'_>],
        offset: u32,
        use_normal_fd: bool,
    ) -> Result<()> {
        // 把一次同步系统调用交给循环驱动，闭包只借用当前批次和选中的文件。
        self.pwritev_with(pos, bufs, offset, use_normal_fd, |fd, bufs, offset| {
            // SAFETY: IoSlice is ABI-compatible with libc::iovec on Unix. Its
            // borrowed buffers remain live for the duration of this call, and
            // pwritev only reads them. The write loop bounds the vector count.
            // 借用的切片在系统调用返回前保持有效，内核按描述符顺序读取数据。
            let written = unsafe {
                // 按本批向量数和文件绝对偏移提交，返回量按字节计而非向量个数。
                libc::pwritev(
                    fd.as_raw_fd(),
                    bufs.as_ptr().cast(),
                    bufs.len() as libc::c_int,
                    offset as libc::off_t,
                )
            };
            // 负值表示系统调用失败，必须在转换为无符号长度前分流。
            if written < 0 {
                // 立即读取系统错误，让外层循环区分中断和不可继续的错误。
                Err(std::io::Error::last_os_error())
            } else {
                // 零和正数都交给循环处理，由它判断是否有进展以及跨过了哪些段。
                Ok(written as usize)
            }
        })
    }

    // 原地整理向量并反复调用同步写函数，直到所有非空段耗尽或发生错误。
    fn pwritev_with(
        &self,
        pos: Position,
        bufs: &mut [IoSlice<'_>],
        offset: u32,
        use_normal_fd: bool,
        // 每次调用接收本批只读视图，返回实际写入字节数，闭包可以跨轮保留状态。
        mut write: impl FnMut(&File, &[IoSlice<'_>], u64) -> std::io::Result<usize>,
    ) -> Result<()> {
        // POSIX guarantees at least 16 vectors per call. Current callers use at
        // most three, so they fit in one call without any temporary allocation.
        // 每批最多提交 16 段，超出的部分在前面的字节写完后继续提交。
        const MAX_VECTORS: usize = 16;
        // Empty slices need not have aligned pointers. Some Direct I/O paths
        // check even zero-length vectors, so remove all empty segments while
        // preserving the order of the data, without allocating another array.
        // 计数同时指向下一个非空段应放入的位置。
        let mut nonempty = 0;
        // 从左向右扫描原数组，使压到前面的有效段仍保持原始写入次序。
        for index in 0..bufs.len() {
            // 跳过零长段，避免其地址参与直接写的对齐检查。
            if !bufs[index].is_empty() {
                // 仅交换切片描述符，把有效段移到已整理前缀的末尾。
                bufs.swap(nonempty, index);
                // 扩展有效前缀，下一段不会覆盖本次保留的数据。
                nonempty += 1;
            }
        }
        // 后续只处理有效前缀，全为空时写循环自然跳过。
        let mut bufs = &mut bufs[..nonempty];
        // 先扩展到 64 位再相加，得到第一段在簇文件中的绝对字节偏移。
        let mut offset = u64::from(pos.offset()) + u64::from(offset);
        // 跨批次保留未写完的切片视图，短写可以停在任意一段中间。
        while !bufs.is_empty() {
            // 从剩余向量头部截取本批，后面的段不参与本轮对齐判断。
            let batch = &bufs[..bufs.len().min(MAX_VECTORS)];
            // A short write may leave an unaligned pointer, length or offset.
            // Check all remaining buffers again before choosing Direct I/O.
            // 每次重查当前文件偏移和批中每段的地址与长度，短写可能改变首段起点。
            let aligned = offset % ALIGN_SIZE.0 == 0 && batch.iter().all(|buf| is_aligned_buf(buf));
            // 直接写要求整批通过检查，同时服从调用方强制使用普通句柄的选择。
            let fd = if !use_normal_fd && aligned {
                // 满足条件时整批共用第二个句柄，无需逐段切换。
                &self.direct_fd
            } else {
                // 任一段不满足条件就用普通句柄提交整批，下一轮再重新判定。
                &self.normal_fd
            };

            // 同步取得本批实际写入量后才能修改切片视图和文件位置。
            match write(fd, batch, offset) {
                // 空段已经剔除，写入零字节说明没有进展，按错误结束。
                Ok(0) => return Err(Error::IoError(format!("writev {fd:?} return 0"))),
                Ok(n) => {
                    // 跳过已写完的整段，若停在段内则把首段缩到尚未写入的后缀。
                    IoSlice::advance_slices(&mut bufs, n);
                    // 按同一字节数移动文件起点，使下一批紧接已写数据。
                    offset += n as u64;
                }
                // 中断时不推进任何切片，其他错误直接上报且不撤销先前批次的写入。
                Err(e) => Self::handle_error(e)?,
            }
        }
        // 所有有效段均已消耗，安全追加路径此后才更新长度和校验信息。
        Ok(())
    }

    // 为三种读写循环统一判定是否可以保持当前进度重试。
    fn handle_error(e: std::io::Error) -> Result<()> {
        // 只有系统调用被中断时允许再次尝试同一段。
        if e.kind() == std::io::ErrorKind::Interrupted {
            // 这里的成功只让外层循环继续，尚未完成的字节仍需读写。
            Ok(())
        } else {
            // 其他错误带上系统诊断转成引擎的输入输出错误，由调用点直接传播。
            Err(Error::IoError(format!("io error: {e:?}")))
        }
    }

    // 为清理脏块标记执行文件系统级同步，调用者用返回结果决定能否开始删除标记。
    /// Call syncfs to sync all filesystem data and metadata.
    ///
    /// Uses normal_fd since syncfs operates on the filesystem level, not on
    /// the specific file descriptor. Any file descriptor from the same filesystem
    /// would work, but normal_fd is chosen for consistency with fallocate.
    pub fn syncfs(&self) -> Result<()> {
        // 普通句柄只用于定位所在文件系统，同步范围也覆盖其他簇文件。
        let res = unsafe { libc::syncfs(self.normal_fd.as_raw_fd()) };
        // 同步失败时向元数据层返回错误，本轮不会进入脏标记删除阶段。
        if res == -1 {
            // 读取本次同步的系统错误并封装为引擎输入输出错误。
            Err(Error::with_errno("syncfs error"))
        } else {
            // 同步成功后，元数据层还需按此前划定的代次范围清理脏标记。
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vectored_test_cluster() -> (tempfile::TempDir, Cluster) {
        let dir = tempfile::tempdir().unwrap();
        let support_direct_io = FsType::check(&dir).support_direct_io();
        let cluster = Cluster::open(&dir.path().join("vectored"), true, support_direct_io).unwrap();
        (dir, cluster)
    }

    #[test]
    fn test_cluster_pwritev_data_and_offsets() {
        let (_dir, cluster) = vectored_test_cluster();
        let pos = Position::new(GroupId::new(CHUNK_SIZE_SMALL, 0, 1), 2);
        let mut data = create_aligned_vec(ALIGN_SIZE);
        data.fill(0x5a);
        let mut zeros = create_aligned_vec(ALIGN_SIZE);
        zeros.fill(0);

        for use_normal_fd in [false, true] {
            let mut bufs = [
                IoSlice::new(&[]),
                IoSlice::new(&data),
                IoSlice::new(&[]),
                IoSlice::new(&zeros),
                IoSlice::new(&[]),
            ];
            cluster
                .pwritev(pos, &mut bufs, 4096, use_normal_fd)
                .unwrap();
            let mut actual = vec![0; 8192];
            cluster
                .normal_fd
                .read_exact_at(&mut actual, u64::from(pos.offset()) + 4096)
                .unwrap();
            assert_eq!(&actual[..4096], &data[..]);
            assert_eq!(&actual[4096..], &zeros[..]);

            let mut bufs = [IoSlice::new(b"abc"), IoSlice::new(b"defgh")];
            cluster.pwritev(pos, &mut bufs, 3, use_normal_fd).unwrap();
            let mut actual = [0; 8];
            cluster
                .normal_fd
                .read_exact_at(&mut actual, u64::from(pos.offset()) + 3)
                .unwrap();
            assert_eq!(&actual, b"abcdefgh");
        }
    }

    #[test]
    fn test_cluster_pwritev_omits_unaligned_empty_vectors() {
        let (_dir, cluster) = vectored_test_cluster();
        let mut data = create_aligned_vec(ALIGN_SIZE * 2);
        data.fill(1);
        let empty = &data[1..1];
        assert!(!is_aligned_buf(empty));

        for use_normal_fd in [false, true] {
            let mut bufs = [
                IoSlice::new(empty),
                IoSlice::new(&data[..4096]),
                IoSlice::new(empty),
                IoSlice::new(empty),
                IoSlice::new(&data[4096..]),
                IoSlice::new(empty),
            ];
            let mut calls = 0;
            cluster
                .pwritev_with(
                    Position::from(0),
                    &mut bufs,
                    0,
                    use_normal_fd,
                    |fd, bufs, offset| {
                        let expected_fd = if use_normal_fd {
                            &cluster.normal_fd
                        } else {
                            &cluster.direct_fd
                        };
                        assert_eq!(fd.as_raw_fd(), expected_fd.as_raw_fd());
                        assert_eq!(offset, 0);
                        assert_eq!(bufs.len(), 2);
                        assert!(bufs
                            .iter()
                            .all(|buf| !buf.is_empty() && is_aligned_buf(buf)));
                        assert_eq!(bufs[0].as_ptr(), data.as_ptr());
                        assert_eq!(bufs[1].as_ptr(), data[4096..].as_ptr());
                        calls += 1;
                        Ok(8192)
                    },
                )
                .unwrap();
            assert_eq!(calls, 1);
        }
    }

    #[test]
    fn test_cluster_pwritev_short_writes_and_interrupts() {
        let (_dir, cluster) = vectored_test_cluster();
        let mut bufs = [
            IoSlice::new(&[]),
            IoSlice::new(b"abc"),
            IoSlice::new(&[]),
            IoSlice::new(b"defg"),
            IoSlice::new(b"hi"),
            IoSlice::new(&[]),
        ];
        let pos = Position::new(GroupId::new(CHUNK_SIZE_SMALL, 0, 1), 2);
        let start = u64::from(pos.offset()) + 31;
        let mut calls = 0;
        let mut written = Vec::new();
        cluster
            .pwritev_with(pos, &mut bufs, 31, false, |fd, bufs, offset| {
                assert!(bufs.iter().all(|buf| !buf.is_empty()));
                assert_eq!(fd.as_raw_fd(), cluster.normal_fd.as_raw_fd());
                assert_eq!(offset, start + written.len() as u64);
                calls += 1;
                let n = match calls {
                    1 => return Err(std::io::Error::from_raw_os_error(libc::EINTR)),
                    2 => 2,
                    3 => 4,
                    4 => 3,
                    _ => panic!("unexpected write"),
                };
                written.extend(bufs.iter().flat_map(|buf| buf.iter().copied()).take(n));
                Ok(n)
            })
            .unwrap();
        assert_eq!(calls, 4);
        assert_eq!(written, b"abcdefghi");
    }

    #[test]
    fn test_cluster_pwritev_rechecks_alignment_after_short_write() {
        let (_dir, cluster) = vectored_test_cluster();
        let mut data = create_aligned_vec(ALIGN_SIZE * 3);
        data.fill(1);
        let mut bufs = [IoSlice::new(&data[..4096]), IoSlice::new(&data[4096..])];
        let mut calls = 0;
        cluster
            .pwritev_with(
                Position::from(0),
                &mut bufs,
                0,
                false,
                |fd, bufs, offset| {
                    calls += 1;
                    let (expected_fd, expected_offset, n) = match calls {
                        1 => (&cluster.direct_fd, 0, 4097),
                        2 => (&cluster.normal_fd, 4097, 4095),
                        3 => (&cluster.direct_fd, 8192, 4096),
                        _ => panic!("unexpected write"),
                    };
                    assert_eq!(fd.as_raw_fd(), expected_fd.as_raw_fd());
                    assert_eq!(offset, expected_offset);
                    assert_eq!(
                        bufs.iter().map(|buf| buf.len()).sum::<usize>(),
                        12288 - offset as usize
                    );
                    Ok(n)
                },
            )
            .unwrap();
        assert_eq!(calls, 3);
    }

    #[test]
    fn test_cluster_pwritev_checks_each_vector_and_forced_normal_fd() {
        let (_dir, cluster) = vectored_test_cluster();
        let mut data = create_aligned_vec(ALIGN_SIZE * 2);
        data.fill(1);
        // The first two cases have an aligned total length but an unaligned
        // second buffer address or individual buffer lengths.
        for (first, second, offset, use_normal_fd) in [
            (&data[..4096], &data[1..4097], 0, false),
            (&data[..4095], &data[4095..4096], 0, false),
            (&data[..4096], &data[4096..], 1, false),
            (&data[..4096], &data[4096..], 0, true),
        ] {
            let mut bufs = [IoSlice::new(first), IoSlice::new(second)];
            cluster
                .pwritev_with(
                    Position::from(0),
                    &mut bufs,
                    offset,
                    use_normal_fd,
                    |fd, bufs, _| {
                        assert_eq!(fd.as_raw_fd(), cluster.normal_fd.as_raw_fd());
                        Ok(bufs.iter().map(|buf| buf.len()).sum())
                    },
                )
                .unwrap();
        }
    }

    #[test]
    fn test_cluster_pwritev_empty_and_failed_writes() {
        let (_dir, cluster) = vectored_test_cluster();
        let mut empty = [IoSlice::new(&[]), IoSlice::new(&[])];
        cluster
            .pwritev_with(Position::from(0), &mut empty, 0, false, |_, _, _| {
                panic!("empty write must not issue a syscall")
            })
            .unwrap();

        for result in [Ok(0), Err(std::io::Error::from_raw_os_error(libc::EIO))] {
            let mut result = Some(result);
            let mut bufs = [IoSlice::new(b"abc")];
            let error = cluster
                .pwritev_with(Position::from(0), &mut bufs, 0, false, |_, _, _| {
                    result.take().expect("failed write must not be retried")
                })
                .unwrap_err();
            assert!(matches!(error, Error::IoError(_)));
        }
    }

    #[test]
    fn test_cluster_pwritev_batches_many_vectors() {
        let (_dir, cluster) = vectored_test_cluster();
        let mut bufs = [IoSlice::new(b"x"); 19];
        let mut calls = 0;
        cluster
            .pwritev_with(Position::from(0), &mut bufs, 0, false, |_, bufs, offset| {
                let (expected_offset, expected_len) = if calls == 0 { (0, 16) } else { (16, 3) };
                assert_eq!(offset, expected_offset);
                assert_eq!(bufs.len(), expected_len);
                calls += 1;
                Ok(bufs.len())
            })
            .unwrap();
        assert_eq!(calls, 2);
    }

    #[test]
    fn test_cluster_open() {
        let dir = tempfile::tempdir().unwrap();
        let support_direct_io = FsType::check(&dir).support_direct_io();

        for chunk_size in [CHUNK_SIZE_NORMAL, CHUNK_SIZE_SMALL, CHUNK_SIZE_LARGE] {
            let file_path = dir.path().join(format!("test.cluster.{}", chunk_size));
            assert!(Cluster::open(&file_path, false, support_direct_io).is_err());

            let cluster = Cluster::open(&file_path, true, support_direct_io).unwrap();
            let meta = cluster.normal_fd.metadata().unwrap();
            assert_eq!(meta.len(), 0);

            let cluster = Cluster::open(&file_path, false, support_direct_io).unwrap();
            let group_id = GroupId::new(chunk_size, 0, 0);

            let mut buf = [0u8; 5];
            let pos = Position::new(group_id, 0);
            assert!(cluster.pread(pos, &mut buf, 0, false).is_err());

            cluster.fallocate(group_id, false).unwrap();
            let meta = cluster.normal_fd.metadata().unwrap();
            assert_eq!(meta.len(), group_id.size());

            let bytes = "hello world!".as_bytes();
            assert!(cluster.pwrite(pos, bytes, 0, false).is_ok());

            assert!(cluster.pread(pos, &mut buf, 0, false).is_ok());
            assert_eq!(&buf, &bytes[0..buf.len()]);

            cluster.fallocate(group_id, true).unwrap();
            let meta = cluster.normal_fd.metadata().unwrap();
            assert_eq!(meta.len(), group_id.size());
        }

        assert!(Cluster::open(Path::new("/dev/null"), false, support_direct_io).is_err());

        let cluster = Cluster {
            normal_fd: File::open("/dev/null").unwrap(),
            direct_fd: File::open("/dev/null").unwrap(),
        };
        assert!(cluster.fallocate(GroupId::default(), false).is_err());
        assert!(cluster.fallocate(GroupId::default(), true).is_err());
        assert!(cluster.pwrite(Position::from(0), &[1], 0, false).is_err());

        // O_PATH owns a valid descriptor but rejects both syncfs and pread.
        let path_fd = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_PATH)
            .open(dir.path())
            .unwrap();
        let cluster = Cluster {
            normal_fd: path_fd.try_clone().unwrap(),
            direct_fd: path_fd,
        };
        assert!(cluster.syncfs().is_err());
        let mut buf = [0u8; 32];
        assert!(cluster
            .pread(Position::from(0), &mut buf, 0, false)
            .is_err());

        assert!(Cluster::handle_error(std::io::Error::from_raw_os_error(libc::EINTR)).is_ok());
    }
}
