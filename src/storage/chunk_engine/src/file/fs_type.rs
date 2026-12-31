// 保留 Unix 路径的原始字节，供文件系统查询接口使用以零结尾的字符串。
use std::{ffi::CString, os::unix::ffi::OsStrExt, path::Path};

// 按目录所在文件系统分类，供整套簇文件决定是否尝试直接读写。
#[derive(Debug, PartialEq, Clone, Copy)]
pub enum FsType {
    // 仅凭 EXT4 魔数归类，不检查挂载选项。
    EXT4,
    // NFS 也会请求 O_DIRECT，是否接受由实际打开结果决定。
    NFS,
    // XFS 沿用对齐请求使用直接句柄的策略。
    XFS,
    // 只有明确识别为 ZFS 时才把第二个句柄改为同步普通读写。
    ZFS,
    // 探测失败和未识别的魔数共用此值，均保留直接打开尝试。
    OTHER,
}

impl FsType {
    // 查询簇目录所属的文件系统，系统查询失败也返回一个可用于选取标志的分类。
    pub fn check(path: impl AsRef<Path>) -> Self {
        // 直接转换路径字节以兼容非 UTF-8 文件名，内含零字节会在查询前触发 unwrap 的 panic。
        let path_cstr = CString::new(path.as_ref().as_os_str().as_bytes()).unwrap();
        // statfs 通过输出参数返回目录所在文件系统的信息。
        let mut stat: libc::statfs = unsafe { std::mem::zeroed() };
        let result = unsafe { libc::statfs(path_cstr.as_ptr(), &mut stat) };
        // 查询失败时忽略输出结构和错误码，仍按未知类型尝试打开簇文件。
        if result != 0 {
            Self::OTHER
        } else {
            // 查询成功后只按文件系统魔数分类，不对具体文件做直接读写试验。
            match stat.f_type {
                libc::EXT4_SUPER_MAGIC => Self::EXT4,
                libc::NFS_SUPER_MAGIC => Self::NFS,
                libc::XFS_SUPER_MAGIC => Self::XFS,
                // 按 OpenZFS 定义的魔数识别需要避开直接打开的目录。
                0x2FC12FC1 => Self::ZFS, // https://github.com/openzfs/zfs/blob/33174af15112ed5c53299da2d28e763b0163f428/include/sys/fs/zfs.h#L1339
                _ => Self::OTHER,
            }
        }
    }

    // 只为已识别的 ZFS 选择 O_SYNC，其余类型都请求 O_DIRECT。
    pub fn support_direct_io(&self) -> bool {
        // Cluster::open 若因 O_DIRECT 打开失败，会直接返回错误，不再改用 O_SYNC 重试。
        !matches!(self, FsType::ZFS)
    }
}
