// 保留 Unix 路径的原始字节，供文件系统查询接口使用以零结尾的字符串。
use std::{ffi::CString, os::unix::ffi::OsStrExt, path::Path};

// 按目录所在文件系统分类，供整套簇文件决定是否尝试直接读写。
#[derive(Debug, PartialEq, Clone, Copy)]
pub enum FsType {
    // 匹配 EXT4 魔数的目录使用默认直接读写策略。
    EXT4,
    // 识别出 NFS 时仍允许尝试直接打开，最终结果取决于打开调用。
    NFS,
    // XFS 沿用对齐请求使用直接句柄的策略。
    XFS,
    // 只有明确识别为 ZFS 时才把第二个句柄改为同步普通读写。
    ZFS,
    // 探测失败和未识别的魔数共用此值，均保留直接打开尝试。
    OTHER,
}

// 先按路径识别类型，再将类型映射为引擎的打开策略。
impl FsType {
    // 查询簇目录所属的文件系统，系统查询失败也返回一个可用于选取标志的分类。
    pub fn check(path: impl AsRef<Path>) -> Self {
        // 直接转换路径字节以兼容非 UTF-8 文件名，内含零字节会在查询前触发 unwrap 的 panic。
        let path_cstr = CString::new(path.as_ref().as_os_str().as_bytes()).unwrap();
        // 为内核返回的文件系统统计信息准备清零的输出结构。
        let mut stat: libc::statfs = unsafe { std::mem::zeroed() };
        // 调用期间保持路径字符串存活，由系统将类型等信息写入输出结构。
        let result = unsafe { libc::statfs(path_cstr.as_ptr(), &mut stat) };
        // 返回值非零时不能使用输出结构中的类型字段。
        if result != 0 {
            // 查询错误归为未知类型，后续仍会尝试打开文件。
            Self::OTHER
        } else {
            // 查询成功后只按文件系统魔数分类，不对具体文件做直接读写试验。
            match stat.f_type {
                // 命中 EXT4 对应的魔数，归入本模块的 EXT4 类别。
                libc::EXT4_SUPER_MAGIC => Self::EXT4,
                // 网络文件系统命中 NFS 魔数时保留单独分类。
                libc::NFS_SUPER_MAGIC => Self::NFS,
                // 识别 XFS 后交由统一的直接读写策略判断。
                libc::XFS_SUPER_MAGIC => Self::XFS,
                // 按 OpenZFS 定义的魔数识别需要避开直接打开的目录。
                0x2FC12FC1 => Self::ZFS, // https://github.com/openzfs/zfs/blob/33174af15112ed5c53299da2d28e763b0163f428/include/sys/fs/zfs.h#L1339
                // 其余魔数统一归入未知类型，不因分类表未收录而拒绝目录。
                _ => Self::OTHER,
            }
        }
    }

    // 返回是否给第二个句柄请求直接读写标志，实际打开仍可能失败。
    pub fn support_direct_io(&self) -> bool {
        // 仅排除已识别的 ZFS，未知类型若直接打开失败也不会自动改用同步标志重开。
        !matches!(self, FsType::ZFS)
    }
}
