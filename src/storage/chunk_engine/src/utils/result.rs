// 引擎内部保留具体失败原因，更新桥接入口再按变体填入状态码并返回空指针。
#[derive(Debug, PartialEq, Clone)]
pub enum Error {
    // 文件读写或同步失败，更新时还需结合来源字段区分读旧数据与写入。
    IoError(String),
    // 元数据数据库操作失败，更新桥接层将其映射为元数据写入错误。
    RocksDBError(String),
    // 元数据结构或归属不符合预期，更新时按元数据获取失败上报。
    MetaError(String),
    // 参数不符合接口约束，更新桥接层返回参数错误码 3。
    InvalidArg(String),
    // 编解码失败保留类型和操作上下文，更新时与元数据获取错误共用状态码。
    SerializationError(String),
    // 传入内容或旧数据校验不符，更新统一返回 4080 并另记来源。
    ChecksumMismatch(String),
    // 请求链版本低于块记录的链版本，拒绝沿过期链继续更新。
    ChainVersionMismatch(String),
    // 非同步更新的预期标签不匹配且未满足缺块可创建的例外。
    ChunkETagMismatch(String),
    // 非同步请求要求块不存在，实际已找到旧块。
    ChunkAlreadyExists,
    // 主、次访问时间戳只要有一项超过请求上限就拒绝条件更新。
    ChunkAccessTimestampMismatch(String),
    // 非同步请求显式指定的正更新版本已不高于提交版本。
    ChunkCommittedUpdate(String),
    // 指定更新版本超过提交版本加一，说明中间仍缺更新。
    ChunkMissingUpdate(String),
    // 回填扫描可在观察到停止请求后用此错误提前收尾。
    Interrupted(String),
    // 当前没有可用位置，分配器可先等待在途分配或尝试扩组。
    NoSpace,
}

// Machine-readable origin for checksum mismatches returned by an update.  The
// numeric values are part of the internal Rust/CXX bridge contract; the public
// storage status remains ChecksumMismatch (4080) for both origins.
// 校验来源按固定单字节数值传给 C++，供存储服务判断是否需要下线磁盘。
#[repr(u8)]
#[derive(Debug, Default, PartialEq, Eq, Clone, Copy)]
pub enum ChecksumMismatchSource {
    // 更新开始先重置为未知，避免复用请求时沿用上次的来源。
    #[default]
    Unknown = 0,
    // 写入方提供的数据校验失败，不能据此认定磁盘中的旧数据损坏。
    IncomingWrite = 1,
    // 更新时读出的旧数据校验失败，服务端可据此下线该磁盘上的存储目标。
    StoredDataRead = 2,
}

// Origin of an I/O error raised while servicing an update.  Update operations
// are write-oriented by default; the read variant identifies failures while
// preserving old data for copy-on-write or truncate.
// 更新期间的文件错误单独记录方向，供 C++ 修正通用写失败状态。
#[repr(u8)]
#[derive(Debug, Default, PartialEq, Eq, Clone, Copy)]
pub enum UpdateIoErrorSource {
    // 未给出有效读写方向时使用未知值。
    #[default]
    Unknown = 0,
    // 引擎开始更新时主动设置写方向，普通写失败沿用该值。
    Write = 1,
    // 读取旧内容失败时覆盖默认值，使桥接调用方改报块读取失败。
    StoredDataRead = 2,
}

// Coarse error category exported through the Rust/CXX bridge for APIs whose
// legacy contract otherwise contains only a formatted error string.
// 只需粗分类的桥接接口同时输出此字节和错误文本，数值不等于存储状态码。
#[repr(u8)]
#[derive(Debug, Default, PartialEq, Eq, Clone, Copy)]
pub enum ErrorKind {
    // 未命中专门分类时保留通用类别，具体原因仍可查看文本。
    #[default]
    Other = 0,
    // 归并文件操作失败，不细分具体系统调用。
    Io = 1,
    // 标明错误来自数据库操作，区别于普通文件错误。
    RocksDB = 2,
    // 单列校验失败，传入数据与旧数据的区别由来源枚举表达。
    ChecksumMismatch = 3,
}

// 引擎各层用同一错误类型传播失败，成功载荷由具体操作决定。
pub type Result<T> = std::result::Result<T, Error>;

// 集中构造带上下文的诊断信息并提取跨语言可识别的类别。
impl Error {
    // 借用错误取分类，桥接层随后仍可格式化原始错误。
    pub fn kind(&self) -> ErrorKind {
        // 只按变体匹配，不解析可能随上下文变化的错误字符串。
        match self {
            // 文件错误即使带有块标识也归入同一类。
            Self::IoError(_) => ErrorKind::Io,
            // 数据库错误保留专门分类，便于调用方区分失败来源。
            Self::RocksDBError(_) => ErrorKind::RocksDB,
            // 校验错误无需从描述中提取关键字即可识别。
            Self::ChecksumMismatch(_) => ErrorKind::ChecksumMismatch,
            // 其余错误共用兜底值，不能仅据此还原具体变体。
            _ => ErrorKind::Other,
        }
    }

    // 供同步文件系统等只返回失败标志的调用补充系统错误。
    pub fn with_errno(msg: &str) -> Self {
        // 读取当前线程最近一次系统错误，调用方应在失败后及时捕获。
        Self::IoError(format!("{}: {:?}", msg, std::io::Error::last_os_error()))
    }

    // 将块读取器返回的系统错误与本次操作及块标识关联。
    pub fn chunk_io_error(chunk_id: &[u8], msg: &str, e: std::io::Error) -> Self {
        // 保留调用处传入的错误，不再读取可能已经变化的系统错误号。
        Self::IoError(format!(
            "chunk {} {}: {:?}",
            hex::encode_upper(chunk_id),
            msg,
            e.to_string()
        ))
    }

    // 为反序列化失败记录目标类型、读取位置和有限长度的原始内容。
    pub fn deserialize_err(
        type_name: &str,
        context: &str,
        bytes: &[u8],
        err: derse::Error,
    ) -> Self {
        // 以输入字节数限制诊断内容，恰好 64 字节仍完整显示。
        let bytes_display = if bytes.len() <= 64 {
            // 短输入全部转成大写十六进制，任意二进制键都能展示。
            hex::encode_upper(bytes)
        // 较长输入只展示前缀，避免将整条记录展开到错误文本。
        } else {
            // 省略号后保留原始总字节数，便于判断记录长度是否异常。
            format!(
                "{}... ({} bytes total)",
                hex::encode_upper(&bytes[..64]),
                bytes.len()
            )
        };
        // 将解码器原因和字节摘要合并为可经桥接层输出的错误。
        Self::SerializationError(format!(
            "failed to deserialize {} in {}: {}. bytes={}",
            type_name, context, err, bytes_display
        ))
    }

    // 编码失败时还没有完整输出，用目标类型和写入场景定位失败。
    pub fn serialize_err(type_name: &str, context: &str, err: derse::Error) -> Self {
        // 保留底层编码器的说明，调用方无需再拼接类型信息。
        Self::SerializationError(format!(
            "failed to serialize {} in {}: {}",
            type_name, context, err
        ))
    }
}

// 允许通用错误接口接收引擎错误。
impl std::error::Error for Error {}

// 桥接层调用字符串转换时沿用调试表示。
impl std::fmt::Display for Error {
    // 将变体名和携带的上下文一起写入调用方的格式化器。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // 直接返回格式化结果，输出失败由上层接收。
        std::fmt::Debug::fmt(self, f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_error_kind() {
        assert_eq!(Error::IoError("io".into()).kind(), ErrorKind::Io);
        assert_eq!(
            Error::RocksDBError("rocksdb".into()).kind(),
            ErrorKind::RocksDB
        );
        assert_eq!(
            Error::ChecksumMismatch("checksum".into()).kind(),
            ErrorKind::ChecksumMismatch
        );
        assert_eq!(Error::InvalidArg("arg".into()).kind(), ErrorKind::Other);
    }

    #[test]
    fn test_error_display() {
        let error = Error::InvalidArg("invalid pos".into());
        assert_eq!(error.to_string(), r#"InvalidArg("invalid pos")"#);

        let _ = Error::with_errno("dummy error");
        let _ = Error::chunk_io_error(
            b"chunk1",
            "read failed",
            std::io::Error::other("disk error"),
        );
    }
}
