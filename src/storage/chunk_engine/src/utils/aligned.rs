// 引擎用 Size 表示字节数，分配器的 Layout 则要求机器字长的大小和对齐值。
use super::super::Size;
use std::alloc::Layout;

// 簇文件选择直接读写时，地址、长度和相对偏移都按 4096 字节检查。
pub const ALIGN_SIZE: Size = Size::new(4096);

// 元组字段独占整块分配，内部的静态生命周期标注不会阻止 Drop 回收内存。
pub struct AlignedBuffer(&'static mut [u8]);

// 构造和释放共用同一对齐常量，切片长度保留实际分配大小。
impl AlignedBuffer {
    // 请求长度以字节计，返回的可见长度包含向上补齐的部分。
    pub fn new(size: usize) -> Self {
        Self(unsafe {
            // 先把零提升为一再向上取整，空请求也会分配一个对齐单元。
            let size = std::cmp::max(size, 1).next_multiple_of(ALIGN_SIZE.into());
            // 跳过布局校验，调用路径需保证取整不溢出且大小符合 Layout 限制。
            let layout = Layout::from_size_align_unchecked(size, ALIGN_SIZE.into());
            // 全局分配器返回未初始化内存，分配失败可能返回空指针。
            let ptr = std::alloc::alloc(layout);
            // 构造可写切片要求指针非空且字节已初始化，这里未检查分配结果，也未在构造切片前初始化。
            std::slice::from_raw_parts_mut(ptr, size)
        })
    }
}

// 缓冲区负责配对释放，借用切片的读写者不接管分配。
impl Drop for AlignedBuffer {
    // 析构时从原切片恢复分配信息，无需调用方传回请求大小。
    fn drop(&mut self) {
        unsafe {
            // 用实际长度重建布局，按请求长度释放可能与分配时的布局不符。
            let layout = Layout::from_size_align_unchecked(self.0.len(), ALIGN_SIZE.into());
            // 将原始首地址连同匹配的布局交还全局分配器。
            std::alloc::dealloc(self.0.as_mut_ptr(), layout);
        }
    }
}

// 共享借用允许按字节切片访问缓冲区。
impl std::ops::Deref for AlignedBuffer {
    // 解引用目标只暴露字节序列，不提供调整分配大小的操作。
    type Target = [u8];

    // 返回值的借用期受缓冲区限制，避免把内部静态引用直接交给外部。
    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        self.0
    }
}

// 独占借用让文件读取接口可以直接写入对齐内存。
impl std::ops::DerefMut for AlignedBuffer {
    // 重新借用整段可写切片，修改内容不会改变析构使用的长度。
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.0
    }
}

// Chunk 的线程暂存区和全局补零区都按字节申请，补零区由调用方另行填零。
pub fn create_aligned_vec(size: Size) -> AlignedBuffer {
    AlignedBuffer::new(size.into())
}

// 向量写会先剔除空段，短写后还要逐段复查本批剩余切片的首地址和长度。
#[allow(clippy::manual_is_multiple_of)]
pub fn is_aligned_buf(data: &[u8]) -> bool {
    // 首地址和字节数都必须是对齐粒度的整数倍，空切片也要检查指针。
    data.as_ptr() as u64 % ALIGN_SIZE.0 == 0 && data.len() as u64 % ALIGN_SIZE.0 == 0
}

// 单段读写用它检查槽内起点和每轮剩余字节数，短读写留下的非对齐尾段走普通句柄。
#[allow(clippy::manual_is_multiple_of)]
pub fn is_aligned_len(len: u32) -> bool {
    // 零的余数也为零，因此该条件不保证请求有数据。
    len % ALIGN_SIZE.0 as u32 == 0
}

// 单段读写在加上槽位基址前检查一次，初始不对齐时后续各轮都走普通句柄。
pub fn is_aligned_io(data: &[u8], offset: u32) -> bool {
    // 三项都通过仍可强制使用普通句柄，另一个句柄是否带 O_DIRECT 取决于 Cluster::open。
    is_aligned_buf(data) && is_aligned_len(offset)
}
