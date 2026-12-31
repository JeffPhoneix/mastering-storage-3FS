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
        // 裸指针转切片要求地址非空且整段字节已初始化，这里没有显式检查或清零。
        Self(unsafe {
            // 先把零提升为一再向上取整，空请求也会分配一个对齐单元。
            let size = std::cmp::max(size, 1).next_multiple_of(ALIGN_SIZE.into());
            // 跳过布局校验，调用路径需保证取整不溢出且大小符合 Layout 限制。
            let layout = Layout::from_size_align_unchecked(size, ALIGN_SIZE.into());
            // 全局分配器返回未初始化内存，分配失败可能返回空指针。
            let ptr = std::alloc::alloc(layout);
            // 切片覆盖补齐后的整段空间，业务有效长度仍需调用方另行记录。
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

// 把引擎的字节计量转换为分配接口所需的 usize。
pub fn create_aligned_vec(size: Size) -> AlignedBuffer {
    AlignedBuffer::new(size.into())
}

// 按当前子切片检查对齐，切掉非整页前缀可能改变首地址对齐性。
#[allow(clippy::manual_is_multiple_of)]
pub fn is_aligned_buf(data: &[u8]) -> bool {
    // 首地址和字节数都必须是对齐粒度的整数倍，空切片也要检查指针。
    data.as_ptr() as u64 % ALIGN_SIZE.0 == 0 && data.len() as u64 % ALIGN_SIZE.0 == 0
}

// 长度和块内偏移共用这个以字节为单位的倍数检查。
#[allow(clippy::manual_is_multiple_of)]
pub fn is_aligned_len(len: u32) -> bool {
    // 零的余数也为零，因此该条件不保证请求有数据。
    len % ALIGN_SIZE.0 as u32 == 0
}

// 簇文件的单段读写先用此结果筛选可走直接文件描述符的请求。
pub fn is_aligned_io(data: &[u8], offset: u32) -> bool {
    // 地址和长度通过后再检查相对偏移，调用方仍可强制使用普通文件描述符。
    is_aligned_buf(data) && is_aligned_len(offset)
}
