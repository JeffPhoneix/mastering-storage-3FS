use std::hash::BuildHasher;
use std::sync::LazyLock;

// All allocators and handles in the process must use the same seed.
// Fingerprints are never persisted and are rebuilt on engine recovery.
// 进程内首次使用时初始化共享散列状态，让分配器与缓存句柄对同一块算出相同指纹。
static HASHER: LazyLock<foldhash::quality::RandomState> = LazyLock::new(Default::default);

/// 32-bit in-memory fingerprint of a full engine chunk ID, including its target prefix.
/// This is a probabilistic ownership check, not a persistent ID or allocation
/// generation. Startup recovery separately checks full IDs for conflicting
/// mappings of independent uncommitted positions.
// 用三十二位指纹快速检查位置归属，恢复时仍需完整块标识排查冲突，指纹相等不能排除碰撞。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct ChunkOwner(u32);

// 统一缓存命中、分配和恢复路径的归属标记算法。
impl ChunkOwner {
    // 调用方传入带目标前缀的完整引擎键，避免不同目标的同名块总是共用标记。
    pub fn from_chunk_id(chunk_id: &[u8]) -> Self {
        // 只截取散列低三十二位，缓存命中时指纹不符会被引擎判为元数据错误。
        Self(HASHER.hash_one(chunk_id) as u32)
    }
}
