use crate::{Bytes, Chunk, ChunkArc, ChunkMeta, FastDashMap, FastHashMap};
use std::sync::Arc;

// 写入表独立持有一份块引用，原写句柄退出后仍能保留待处理的数据。
pub struct WritingHolder {
    // 克隆块会逐位置增加引用，阻止未提交槽位被重新分配。
    pub chunk: Chunk,
    // 置位后允许后续持久化替换此项，也允许按前缀清理已中止的写入。
    pub abort: bool,
    // 恢复提交时据此区分删除旧映射与发布新版本。
    pub is_remove: bool,
}

// 外层按键前缀并发分组，内层以完整块 ID 区分同一前缀下的写入。
pub type WritingList = FastDashMap<Bytes, FastHashMap<Bytes, WritingHolder>>;

// 引擎把候选版本交给调用方，句柄析构时依据操作结果收尾。
pub struct WritingChunk {
    // 保存完整键用于校验归属和定位写入表项。
    pub chunk_id: Bytes,
    // 候选块可先修改提交标志，表中副本仍保留原元数据。
    pub chunk: Chunk,
    // 共享引擎的写入表，确保句柄释放时仍能访问对应分组。
    pub list: Arc<WritingList>,
    // 以字节计的分组前缀长度，构造方须保证不超过键长。
    pub prefix_len: u32,
    // 删除请求提交时清理原映射，不把候选块插入缓存。
    pub is_remove: bool,
    // 初始为假，提交或显式丢弃成功后才允许析构移除表项。
    pub commit_succ: bool,
}

// 将候选版本的元数据状态与写入表的清理条件分开维护。
impl WritingChunk {
    // 在持久化或提交前检查请求键是否与物理位置持有者相符。
    pub(crate) fn validate_owner(&self) -> crate::Result<()> {
        // 这里只比较从完整键得到的所有者指纹，指纹相同不能证明键唯一。
        if crate::ChunkOwner::from_chunk_id(&self.chunk_id) != self.chunk.owner() {
            // 归属冲突时返回元数据错误，附上首位置和键便于定位。
            return Err(crate::Error::MetaError(format!(
                "writing chunk owner mismatch at {:?}: key {}, owner {:?}",
                self.chunk.meta().pos,
                hex::encode_upper(&self.chunk_id),
                self.chunk.owner(),
            )));
        }
        Ok(())
    }

    // 借用候选元数据，供批处理核对写入记录和构造数据库操作。
    pub fn meta(&self) -> &ChunkMeta {
        self.chunk.meta()
    }

    // 准备提交用的元数据副本，此时数据库写入仍可能失败。
    pub fn set_committed(&mut self) {
        // 仅清除块内的未提交标记，不改变析构时的清理策略。
        self.chunk.set_committed();
    }

    // 通知析构路径本次写入记录已可撤销。
    pub fn commit_succ(&mut self) {
        // 成功标志也用于已从数据库删除待写记录的丢弃操作。
        self.commit_succ = true;
    }
}

// 无论正常返回还是错误提前退出，都由句柄统一更新写入表。
impl Drop for WritingChunk {
    // 持有前缀分片的可变访问权期间完成查找与更新，避免中途被替换。
    fn drop(&mut self) {
        // 用创建句柄时保存的字节数还原分组键。
        let prefix = &self.chunk_id[..self.prefix_len as usize];
        // 分组不存在时无需创建空表，已有分组的守卫在分支结束时释放。
        if let Some(mut map) = self.list.get_mut(prefix) {
            // 只有调用方明确标记成功才撤掉表内的独立引用。
            if self.commit_succ {
                // 移除完整键对应的持有者，其他读者仍可继续引用同一位置。
                map.remove(&self.chunk_id);
            // 失败时只标记已经登记的同键记录，尚未登记则无须补建。
            } else if let Some(holder) = map.get_mut(&self.chunk_id) {
                // 保留块及其位置引用，后续可重新提交、替换或清理。
                holder.abort = true;
            }
        }
    }
}

// 提交路径从借用的写句柄构造独立的共享块快照。
impl From<&WritingChunk> for ChunkArc {
    // 转换不消耗写句柄，数据库操作结束后仍由它标记成功或执行中止。
    fn from(chunk: &WritingChunk) -> Self {
        // 先克隆块以取得各位置引用，再用同一个 Arc 供缓存和返回值共享。
        Arc::new(chunk.chunk.clone())
    }
}

// 调试输出聚焦于候选块，避免递归打印整个共享写入表。
impl std::fmt::Debug for WritingChunk {
    // 将完整键、候选元数据和删除意图交给格式化器。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // 借用字段输出诊断信息，不额外克隆物理位置引用。
        f.debug_struct("WritingChunk")
            .field("chunk_id", &self.chunk_id)
            .field("chunk", &self.chunk)
            .field("is_remove", &self.is_remove)
            .finish()
    }
}
