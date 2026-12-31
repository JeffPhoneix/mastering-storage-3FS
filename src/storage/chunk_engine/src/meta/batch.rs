// 从块引擎的重导出取得底层写批次、元数据键和哈希表类型。
use super::super::*;

// 一次提交同时携带位置映射、位图操作和按命名空间汇总的空间变化。
/// One metadata batch: the RocksDB `WriteBatch` plus deferred per-namespace
/// used-size deltas.
///
/// Callers build the batch through this type, so `add_used_size` never has to be
/// paired with a manual flush. `finish()` is the only way to obtain the inner
/// `WriteBatch`, which makes a forgotten flush a compile error. `len()` and
/// `size_in_bytes()` flush the pending deltas before reading so the batch
/// metrics always describe the submitted batch.
pub(crate) struct MetaBatch {
    // 按追加顺序保存 RocksDB 操作，尚未汇总完的用量变化暂存在旁边的表中。
    inner: WriteBatch,
    // 键是自有的块 ID 前缀，值是尚未写入批次的有符号字节净增量。
    used_size: FastHashMap<Vec<u8>, i64>,
}

// 统一初始化两部分状态，空批次没有待结算的命名空间。
impl Default for MetaBatch {
    // 构造批次无需借用数据库，准备阶段可以独立完成。
    fn default() -> Self {
        Self {
            // 先分配原生批次，后续映射和位图操作直接追加到这里。
            inner: RocksDB::new_write_batch(),
            // 每批独立累计，避免把前一次提交的空间变化带到下一批。
            used_size: FastHashMap::default(),
        }
    }
}

// 组批期间独占修改批次，最终由提交方接管原生写操作。
impl MetaBatch {
    // 为一次新增、迁移、删除或批量提交创建空批次。
    pub(crate) fn new() -> Self {
        Self::default()
    }

    // 位置分配按容量加字节，释放按容量减字节，命名空间取块 ID 的指定长度前缀。
    /// Folds one used-size delta into its namespace. A namespace emits at most
    /// one merge operand when the batch is finished; a namespace whose deltas
    /// cancel out writes no operand at all.
    pub(crate) fn add_used_size(&mut self, namespace: &[u8], diff: i64) {
        // Look up before allocating so repeated positions in one namespace do
        // not allocate a key per position on the write path.
        // 用借来的前缀查已有项，同一命名空间的多个位置共用一个累加器。
        if let Some(delta) = self.used_size.get_mut(namespace) {
            // 把本次变化计入净额，等容量换位的正负增量可在这里抵消。
            *delta += diff;
            // 命中后直接结束，避免下面的插入覆盖先前累计值。
            return;
        }
        // 首次出现才复制前缀，使批次不依赖调用方块 ID 的生命周期。
        self.used_size.insert(namespace.to_vec(), diff);
    }

    // 把块元数据或位置到块 ID 的映射写入待提交批次。
    pub(crate) fn put<K: AsRef<[u8]>, V: AsRef<[u8]>>(&mut self, key: K, value: V) {
        // 原生批次保存键值字节，调用方返回后可复用序列化缓冲区。
        self.inner.put(key, value);
    }

    // 登记要移除的键，释放位置时可与位图变化一起提交。
    pub(crate) fn delete<K: AsRef<[u8]>>(&mut self, key: K) {
        // 这里只追加删除记录，不查询该键当前是否存在。
        self.inner.delete(key);
    }

    // 为组位图等记录追加合并操作数，保留同键操作的先后顺序。
    pub(crate) fn merge<K: AsRef<[u8]>, V: AsRef<[u8]>>(&mut self, key: K, value: V) {
        // 合并规则由开库时注册的 MetaMergeOp 提供，此处无需先读旧位图。
        self.inner.merge(key, value);
    }

    // 仅借出原生批次给不改变用量的操作，调用方仍须通过外层批次结算增量。
    /// Escape hatch for raw operations that can never touch used size
    /// (writing-chunk WAL, access timestamps, dirty markers, persist prepare).
    pub(crate) fn as_write_batch_mut(&mut self) -> &mut WriteBatch {
        // 可变借用结束后，外层继续持有原生批次和未结算的用量表。
        &mut self.inner
    }

    // 统计即将提交的操作数，一个块可能产生多个键操作。
    pub(crate) fn len(&mut self) -> usize {
        // 先追加尚未计入的用量合并记录，避免提交指标漏算。
        self.flush_used_size();
        // 返回原生批次的记录数，已经抵消的用量变化不占记录。
        self.inner.len()
    }

    // 按原生批次编码后的字节数上报写入规模。
    pub(crate) fn size_in_bytes(&mut self) -> usize {
        // 允许先取字节数再取条数，排空过的增量表不会重复贡献记录。
        self.flush_used_size();
        // 该大小描述写批次本身，不包含后续刷表和压实的写入量。
        self.inner.size_in_bytes()
    }

    // 消费组批对象并交出原生批次，真正写库仍由 MetaStore::write 发起。
    /// Flushes pending used-size deltas and returns the RocksDB batch. This is
    /// the only way to obtain the inner batch, so a batch cannot be written
    /// without its used-size operands.
    pub(crate) fn finish(mut self) -> WriteBatch {
        // 即使调用方没有采集批次指标，也要补齐最后一轮空间变化。
        self.flush_used_size();
        // 转移批次所有权，混合提交还可继续追加待持久化的写入中块记录。
        self.inner
    }

    // 把自上次结算以来每个命名空间的净额编码为至多一条合并记录。
    fn flush_used_size(&mut self) {
        // 逐项移出前缀和净额，遍历后再调用统计或结束接口不会重放这些变化。
        for (namespace, diff) in self.used_size.drain() {
            // 净额为零时省略用量键操作，已登记的位置映射和位图操作仍保留。
            if diff != 0 {
                // 用独立的用量键累加净额，避免直接覆盖其他批次已记入的容量。
                self.inner
                    // 按 MetaMergeOp 读取的八字节小端有符号格式编码，负数表示释放。
                    .merge(MetaKey::used_size_key(&namespace), diff.to_le_bytes());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coalesces_same_namespace_into_one_operand() {
        let mut batch = MetaBatch::new();
        batch.add_used_size(b"load", 64);
        batch.add_used_size(b"load", 64);
        batch.add_used_size(b"load", -64);
        assert_eq!(batch.len(), 1);
        // len() already flushed the deltas; finish() must not duplicate them.
        assert_eq!(batch.finish().len(), 1);
    }

    #[test]
    fn keeps_namespaces_separate_and_skips_zero_sums() {
        let mut batch = MetaBatch::new();
        batch.add_used_size(b"aaaa", 64);
        batch.add_used_size(b"bbbb", 64);
        batch.add_used_size(b"aaaa", -64);
        assert_eq!(batch.len(), 1);
        assert_eq!(batch.finish().len(), 1);
    }

    #[test]
    fn raw_operations_are_preserved() {
        let mut batch = MetaBatch::new();
        batch.put(MetaKey::used_size_key(b"x"), 0i64.to_le_bytes());
        batch.delete(MetaKey::used_size_key(b"y"));
        assert_eq!(batch.len(), 2);
    }
}
