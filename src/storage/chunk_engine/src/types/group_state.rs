use super::super::*;
use std::num::NonZeroU64;

// 每个机器字记录连续 64 个槽位，最低位对应这一段的首槽。
type Item = u64;
// 四个字共覆盖 256 个槽，数组本身就是组位图的持久化内容。
type Bits = [Item; 4];

// 分配器在对应容量的互斥锁内修改活动组位图，元数据合并回调另行构造本地副本。
#[derive(Debug, PartialEq, Copy, Clone)]
pub struct GroupState {
    // 内存中置位的槽不可再分配，包括尚未提交的新槽和仍被旧读者持有的已删除槽。
    bits: Bits,
    // 缓存所有置位的总数，便于分配和回收后立即判断组是否要换集合。
    count: u32,
}

// 单槽操作同步维护计数，整组装载和批量合并则从最终位图重算。
impl GroupState {
    // 组值固定占 32 字节，内存中额外维护的计数不写入组值。
    const TOTAL_BYTES: usize = std::mem::size_of::<Bits>();
    // 满组判定和恢复时的容量统计都以这 256 个槽为基数。
    pub const TOTAL_BITS: usize = 8 * Self::TOTAL_BYTES;
    // 用每字 64 位在组内下标和字内偏移之间换算。
    pub const ITEM_BITS: u8 = 8 * std::mem::size_of::<Item>() as u8;
    // 按存储宽度算出初始化空组和满组所需的字数。
    pub const LEN: usize = Self::TOTAL_BYTES / std::mem::size_of::<Item>();

    // 从 RocksDB 的完整组值恢复占用状态，供启动扫描和完整合并使用。
    pub fn from(value: &[u8]) -> Result<Self> {
        // 先准备独立的位图存储，返回值无需继续借用数据库缓冲区。
        let mut out = Self::empty();
        // 只接受恰好一张位图的字节数，过短或带有多余内容都拒绝装载。
        if value.len() != Self::TOTAL_BYTES {
            // 加载分配器时向上传递 MetaError，完整合并回调则返回 None，不会把坏值当作空组。
            return Err(Error::MetaError(format!(
                "group state load bytes {} != {}",
                value.len(),
                Self::TOTAL_BYTES
            )));
        }
        // 按原生内存布局复制全部位图字节，不做逐字节序转换。
        out.as_mut_bytes().copy_from_slice(value);
        // 逐字统计置位数并求和，恢复没有随位图存储的计数。
        out.count = out.bits.iter().map(|b| b.count_ones()).sum();
        // 此时空组、满组和活动组的判断都可直接使用缓存计数。
        Ok(out)
    }

    // 构造可从首槽开始分配的空组，也用作完整合并缺少旧值时的起点。
    pub const fn empty() -> Self {
        Self {
            // 全零只表示没有槽被占用，已预分配的空组也使用这张位图。
            bits: [0; Self::LEN],
            // 空组的占用数与全零位图一致。
            count: 0,
        }
    }

    // 分配器只保存满组的标识，首次释放其中的槽时先重建这张满位图。
    pub fn full() -> Self {
        Self {
            // 每个字的所有位均置一，随后只需清除要释放的那一位。
            bits: [!0; Self::LEN],
            // 从整组容量开始计数，使首次释放后正好剩下 255 个占用槽。
            count: Self::TOTAL_BITS as u32,
        }
    }

    // 判断组能否从活动或冻结集合退回空组池。
    pub fn is_empty(&self) -> bool {
        // 最后一个占用位清除后才允许整组复用。
        self.count == 0
    }

    // 判断活动组是否应退出可分配集合。
    pub fn is_full(&self) -> bool {
        // 占用数达到位图容量时已没有可供下次申请的槽。
        self.count == Self::TOTAL_BITS as u32
    }

    // 取组内最小空闲下标，ChunkAllocator 在同一把分配器锁内用它构造位置并登记待提交引用。
    pub fn allocate(&mut self) -> Option<u8> {
        // 按字序从低到高扫描，字序号用于把局部位号还原为组内下标。
        for (i, v) in self.bits.iter_mut().enumerate() {
            // 取反后只有空位为一，结果非零才存在可用的字内下标。
            if let Some(mark) = NonZeroU64::new(!*v) {
                // 尾零数定位最低的空位，非零前提保证结果小于 64。
                let idx = mark.trailing_zeros();
                // 在返回槽号之前先置位，后一次分配就会跳过该槽。
                *v |= 1 << idx;
                // 只为刚从空闲变为占用的这一位增加计数。
                self.count += 1;
                // 将字起点加上字内下标，得到可直接编码进 Position 的零到 255 号槽。
                return Some(i as u8 * Self::ITEM_BITS + idx as u8);
            } else {
                // 当前字全满，跳到下一段 64 个槽继续查找。
                continue;
            }
        }
        // 满组返回 None，ChunkAllocator 直接解包分配结果，因此取走最后一槽后就要移出活动集合。
        None
    }

    // 恢复时用组容量减去已占用数，累计尚可分配的槽数。
    pub fn count(&self) -> u32 {
        // 返回缓存的槽位数，换算字节时还需乘以该组的槽容量。
        self.count
    }

    // 恢复候选独占的位置时，若查不到反向映射却发现该位置已置位，元数据层会报归属冲突。
    pub fn check(&self, index: u8) -> bool {
        // 整除得到所在字，八位下标只会落在四个字之一。
        let x = index / Self::ITEM_BITS;
        // 余数定位该字内从低位开始的位号。
        let y = index % Self::ITEM_BITS;
        // 只检查目标位是否置一，不能由此判断该位置属于哪个块。
        self.bits[x as usize] & (1 << y) != 0
    }

    // 释放一个确实已占用的槽，由分配器决定是否还需回收整组。
    pub fn deallocate(&mut self, index: u8) -> Result<()> {
        // 根据槽号选择要修改的位图字。
        let x = index / Self::ITEM_BITS;
        // 取字内位号用于检查和清除同一个槽。
        let y = index % Self::ITEM_BITS;
        // 独占借用目标字，其他三个字无需改写。
        let mark = &mut self.bits[x as usize];
        // 先确认目标位为一，避免异或把重复释放的槽重新占上。
        if *mark & (1 << y) != 0 {
            // 压缩中的冻结组清位后若仍有占用，须等压缩任务结束才重新参与分配。
            *mark ^= 1 << y;
            // 同步扣减占用数，供调用方检查是否已释放最后一个槽。
            self.count -= 1;
            // 位图和计数均已更新，调用方可以迁移组状态。
            Ok(())
        // 目标位原本为空时保留原计数和位图。
        } else {
            // 重复释放返回 MetaError，ChunkAllocator 直接解包会触发 panic，不会重试。
            Err(Error::MetaError(format!(
                "group state deallocate fail: index {index}"
            )))
        }
    }

    // 把按顺序折叠后的组增量应用到已有位图，得到完整合并的结果。
    pub fn update(&mut self, merge_bits: &MergeState) {
        // Same order as the historical per-position loop: apply every acquire,
        // then every release. The masks are word-aligned with `bits`.
        // 每轮处理相同下标的三个字，使占用和释放掩码对准同一段槽位。
        for (index, item) in self.bits.iter_mut().enumerate() {
            // 先并入占用位再清除释放位，同一槽同时出现时以释放为准。
            *item = (*item | merge_bits.acquire[index]) & !merge_bits.release[index];
        }
        // 重复占用或释放未必改变位数，因此按最终各字的置位数重算占用总数。
        self.count = self.bits.iter().map(|b| b.count_ones()).sum();
    }

    // 向元数据写入路径借出固定长度的组值。
    pub fn as_bytes(&self) -> &[u8; Self::TOTAL_BYTES] {
        // 只把等长的位图数组视作字节数组，排除计数字段和结构体填充。
        unsafe { std::mem::transmute(&self.bits) }
    }

    // 提供覆盖整张位图的可写视图，写完后调用方需要重新统计占用数。
    pub fn as_mut_bytes(&mut self) -> &mut [u8; Self::TOTAL_BYTES] {
        // 沿用原数组的独占借用并保持字节总长，写入直接改变各个占用位。
        unsafe { std::mem::transmute(&mut self.bits) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_group_bits_normal() {
        use rand::seq::SliceRandom;

        let mut group_state = GroupState::empty();
        assert_eq!(group_state.count(), 0);

        for i in 0..=255 {
            assert_eq!(i, group_state.allocate().unwrap());
        }
        assert!(group_state.allocate().is_none());
        assert_eq!(group_state.count(), 256);

        let mut vec = (0..=255).collect::<Vec<u8>>();
        vec.shuffle(&mut rand::rng());
        for i in vec {
            group_state.deallocate(i).unwrap();
            group_state.deallocate(i).unwrap_err();

            let j = group_state.allocate().unwrap();
            group_state.deallocate(j).unwrap();
            group_state.deallocate(j).unwrap_err();
        }
        assert_eq!(group_state.count(), 0);

        group_state.allocate().unwrap();
        group_state.allocate().unwrap();
        group_state.deallocate(0).unwrap();
        assert!(group_state.check(1));

        let bytes = group_state.as_bytes();
        let another_state = GroupState::from(bytes).unwrap();
        assert_eq!(another_state, group_state);

        assert!(GroupState::from(&bytes[1..]).is_err());
    }
}
