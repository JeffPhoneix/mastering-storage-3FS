// 从引擎作用域取得按字节计量的 Size 和默认块容量。
use super::super::*;

// 整个整数作为组键参与哈希和排序，同一容量下先按文件内组号、再按文件号排序。
#[derive(Copy, Clone, Eq, PartialEq, Hash, PartialOrd, Ord)]
pub struct GroupId(pub u64);

// 为尚未指定容量和文件的组游标提供起点。
impl Default for GroupId {
    // 构造默认容量对应的第一个组键。
    fn default() -> Self {
        // 文件号和组号均从零开始，高半部仍带有 512 KiB 的容量。
        GroupId::new(CHUNK_SIZE_NORMAL, 0, 0)
    }
}

// 组键同时决定使用哪档分配器、哪个文件以及文件内哪段空间。
impl GroupId {
    // 32bit chunk size + 24bit group + 8bit cluster
    // 低八位留给文件号，组号从第八位开始编码。
    const SHIFT: u32 = 8;
    // 每组有 256 个槽位，恰好覆盖一个字节能表示的全部下标。
    pub const COUNT: u32 = (1 << Self::SHIFT);

    // 把槽位字节数、文件号和文件内组号拼成元数据中的组标识。
    pub const fn new(chunk_size: Size, cluster: u8, group: u32) -> Self {
        // 组号在 32 位内左移，只保留低 24 位，调用方须保证容量和组号都能装入各自字段。
        Self(chunk_size.0 << 32 | (group << Self::SHIFT | cluster as u32) as u64)
    }

    // 读取组中每个物理槽位的容量。
    pub const fn chunk_size(&self) -> Size {
        // 移除低半部的组号和文件号，剩余值直接按字节解释。
        Size::new(self.0 >> 32)
    }

    // 取得 Clusters 用来索引文件数组的编号。
    pub const fn cluster(&self) -> u8 {
        // 截取最低字节即可选出同一容量目录下的文件。
        self.0 as u8
    }

    // 取出所选文件内部的组序号。
    pub const fn group(&self) -> u32 {
        // 先截掉容量，再移除文件号，避免把不同文件算进组序号。
        (self.0 as u32) >> Self::SHIFT
    }

    // 整组预分配或打洞时，以该组首槽的字节偏移为起点。
    pub fn offset(&self) -> Size {
        // 先在 32 位内取反再扩宽，掩码只保留第 8 至 31 位。
        const MARKS: u64 = !(GroupId::COUNT - 1) as u64;
        // 保留的组号已左移八位，等于组号乘 256，再乘槽容量即得文件偏移。
        self.chunk_size() * (self.0 & MARKS)
    }

    // 计算一次整组空间操作覆盖的字节数。
    pub fn size(&self) -> Size {
        // 即使只有部分槽位被占用，整组跨度仍按全部 256 个槽计算。
        self.chunk_size() * GroupId::COUNT as u64
    }

    // 分组分配器保留当前键交给本次请求，用返回值推进后续分配游标。
    pub fn plus_one(&self) -> Self {
        // 按编码加一会先切换文件，文件号从 255 回绕时才进到下一组。
        Self(self.0 + 1)
    }

    // 恢复时原地推进扫描游标，用于枚举元数据键之间缺失的组。
    pub fn next(&mut self) {
        // 按原始键序逐个前进，也要越过刚读取的已有组。
        self.0 += 1
    }

    // 给位置编码提供完整组键，便于重新安排文件号所在的字节。
    pub const fn inner(&self) -> u64 {
        // 保留全部字段，低八位仍是文件号。
        self.0
    }
}

// 允许从已经排好各字段的整数恢复组键。
impl From<u64> for GroupId {
    // 接收原始位模式，容量范围由调用方保证。
    fn from(value: u64) -> Self {
        // 直接封装可保留零号文件和零号组。
        Self(value)
    }
}

// 将组标识交给只接受原始整数的接口。
impl From<GroupId> for u64 {
    // 按值取出组键，无需重新拼接三个字段。
    fn from(val: GroupId) -> Self {
        // 返回的数值仍按组键布局编码。
        val.0
    }
}

// 允许元数据键构造代码直接调用整数的字节序转换方法。
impl std::ops::Deref for GroupId {
    // 解引用看到的是全部 64 位组键。
    type Target = u64;

    // 从现有标识借用整数，避免产生独立的可变副本。
    fn deref(&self) -> &Self::Target {
        // 借用范围受组标识本身的生命周期限制。
        &self.0
    }
}

// 调试输出按容量、文件号和组号展开，便于对照分配器中的组。
impl std::fmt::Debug for GroupId {
    // 沿用组键的字段提取方法格式化，写入错误交给格式化调用方。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "GroupId {{ chunk_size: {}, cluster: {}, group: {} }}",
            self.chunk_size(),
            self.cluster(),
            self.group(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_group_id_next() {
        let mut group_id = GroupId::default();

        for _ in 0..1000 {
            for i in 0..=255 {
                let next = group_id.plus_one();
                if i == 255 {
                    assert_eq!(group_id.chunk_size(), next.chunk_size());
                    assert_eq!(0, next.cluster());
                    assert_eq!(group_id.group() + 1, next.group());
                } else {
                    assert_eq!(group_id.chunk_size(), next.chunk_size());
                    assert_eq!(group_id.cluster() + 1, next.cluster());
                    assert_eq!(group_id.group(), next.group());
                }
                group_id = next;
            }
        }

        let value = u64::from(group_id);
        assert_eq!(value, group_id.0);
    }
}
