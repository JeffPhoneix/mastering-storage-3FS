use super::super::*;

use derse::{Deserialize, Deserializer, Serialize, Serializer};

// 一个 64 位值标识一个物理槽，分配器按完整位置跟踪引用和所有者。
#[derive(Copy, Clone, Eq, PartialEq, Hash, PartialOrd, Ord)]
#[repr(C)]
pub struct Position(pub u64);

// 在组键与物理位置之间转换，并计算所选文件内的读写起点。
impl Position {
    // 位置最低八位容纳组内下标，紧邻其上的 24 位是组号。
    const SHIFT: u32 = 8;

    // 24bit chunk size + 8bit cluster + 24bit group + 8bit zero
    // 编码借用槽容量的低八位存文件号，标准档和按 4 KiB 对齐的精确档都满足这八位为零的前提。
    pub const fn new(group_id: GroupId, index: u8) -> Self {
        // 以 64 位掩码清除组键原来的文件号，同时保留容量和组号。
        const CLEAN: u64 = !((GroupId::COUNT - 1) as u64);
        // 把文件号移到第 32 至 39 位，最低字节写实际槽号，整组反查前缀省略这个字节。
        Self(group_id.inner() & CLEAN | index as u64 | (group_id.cluster() as u64) << 32)
    }

    // 反向构造组位图的键，让同组所有位置都更新同一条记录。
    pub fn group_id(&self) -> GroupId {
        // 槽号与文件号各占一字节，可共用同一掩码。
        const MARKS: u64 = (GroupId::COUNT - 1) as u64;
        // 同时抹掉槽号和借用容量字节保存的文件号。
        const CLEAN: u64 = !(MARKS | MARKS << 32);
        // 将文件号放回低八位，恢复组键的原始布局。
        GroupId::from(self.0 & CLEAN | self.cluster() as u64)
    }

    // 反查分配器和增减已用字节数都按整槽容量计算，末段未写满的部分也计入。
    pub fn chunk_size(&self) -> Size {
        // 右移跳过文件号及低半部，再补回对齐产生的八个零位。
        Size::new(self.0 >> 40 << 8)
    }

    // 为文件读写选出对应容量目录下的文件。
    pub fn cluster(&self) -> u8 {
        // 移到低位后只取一个字节，排除上方的容量信息。
        (self.0 >> 32) as u8
    }

    // 还原该位置在当前文件中所属的组序号。
    pub fn group(&self) -> u32 {
        // 低半部去掉槽号后只剩组号，文件号已在截断时移除。
        (self.0 as u32) >> Self::SHIFT
    }

    // 取得占用或释放操作应修改的组内位图下标。
    pub fn index(&self) -> u8 {
        // 最低字节直接对应从零开始的槽位编号。
        self.0 as u8
    }

    // 返回槽起点距文件头的字节数，多段读写先扣除前面各段的容量，文件层只加本段内的偏移。
    pub fn offset(&self) -> Size {
        // 低 32 位等于组号乘 256 加槽号，先扩宽再与槽容量相乘。
        self.chunk_size() * self.0 as u32 as u64
    }

    // 用全零位置表示无需文件槽位的内联布局。
    pub fn null() -> Self {
        // 全零编码没有物理容量，遍历块的物理位置时会跳过它。
        Self(0)
    }

    // 首位置为零表示内联，附加段出现零位置则会被布局校验拒绝。
    pub fn is_null(&self) -> bool {
        // 检查整个编码，文件起点处的有效首槽仍有非零容量。
        self.0 == 0
    }
}

// Position 的默认值指向 512 KiB 档首槽，ChunkMeta 的默认构造另行指定位置，两者都不是内联标记。
impl Default for Position {
    // 按正常组键布局构造默认值。
    fn default() -> Self {
        Position::new(GroupId::default(), 0)
    }
}

// 支持从已经解出字节序的整数恢复位置。
impl From<u64> for Position {
    // 调用方提供完整位置编码，构造时不检查文件是否存在。
    fn from(value: u64) -> Self {
        // 原样保留所有位，包括内联布局的全零标记。
        Self(value)
    }
}

// 让位置反查键可以直接使用整数的大端字节表示。
impl std::ops::Deref for Position {
    // 按完整的 64 位位置值提供整数方法。
    type Target = u64;

    // 将位置借给需要读取底层整数的调用方。
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

// 调试信息展开四个字段，便于从位置反查具体文件与槽。
impl std::fmt::Debug for Position {
    // 复用位置解码方法输出字段，保留格式化器返回的错误。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Position {{ chunk_size: {}, cluster: {}, group: {}, index: {} }}",
            self.chunk_size(),
            self.cluster(),
            self.group(),
            self.index(),
        )
    }
}

// 块元数据中每个位置都沿用单个整数的序列化格式。
impl Serialize for Position {
    // 把当前位置写入调用方正在构造的记录。
    fn serialize_to<T: Serializer>(&self, serializer: &mut T) -> derse::Result<()> {
        // 直接委托给 u64 编码器，写入失败原样向上传递。
        self.0.serialize_to(serializer)
    }
}

// 从块元数据的输入游标恢复一个独立的位置值。
impl<'a> Deserialize<'a> for Position {
    // 与写入端一致，只按一个整数消费输入。
    fn deserialize_from<T: Deserializer<'a>>(buf: &mut T) -> derse::Result<Self> {
        // 整数解码失败直接返回错误，解码成功后仍需由上层检查布局中的容量、对齐和重复位置。
        Ok(Self(u64::deserialize_from(buf)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_group_id_and_position() {
        let group_id = GroupId::new(64 * Size::KB, 23, 233);
        assert_eq!(group_id.chunk_size(), 64 * Size::KB);
        assert_eq!(group_id.cluster(), 23);
        assert_eq!(group_id.group(), 233);
        assert_eq!(
            format!("{:?}", group_id),
            "GroupId { chunk_size: 64KiB, cluster: 23, group: 233 }"
        );

        let position = Position::new(group_id, 223);
        assert_eq!(position.chunk_size(), 64 * Size::KB);
        assert_eq!(position.cluster(), 23);
        assert_eq!(position.group(), 233);
        assert_eq!(position.index(), 223);
        assert_eq!(position.group_id(), group_id);
        assert_eq!(position.to_be_bytes().len(), 8);
        assert_eq!(
            format!("{:?}", position),
            "Position { chunk_size: 64KiB, cluster: 23, group: 233, index: 223 }"
        );

        assert!(Position::null().is_null());
    }
}
