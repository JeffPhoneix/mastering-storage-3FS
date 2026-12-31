// 通过切片解引用统一内联数组和堆容器的访问方式。
use std::ops::{Deref, DerefMut};
// 分片校验值超过三个时使用可预留增长空间的 ThinVec。
use thin_vec::ThinVec;

// 堆策略必须能接收切片、向量或迭代器，并支持按值取回元素。
/// Heap storage used when an InlineVec exceeds its inline capacity.
///
/// Boxed slices keep an exact-size allocation, while ThinVec retains spare
/// capacity for amortized append growth. Neither policy changes the wire format.
pub trait InlineVecHeap<T>:
    // 克隆外层容器时也要能复制已转到堆上的内容。
    Clone
    // 两种堆策略都需允许原地修改有效元素。
    + DerefMut<Target = [T]>
    // 支持消费调用方已有的向量来建立堆存储。
    + From<Vec<T>>
    // 从任意生命周期的借用切片构造自有存储。
    + for<'a> From<&'a [T]>
    // 内联溢出时可直接收集已有前缀和新增元素。
    + FromIterator<T>
    // 消费容器时由堆策略交出拥有元素的迭代器。
    + IntoIterator<Item = T>
{
    // 报告可容纳的元素数，是否含备用槽位由具体策略决定。
    fn capacity(&self) -> usize;
    // 在现有元素之后追加一项，必要时由策略重新分配。
    fn push(&mut self, value: T);
}

// 超过 16 字节的 ETag 使用定长堆切片，只保留当前内容所需的槽位。
impl<T: Copy> InlineVecHeap<T> for Box<[T]> {
    // 定长切片不能原地扩长，容量与有效长度一致。
    fn capacity(&self) -> usize {
        self.len()
    }

    // 每次追加都要构造更长的切片，适用于较少连续增长的内容。
    fn push(&mut self, value: T) {
        // 一次为全部旧元素和新元素预留空间。
        let mut values = Vec::with_capacity(self.len() + 1);
        // 按原顺序复制旧值，旧切片此时仍由当前对象持有。
        values.extend_from_slice(self);
        // 将新值接在旧前缀后面，形成完整的新序列。
        values.push(value);
        // 用新切片替换旧分配，原切片随赋值释放。
        *self = values.into_boxed_slice();
    }
}

// 分片校验列表使用 ThinVec，连续追加时可以利用预留容量。
impl<T: Copy> InlineVecHeap<T> for ThinVec<T> {
    // 返回底层实际容量，可能大于当前校验值个数。
    fn capacity(&self) -> usize {
        // 显式调用底层方法，避免递归调用本特征的方法。
        ThinVec::capacity(self)
    }

    // 将追加和扩容交给可增长容器。
    fn push(&mut self, value: T) {
        // 有空位时直接复用，耗尽后由 ThinVec 决定如何扩容。
        ThinVec::push(self, value);
    }
}

// 内联与堆存储只影响内存布局，ETag 编码字节长度和原文，FragmentChecksums 编码项数和小端校验值。
/// A small vector with configurable inline capacity and heap storage.
///
/// Up to N elements are stored inline, without allocating to construct or clone.
/// N must be at most 255: a one-byte length preserves the compact enum layout.
/// Serialization is supplied by concrete aliases to preserve their wire formats
/// and specialized byte decoding.
#[derive(Clone)]
#[repr(transparent)]
pub struct InlineVec<T, const N: usize, H>(Storage<T, N, H>);

// 枚举区分内联数组和堆容器，克隆时保留当前表示。
#[derive(Clone)]
enum Storage<T, const N: usize, H> {
    // 数组包含全部槽位，单字节长度只标记从下标零开始的有效前缀。
    Inline { values: [T; N], len: u8 },
    // 超过内联上限后由堆容器持有完整序列及长度。
    Heap(H),
}

// 元素可复制且有默认值，便于预先初始化数组并在溢出时复制前缀。
impl<T: Copy + Default, const N: usize, H: InlineVecHeap<T>> InlineVec<T, N, H> {
    // 将内联上限检查集中在关联常量中，构造和容量判断共用它。
    const CAPACITY: usize = {
        // 长度只有一个字节，超过 255 的内联上限无法无损记录。
        assert!(N <= u8::MAX as usize, "inline capacity exceeds 255");
        // 验证后保留原始机器字宽度，供下标和切片计算使用。
        N
    };

    // 空向量从内联表示开始，不需要建立堆容器。
    pub fn new() -> Self {
        // 即使尚未插入元素，也在构造路径引用容量常量以触发约束检查。
        let _ = Self::CAPACITY;
        // 直接建立内联分支，后续可逐个填入槽位。
        Self(Storage::Inline {
            // 先用默认值初始化整个数组，未使用的尾部不会通过切片暴露。
            values: [T::default(); N],
            // 有效长度从零开始，默认填充值不计入元素数。
            len: 0,
        })
    }

    // 借出连续的有效元素，序列化时不会写入闲置槽位。
    pub fn as_slice(&self) -> &[T] {
        // 按实际表示取得数据，两条路径都不复制元素。
        match &self.0 {
            // 内联数组只开放长度字段标记的前缀。
            Storage::Inline { values, len } => &values[..*len as usize],
            // 堆容器通过切片解引用自行限定有效范围。
            Storage::Heap(values) => values,
        }
    }

    // 容量按元素计，ETag 的一个槽位存一个字节，分片校验列表的一个槽位存一个 u32。
    pub fn capacity(&self) -> usize {
        // 内联上限固定，转到堆上后容量由具体策略提供。
        match &self.0 {
            // 即使有效长度为零，内联分支也已具备全部数组槽位。
            Storage::Inline { .. } => Self::CAPACITY,
            // 定长切片按长度报告，ThinVec 还计入预留空间。
            Storage::Heap(values) => InlineVecHeap::capacity(values),
        }
    }

    // 清空后恢复初始内联容量，不保留堆上的备用槽位。
    /// Reset to an empty inline vector, releasing any heap allocation.
    pub fn clear(&mut self) {
        // 整体替换会析构旧表示，释放可能存在的堆分配。
        *self = Self::new();
    }

    // 追加时先用尽内联槽位，首次越界才将完整序列转到堆上。
    /// Append using the chosen heap policy once inline capacity is exhausted.
    pub fn push(&mut self, value: T) {
        // 独占访问当前表示，允许原地写入或整体切换存储。
        match &mut self.0 {
            // 只有有效长度严格小于上限时，下一个数组下标才可写。
            Storage::Inline { values, len } if (*len as usize) < Self::CAPACITY => {
                // 用新值覆盖首个闲置槽位，不移动已有前缀。
                values[*len as usize] = value;
                // 写入后再扩大可见范围，容量约束确保长度仍能用一个字节表示。
                *len += 1;
            }
            // 此时数组已满，零容量容器的首次追加也进入此分支。
            Storage::Inline { values, .. } => {
                // The exact iterator length permits a single spill allocation.
                // 将全部旧值与新值按序收集到堆容器，再替换内联表示。
                self.0 = Storage::Heap(values.iter().copied().chain(Some(value)).collect());
            }
            // 已在堆上时直接委托策略追加，避免重复搬运内联数组。
            Storage::Heap(values) => InlineVecHeap::push(values, value),
        }
    }
}

// 支持元数据结构在默认初始化时创建空的标签或校验列表。
impl<T: Copy + Default, const N: usize, H: InlineVecHeap<T>> Default for InlineVec<T, N, H> {
    // 默认构造与显式新建共用同一容量检查和空表示。
    fn default() -> Self {
        Self::new()
    }
}

// 从借用切片构造独立副本，原输入随后可以释放。
impl<T: Copy + Default, const N: usize, H: InlineVecHeap<T>> From<&[T]> for InlineVec<T, N, H> {
    // 按实际元素个数选择存储，恰好装满时仍可内联。
    fn from(value: &[T]) -> Self {
        // 短输入只需一份固定数组，无需分配堆空间。
        if value.len() <= Self::CAPACITY {
            // 初始化未被输入覆盖的槽位，使数组始终完整有效。
            let mut values = [T::default(); N];
            // 只复制输入长度对应的前缀，避免把填充值计入内容。
            values[..value.len()].copy_from_slice(value);
            // 内联结果接管数组并单独保存有效长度。
            Self(Storage::Inline {
                values,
                // 输入长度受已验证的容量限制，缩窄到单字节不会截断。
                len: value.len() as u8,
            })
        // 输入比数组长时直接构造堆表示。
        } else {
            // 堆策略从借用内容建立自有副本，不保存输入引用。
            Self(Storage::Heap(value.into()))
        }
    }
}

// 消费已有向量时按长度选择表示，原向量的备用容量不参与判断。
impl<T: Copy + Default, const N: usize, H: InlineVecHeap<T>> From<Vec<T>> for InlineVec<T, N, H> {
    // 短向量复用切片复制路径，长向量交由堆策略转换。
    fn from(value: Vec<T>) -> Self {
        // 长度等于内联上限时仍可舍弃原堆分配。
        if value.len() <= Self::CAPACITY {
            // 复制有效前缀后原向量在本次转换结束时释放。
            Self::from(value.as_slice())
        // 超过内联容量时无需先建立临时内联数组。
        } else {
            // 将向量所有权移交给目标策略，是否复用分配取决于转换实现。
            Self(Storage::Heap(value.into()))
        }
    }
}

// FragmentChecksums 解码先取足每项四字节的载荷，再把逐项还原的小端整数收集到这里。
impl<T: Copy + Default, const N: usize, H: InlineVecHeap<T>> FromIterator<T>
    for InlineVec<T, N, H>
{
    // 依据迭代器实际产出的数量决定是否转到堆上。
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        // 取得可持续推进的游标，溢出后仍需消费未读后缀。
        let mut iter = iter.into_iter();
        // 先准备空内联结果，短输入可以直接返回它。
        let mut inline = Self::new();
        // 最多读取内联上限个元素，每轮填入一个槽位。
        for _ in 0..Self::CAPACITY {
            // 逐项检查是否提前耗尽，不假设输入能填满数组。
            match iter.next() {
                // 在限定轮数内追加不会触发堆分配。
                Some(value) => inline.push(value),
                // 输入提前结束时保留已填前缀，跳过后续探测。
                None => return inline,
            }
        }
        // 再取一项以区分刚好装满和真正超容，零容量时这里读取首项。
        match iter.next() {
            // 没有额外元素时继续保留已满的内联表示。
            None => inline,
            // 出现额外元素才构造堆容器，探测取出的值也必须保留。
            Some(value) => Self(Storage::Heap(
                // 先遍历已读前缀，保持与输入相同的顺序。
                inline
                    .iter()
                    // 将前缀中的借用转换为堆容器需要的自有元素。
                    .copied()
                    // 补回刚刚用于探测溢出的那一项。
                    .chain(Some(value))
                    // 接上同一游标尚未消费的其余元素。
                    .chain(iter)
                    // 直接收集为指定的堆类型，避免逐项重建定长切片。
                    .collect(),
            )),
        }
    }
}

// 消费向量时转移当前存储，迭代器无需继续借用原容器。
impl<T, const N: usize, H: IntoIterator<Item = T>> IntoIterator for InlineVec<T, N, H> {
    // 每步交出元素本身，调用者取得该值的所有权。
    type Item = T;
    // 统一包装数组游标与堆策略自己的按值游标。
    type IntoIter = InlineVecIntoIter<T, N, H::IntoIter>;

    // 拆出当前表示并把所有权交给对应迭代器。
    fn into_iter(self) -> Self::IntoIter {
        // 只创建当前分支的游标，无需把两种存储转换成同一种数组。
        InlineVecIntoIter(match self.0 {
            // 内联分支必须同时取出数组和有效长度。
            Storage::Inline { values, len } => {
                // 截取前缀使按值遍历不会产出尾部默认值。
                IterStorage::Inline(values.into_iter().take(len as usize))
            }
            // 整个堆容器移交给按值迭代器，从首项开始交出元素。
            Storage::Heap(values) => IterStorage::Heap(IntoIterator::into_iter(values)),
        })
    }
}

// 元组字段持有当前分支的游标，提前丢弃时剩余存储随游标释放。
/// An owning iterator that transfers either storage representation without allocating.
pub struct InlineVecIntoIter<T, const N: usize, I>(IterStorage<T, N, I>);

// 保存按值遍历的两种状态，后续推进不会切换分支。
enum IterStorage<T, const N: usize, I> {
    // 数组游标外包一层数量限制，正向和反向都只访问有效前缀。
    Inline(std::iter::Take<std::array::IntoIter<T, N>>),
    // 堆游标保留底层类型自己的遍历状态。
    Heap(I),
}

// 对两种拥有数据的游标提供相同的逐项访问接口。
impl<T, const N: usize, I: Iterator<Item = T>> Iterator for InlineVecIntoIter<T, N, I> {
    // 迭代所得类型与原容器的元素类型一致。
    type Item = T;

    // 从前端取走一项，耗尽时沿用底层游标的返回值。
    fn next(&mut self) -> Option<Self::Item> {
        // 可变借用所选游标，让推进结果保留到下次调用。
        match &mut self.0 {
            // 内联游标同时受剩余有效数量限制。
            IterStorage::Inline(iter) => iter.next(),
            // 堆分支直接取出下一个自有值。
            IterStorage::Heap(iter) => iter.next(),
        }
    }

    // 给收集方提供剩余元素数的下界和可选上界。
    fn size_hint(&self) -> (usize, Option<usize>) {
        // 只查询当前进度，不消耗元素。
        match &self.0 {
            // 数组的提示已扣除有效前缀之外的填充。
            IterStorage::Inline(iter) => iter.size_hint(),
            // 堆分支保留底层对剩余数量的估计。
            IterStorage::Heap(iter) => iter.size_hint(),
        }
    }
}

// 仅当堆游标也能从末端取值时，外层才支持双向遍历。
impl<T, const N: usize, I: DoubleEndedIterator<Item = T>> DoubleEndedIterator
    for InlineVecIntoIter<T, N, I>
{
    // 从未消费区间末尾取值，与正向遍历共享进度。
    fn next_back(&mut self) -> Option<Self::Item> {
        // 根据存储表示选择相应的反向推进方法。
        match &mut self.0 {
            // 从有效前缀末端开始，跳过数组中未使用的槽位。
            IterStorage::Inline(iter) => iter.next_back(),
            // 由堆游标保证前后交替取值时不会重复交付。
            IterStorage::Heap(iter) => iter.next_back(),
        }
    }
}

// 堆游标能报告精确长度时，两种分支都可据剩余数量提示实现精确计数。
impl<T, const N: usize, I: ExactSizeIterator<Item = T>> ExactSizeIterator
    for InlineVecIntoIter<T, N, I>
{
}

// 堆游标耗尽后不再产出元素时，外层也能作出同样保证。
impl<T, const N: usize, I: std::iter::FusedIterator<Item = T>> std::iter::FusedIterator
    for InlineVecIntoIter<T, N, I>
{
}

// 对共享引用遍历只借出元素，原向量在循环结束后仍可使用。
impl<'a, T: Copy + Default, const N: usize, H: InlineVecHeap<T>> IntoIterator
    for &'a InlineVec<T, N, H>
{
    // 元素引用不能比原向量的共享借用存活更久。
    type Item = &'a T;
    // 两种表示都能借为切片，因此只需要一种借用游标。
    type IntoIter = std::slice::Iter<'a, T>;

    // 沿用切片迭代，自动排除内联尾部的空闲槽位。
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

// 共享解引用让索引、长度和切片遍历适用于两种表示。
impl<T: Copy + Default, const N: usize, H: InlineVecHeap<T>> Deref for InlineVec<T, N, H> {
    // 目标是有效元素切片，调用者看不到底层堆策略。
    type Target = [T];

    // 统一通过有效范围构造共享视图。
    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

// 可变解引用允许就地改写已有内容，不能通过切片增加长度。
impl<T: Copy + Default, const N: usize, H: InlineVecHeap<T>> DerefMut for InlineVec<T, N, H> {
    // 只在独占借用期间交出可写的有效区间。
    fn deref_mut(&mut self) -> &mut Self::Target {
        // 按当前存储分别取得可变切片，无需转移所有权。
        match &mut self.0 {
            // 限制到已用前缀，避免调用方绕过追加逻辑写入空闲槽位。
            Storage::Inline { values, len } => &mut values[..*len as usize],
            // 直接借出堆容器的可变切片，保留其长度与容量。
            Storage::Heap(values) => values,
        }
    }
}

// 让要求切片引用的泛型接口接受内联容器。
impl<T: Copy + Default, const N: usize, H: InlineVecHeap<T>> AsRef<[T]> for InlineVec<T, N, H> {
    // 复用有效切片视图，转换时不分配内存。
    fn as_ref(&self) -> &[T] {
        self.as_slice()
    }
}

// 支持与任意可借为同类切片的对象比较，无需匹配存储策略。
impl<
        T: Copy + Default + PartialEq,
        const N: usize,
        H: InlineVecHeap<T>,
        U: AsRef<[T]> + ?Sized,
    > PartialEq<U> for InlineVec<T, N, H>
{
    // 只比较两侧有效元素，忽略容量和内联填充值。
    fn eq(&self, other: &U) -> bool {
        // 由切片相等规则同时检查长度、顺序和各元素的值。
        self.as_slice() == other.as_ref()
    }
}

// 元素满足等价关系时，按有效序列比较的容器也满足该关系。
impl<T: Copy + Default + Eq, const N: usize, H: InlineVecHeap<T>> Eq for InlineVec<T, N, H> {}

// 调试表示与有效切片一致，便于直接查看标签字节或校验值。
impl<T: Copy + Default + std::fmt::Debug, const N: usize, H: InlineVecHeap<T>> std::fmt::Debug
    for InlineVec<T, N, H>
{
    // 将实际元素交给切片格式化器，隐藏存储分支和闲置容量。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.as_slice().fmt(f)
    }
}
