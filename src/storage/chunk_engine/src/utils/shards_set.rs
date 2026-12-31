// 每片使用引擎的快速哈希集合，扩展特征支持按容量初始化。
use crate::{FastHashSet, HashSetExt};
// 外层散列状态决定组标识应进入哪个集合。
use foldhash::fast::RandomState;
// 查询和删除可借用元素的等价表示，无需移交所有权。
use std::borrow::Borrow;
use std::hash::{BuildHasher, Hash};

// 满组、已预分配的空组和可复用的未分配组号各用一套 64 片集合，组间状态转换由外层分配器加锁。
pub struct ShardsSet<T, const S: usize = 64> {
    // 每片只保存元素本身，同一片内由哈希集合去重。
    shards: [FastHashSet<T>; S],
    // 同一集合的增删查共用选片种子，避免重复元素散落到不同片。
    hasher: RandomState,
}

// 跨片遍历只借用成员，扫描不会消耗分配器的组集合。
pub struct ShardsSetIter<'a, T> {
    // 保存尚未打开的集合，当前片耗尽才取下一片。
    array_it: std::slice::Iter<'a, FastHashSet<T>>,
    // 当前片的迭代器记录已经交付到哪个成员。
    inner_it: std::collections::hash_set::Iter<'a, T>,
}

// 元素相等时必须散列一致，才能在选片后正确去重。
impl<T, const S: usize> ShardsSet<T, S>
where
    T: Eq + Hash,
{
    // 建立空集合，按元素选片和从首片遍历都要求至少一片。
    pub fn new() -> Self {
        Self {
            // 各片分别创建空集合，允许热点片单独增长。
            shards: [(); S].map(|_| Default::default()),
            // 选片状态随集合保存，后续查找可复用插入时的映射规则。
            hasher: RandomState::default(),
        }
    }

    // 加载分配组时可按预计组数为各片预留空间。
    pub fn with_capacity(capacity: usize) -> Self {
        // 总量先除以非零片数再向上取二次幂，整除结果为零也会预留一项。
        let cap = (capacity / S).next_power_of_two();
        Self {
            // 每片独立接受容量提示，分布不均时仍可继续插入。
            shards: [(); S].map(|_| FastHashSet::with_capacity(cap)),
            // 预分配只影响片内容量，外层依旧按散列选片。
            hasher: RandomState::default(),
        }
    }

    // 用借用值选片，借用表示和原元素须遵守同一散列与相等约定。
    fn shard<Q>(&self, key: &Q) -> usize
    where
        T: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        // 取余将下标限制在数组范围内，片数为零时该运算无效。
        self.hasher.hash_one(key) as usize % S
    }

    // 组号既不在活动表也不在冻结表时，is_occupied 才查满组集合判断该槽是否占用。
    pub fn contains<Q>(&self, value: &Q) -> bool
    where
        T: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        // 只在对应片中判定成员关系，不取出也不复制元素。
        self.shards[self.shard(value)].contains(value)
    }

    // 判断是否还有任一分片持有组标识。
    pub fn is_empty(&self) -> bool {
        // 一旦遇到非空片就返回假，无需再访问其余片。
        self.shards.iter().all(|m| m.is_empty())
    }

    // 汇总成员数时不把重复插入或未用容量计入。
    pub fn len(&self) -> usize {
        // 逐片读取长度再求和，无需为每次增删同步额外计数。
        self.shards.iter().map(|m| m.len()).sum()
    }

    // GroupAllocator 用 iter().next() 取一个空组或未分配组号，首个成员未必是最小组号。
    pub fn iter(&self) -> ShardsSetIter<'_, T> {
        ShardsSetIter {
            // 首片已交由内层游标，余下分片从下标一开始。
            array_it: self.shards[1..].iter(),
            // 直接借用第零片，首片无成员时由下一步推进逻辑换片。
            inner_it: self.shards[0].iter(),
        }
    }

    // 插入前成员不存在才返回真，扩组失败时组号会重新加入未分配集合，供后续任务领取。
    pub fn insert(&mut self, value: T) -> bool {
        // 借用待插入值确定片号后再移动它，重复检测只发生在该片。
        self.shards[self.shard(&value)].insert(value)
    }

    // 满组释放首个槽位时，分配器先重建活动组位图再移除满组标记。
    pub fn remove<Q>(&mut self, value: &Q) -> bool
    where
        T: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        // 按借用值删除目标片中的成员，未命中时集合不变。
        self.shards[self.shard(value)].remove(value)
    }
}

// 允许包含组集合的结构以默认方式建立空集合。
impl<T, const S: usize> Default for ShardsSet<T, S>
where
    T: Eq + Hash,
{
    // 沿用逐片初始化路径，无需先给出组数估计。
    fn default() -> Self {
        Self::new()
    }
}

// 统一对外提供跨片的成员流，隐藏片内迭代器切换。
impl<'a, T> Iterator for ShardsSetIter<'a, T> {
    // 输出元素引用，调用者不能通过它更改影响散列的键。
    type Item = &'a T;

    // 持续寻找下一个成员，所有分片耗尽后返回空。
    fn next(&mut self) -> Option<Self::Item> {
        // 连续空片会在同一次调用中被逐个跳过。
        loop {
            // 当前片还有成员时不推进外层游标。
            if let Some(value) = self.inner_it.next() {
                // 本轮只交付一个引用，下一次继续扫描当前片。
                return Some(value);
            // 当前片耗尽才向后寻找其他成员。
            } else {
                // 外层也耗尽时直接结束，避免把片尾误当成整表末尾。
                let map = self.array_it.next()?;
                // 让内层游标指向新片，在下一轮检查它是否有成员。
                self.inner_it = map.iter();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_shards_set() {
        let mut set = ShardsSet::<usize, 4>::with_capacity(1024);
        assert!(set.is_empty());
        assert_eq!(set.len(), 0);

        const N: usize = 1024;
        for i in 0..N {
            assert!(!set.contains(&i));
            assert!(set.insert(i));
        }
        assert!(!set.is_empty());
        assert_eq!(set.len(), N);

        for i in 0..N {
            assert!(set.contains(&i));
            assert!(set.remove(&i));
            assert!(!set.remove(&i));
        }

        assert!(ShardsSet::<usize>::default().is_empty());
    }
}
