// 每片都是独立的标准哈希表，扩展特征提供使用 foldhash 的容量构造方法。
use crate::{FastHashMap, HashMapExt};
// 外层另保存散列状态，用于在片内查找之前选择分片。
use foldhash::fast::RandomState;
// 借用形式允许用与原键等价的视图查询，避免构造自有键。
use std::borrow::Borrow;
// 直接返回片内条目，分配器据此区分首次跟踪和已有引用。
use std::collections::hash_map::Entry;
use std::hash::{BuildHasher, Hash};

// 活动组和冻结组各用默认的 64 片，位置引用表用 256 片，同一尺寸档的这些表共用 Allocator 的互斥锁。
pub struct ShardsMap<K, V, const S: usize = 64> {
    // 每片单独管理容量，某片增长无需重建其他片的表。
    shards: [FastHashMap<K, V>; S],
    // 保存这张表的选片种子，使同一键在插入和查询时落到同一片。
    hasher: RandomState,
}

// 迭代器借用原映射，跨片扫描期间无需复制键值。
pub struct ShardsMapIter<'a, K, V> {
    // 外层游标仅保留尚未开始访问的分片。
    array_it: std::slice::Iter<'a, FastHashMap<K, V>>,
    // 内层游标记住当前片中下一对待返回的键和值。
    inner_it: std::collections::hash_map::Iter<'a, K, V>,
}

// 键的相等关系必须与散列一致，选片和片内匹配才会得到一致结果。
impl<K, V, const S: usize> ShardsMap<K, V, S>
where
    K: Eq + Hash,
{
    // 构造空映射，使用选片或遍历接口时要求分片数大于零。
    pub fn new() -> Self {
        Self {
            // 为每个下标分别初始化空表，按实际插入量增长。
            shards: [(); S].map(|_| Default::default()),
            // 选片使用独立状态，不依赖任一片内部的散列种子。
            hasher: RandomState::default(),
        }
    }

    // 将预计总条目数分摊到各片，键分布不均时个别片仍可能扩容。
    pub fn with_capacity(capacity: usize) -> Self {
        // 先整除丢弃余数再向上取二次幂，商为零时每片按一项预留。
        let cap = (capacity / S).next_power_of_two();
        Self {
            // 所有片采用相同容量提示，未给单片设置硬上限。
            shards: [(); S].map(|_| FastHashMap::with_capacity(cap)),
            // 预留容量不会改变后续按键选片的规则。
            hasher: RandomState::default(),
        }
    }

    // 借用键必须与自有键具有相同的散列值，否则会查错片。
    fn shard<Q>(&self, key: &Q) -> usize
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        // 将散列值转换为机器字后取余，分片数无需是二次幂但不能为零。
        self.hasher.hash_one(key) as usize % S
    }

    // 查询只借出值，未找到时返回空且不会创建条目。
    pub fn get<Q>(&self, k: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        // 只查目标片，片内哈希表再用键相等性区分碰撞。
        self.shards[self.shard(k)].get(k)
    }

    // 修改位置引用计数等状态时，调用方独占借用整个映射。
    pub fn get_mut<Q>(&mut self, k: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        // 位置表缺项时，mark_deleted 会复查槽位占用，dereference 则要求跟踪项必须存在。
        self.shards[self.shard(k)].get_mut(k)
    }

    // 空表判断不依赖另行维护的全局计数。
    pub fn is_empty(&self) -> bool {
        // 遇到第一张非空表就返回假，只有全部为空才返回真。
        self.shards.iter().all(|m| m.is_empty())
    }

    // 返回实际键值对总数，预留空间不计入长度。
    pub fn len(&self) -> usize {
        // 每次读取都累加全部分片的长度，开销随分片数增长。
        self.shards.iter().map(|m| m.len()).sum()
    }

    // 从第零片启动遍历，跨片顺序不代表键的排序。
    pub fn iter(&self) -> ShardsMapIter<'_, K, V> {
        ShardsMapIter {
            // 外层从第二片开始，防止首片被枚举两次。
            array_it: self.shards[1..].iter(),
            // 即使首片为空也先建立游标，由迭代推进逻辑跳过空片。
            inner_it: self.shards[0].iter(),
        }
    }

    // 插入新键返回空，替换已有值则把旧值交还调用方。
    pub fn insert(&mut self, k: K, v: V) -> Option<V> {
        // 先借键算出片号，再把键和值移入选定的表。
        self.shards[self.shard(&k)].insert(k, v)
    }

    // 新分配的位置必须对应空条目，已有位置通过归属和引用类型检查后才可在原条目上加计数。
    pub fn entry(&mut self, k: K) -> Entry<'_, K, V> {
        // 条目持有可变借用，其存活期间不能再通过映射修改其他片。
        self.shards[self.shard(&k)].entry(k)
    }

    // 按借用键删除条目，命中时移出值，缺失时返回空。
    pub fn remove<Q>(&mut self, k: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        // dereference 在引用归零时移除跟踪项，只有提交标志也已清除才另行释放槽位。
        self.shards[self.shard(k)].remove(k)
    }
}

// 允许外层结构默认构造一个没有初始条目的分片表。
impl<K, V, const S: usize> Default for ShardsMap<K, V, S>
where
    K: Eq + Hash,
{
    // 复用空表构造路径，保持默认选片方式一致。
    fn default() -> Self {
        Self::new()
    }
}

// 将多个片内迭代器串成一个借用视图。
impl<'a, K, V> Iterator for ShardsMapIter<'a, K, V> {
    // 键和值都来自原表，引用有效期受原表借用限制。
    type Item = (&'a K, &'a V);

    // 每次最多交付一对键值，只有所有片耗尽才结束。
    fn next(&mut self) -> Option<Self::Item> {
        // 一次调用可能跨过多个连续空片，每次换片都推进外层游标。
        loop {
            // 当前片仍有条目时保留其余进度，下一次从同一片继续。
            if let Some(value) = self.inner_it.next() {
                // 返回借用对，原表仍持有键和值。
                return Some(value);
            // 当前片耗尽后才尝试换片。
            } else {
                // 没有剩余分片时问号直接返回空，结束整次遍历。
                let map = self.array_it.next()?;
                // 安装新片的游标并回到循环，空片不会提前终止遍历。
                self.inner_it = map.iter();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_shards_map() {
        let mut map = ShardsMap::<usize, usize, 4>::with_capacity(1024);
        assert!(map.is_empty());
        assert_eq!(map.len(), 0);

        const N: usize = 1024;
        for i in 0..N {
            assert!(map.get(&i).is_none());
            map.insert(i, i * i);
        }
        assert!(!map.is_empty());
        assert_eq!(map.len(), N);

        assert_eq!(
            map.iter()
                .map(|(k, v)| {
                    assert_eq!(k * k, *v);
                })
                .count(),
            N
        );

        for i in 0..N {
            let value = map.get_mut(&i).unwrap();
            assert_eq!(i * i, *value);
            map.entry(i).and_modify(|v| *v += 1);
            assert_eq!(map.remove(&i).unwrap(), i * i + 1);
        }

        assert!(ShardsMap::<usize, usize, 4>::default().is_empty());
    }
}
