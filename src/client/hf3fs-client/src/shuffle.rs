/// Pure-Rust implementation of `std::mt19937_64` (the 64-bit Mersenne Twister
/// used by the C++ standard library).
// 按持久化种子重放链排列，随机数的值和消耗顺序都会影响块落在哪条链上。
pub struct Mt19937_64 {
    // 保存一批 312 个状态字，更新时按递推顺序原地覆盖。
    mt: [u64; 312],
    // 指向下一个待取的状态字，达到数组长度时需先生成新一批。
    mti: usize,
}

// 每次展开链范围都独占一份生成器状态，不会被其他文件的抽样推进。
impl Mt19937_64 {
    // 同一批可连续输出的字数也是环形下标的回绕周期。
    const NN: usize = 312;
    // 递推时取相距 156 个位置的状态字参与异或。
    const MM: usize = 156;
    // 拼接字为奇数时，用这个系数修正右移后的结果。
    const MATRIX_A: u64 = 0xB5026F5AA96619E9;
    // 保留当前字的高 33 位，给相邻字腾出低位。
    const UM: u64 = 0xFFFFFFFF80000000; // most significant 33 bits
    // 从下一字补入低 31 位，其中最低位决定是否应用修正系数。
    const LM: u64 = 0x7FFFFFFF; // least significant 31 bits

    // 从布局中的完整 64 位种子恢复初始状态，零也是可重放的种子。
    pub fn new(seed: u64) -> Self {
        // 先为整批状态分配固定数组，随后逐项填满。
        let mut mt = [0u64; 312];
        // 首字直接保存种子，后续各字都依赖前一项。
        mt[0] = seed;
        // 从第二个字顺序递推，跳过已经写入的种子。
        for i in 1..Self::NN {
            // 采用与 mt19937_64 一致的初始化乘数，两步运算都保留低 64 位。
            mt[i] = 6364136223846793005u64
                // 先把前一字最高两位混入低位，再做回绕乘法。
                .wrapping_mul(mt[i - 1] ^ (mt[i - 1] >> 62))
                // 加上当前位置，使零种子也能展开出非零状态。
                .wrapping_add(i as u64);
        }
        // 把游标置于批尾，让第一次取数先执行状态更新。
        Self { mt, mti: Self::NN }
    }

    #[allow(clippy::should_implement_trait)]
    // 每次调用只输出一个混合后的字，拒绝采样丢弃的字同样会推进游标。
    pub fn next(&mut self) -> u64 {
        // 用最低位选零或修正系数，偶数右移时无需额外异或。
        let mag01: [u64; 2] = [0, Self::MATRIX_A];
        // 初次取数或本批耗尽时一次更新全部状态，其余调用直接取字。
        if self.mti >= Self::NN {
            // 前半段的远端下标仍在数组内，读取尚未更新的旧状态。
            for kk in 0..Self::NN - Self::MM {
                // 取当前位置高位和下一位置低位，拼成参与递推的 64 位字。
                let x = (self.mt[kk] & Self::UM) | (self.mt[kk + 1] & Self::LM);
                // 将远端状态与拼接字的右移值及奇偶修正项合入当前位置。
                self.mt[kk] = self.mt[kk + Self::MM] ^ (x >> 1) ^ mag01[(x & 1) as usize];
            }
            // 后半段的远端下标需要回绕，单独留下没有相邻后继的末字。
            for kk in Self::NN - Self::MM..Self::NN - 1 {
                // 相邻的两个字此时仍是旧值，必须在覆盖当前位置前拼接。
                let x = (self.mt[kk] & Self::UM) | (self.mt[kk + 1] & Self::LM);
                // 回绕后使用本轮已更新的前半段，若改读旧副本会改变后续序列。
                self.mt[kk] =
                    self.mt[kk + Self::MM - Self::NN] ^ (x >> 1) ^ mag01[(x & 1) as usize];
            }
            // 末字的相邻后继绕回已更新的首字，避免读取数组末端之外。
            let x = (self.mt[Self::NN - 1] & Self::UM) | (self.mt[0] & Self::LM);
            // 末字加上 156 再回绕，取前半段末尾的状态完成最后一次递推。
            self.mt[Self::NN - 1] = self.mt[Self::MM - 1] ^ (x >> 1) ^ mag01[(x & 1) as usize];
            // 新一批从首字开始消费。
            self.mti = 0;
        }
        // 只混合取出的副本，保留数组内的递推状态供下一批使用。
        let mut y = self.mt[self.mti];
        // 本次输出占用一个位置，下一次从后继字继续。
        self.mti += 1;
        // 按引擎规定的掩码把高位信息混入低位。
        y ^= (y >> 29) & 0x5555555555555555;
        // 将第一轮混合结果左移 17 位，只更新掩码选中的位。
        y ^= (y << 17) & 0x71D67FFFEDA60000;
        // 第二次左移使用上一轮结果，两次混合不能交换顺序。
        y ^= (y << 37) & 0xFFF7EEE000000000;
        // 最后将高 21 位折回低位，得到供区间采样使用的输出。
        y ^= y >> 43;
        // 返回完整的无符号字，由采样器决定接受还是重抽。
        y
    }
}

/// GCC 10 rejection-sampling uniform_int for range [a, b_inclusive].
// 从非空闭区间抽一个整数，沿用 GCC 10 的分桶边界以复现相同的换位顺序。
fn gcc10_uniform_int(a: u64, b_inclusive: u64, rng: &mut Mt19937_64) -> u64 {
    // 先算端点差，暂不加一，以便识别覆盖全部 u64 的区间。
    let urange = b_inclusive - a;
    // 只有区间元素数可用 u64 表示时才需要缩放。
    let ret = if u64::MAX > urange {
        // 两端都可选，因此桶数比端点差多一。
        let uerange = urange + 1;
        // 按 GCC 10 用最大无符号值除以桶数，不能改用二的 64 次方。
        let scaling = u64::MAX / uerange;
        // 只接受能等分为完整桶的前缀，边界本身属于拒绝区。
        let past = uerange * scaling;
        // 落入尾部余数区就重抽，让每个候选位置对应相同数量的输入。
        loop {
            // 重抽沿用同一生成器，后续交换会从成功样本的下一字开始。
            let r = rng.next();
            // 严格小于上界才能保证商不会达到桶数。
            if r < past {
                // 整除得到从零起的桶号，结束本次采样。
                break r / scaling;
            }
        }
    } else {
        // 区间覆盖整个 u64 时直接使用原值，避免计算溢出的桶数。
        rng.next()
    };
    // 把从零开始的桶号平移回调用方指定的闭区间。
    ret + a
}

/// Exact port of the GCC 10 / libstdc++ `std::shuffle` algorithm with
/// `std::mt19937_64`.
///
/// This is the shuffle used by `hf3fs` to expand a `ChainRange` inode layout
/// into an ordered list of chain indices.  The GCC 10 variant uses
/// rejection-sampling `uniform_int_distribution` (not the faster GCC 11 path).
// 就地重排传入的索引切片，固定采用 GCC 10 分支，不按本机标准库选择算法。
pub fn gcc10_shuffle(vec: &mut [usize], seed: u64) {
    // 空序列也满足偶数条件，必须先排除以免访问下标一。
    if vec.is_empty() {
        // 无元素可交换，原切片保持为空。
        return;
    }
    // 从种子重建生成器，只有起始顺序和长度也相同时才能据此重放排列。
    let mut rng = Mt19937_64::new(seed);
    // 总长度决定是否先做一次单独交换。
    let n = vec.len();
    // 首元素自身已组成长度为一的前缀，从第二个位置开始扩展。
    let mut i = 1usize;

    // 总长为偶数时还剩奇数步，先取出一步使后面能两步一组。
    if n.is_multiple_of(2) {
        // 第二个元素可以留在原处，也可以与首元素互换。
        let j = gcc10_uniform_int(0, 1, &mut rng) as usize;
        // 先完成单步交换，后续成对交换以这个前缀为基础。
        vec.swap(i, j);
        // 下一组从下标二起，避免重复处理第二个元素。
        i += 1;
    }

    // 每轮把相邻两个新位置并入前缀，余下步数为偶数保证两者都存在。
    while i < n {
        // 第一步可在零到当前位置之间任选，包含位置自身。
        let swap_range = (i + 1) as u64; // i - first + 1, first = 0
        // 第二步多一个候选位置，用这个候选数作为拆分随机数的基数。
        let b1 = swap_range + 1;
        // 一次抽出两步的组合，拆成两次抽样会改变后续交换使用的随机数序列。
        let x = gcc10_uniform_int(0, swap_range * b1 - 1, &mut rng);
        // 商选择第一步的交换对象，最大为当前下标。
        let pos0 = (x / b1) as usize;
        // 余数选择第二步的交换对象，允许选到新加入的后一位。
        let pos1 = (x % b1) as usize;
        // 先执行商指定的交换，第二步可能再次访问刚改过的位置。
        vec.swap(i, pos0);
        // 移到本组的第二个新位置。
        i += 1;
        // 按余数在更新后的前缀中交换。
        vec.swap(i, pos1);
        // 前缀再增一位，下一轮从尚未处理的位置开始。
        i += 1;
    }
}

/// Expand a `ChainRange` into an ordered slice of chain indices.
///
/// - `base_index`: first chain index (1-based, from the inode layout)
/// - `stripe_size`: number of chains in the stripe
/// - `seed`: MT19937-64 seed used by `hf3fs_shuffle`
///
/// Returns a vector of length `stripe_size` where `result[layout.chain_slot(chunk_num)?]`
/// gives the **1-based** chain index into the routing-info chain table.
// 按 GCC 10 规则展开需洗牌的 ChainRange，NO_SHUFFLE 布局应直接保留连续索引。
pub fn expand_chain_range(base_index: usize, stripe_size: usize, seed: u64) -> Vec<usize> {
    // 从一基起点取满布局总宽度，若只取当前渐进阶段的宽度，洗牌后已有槽也可能改指别的链。
    let mut arr: Vec<usize> = (base_index..base_index + stripe_size).collect();
    // 这里只接收种子，不检查布局的洗牌标记，也不按 C++ 的构建选项切换算法。
    gcc10_shuffle(&mut arr, seed);
    // 用 chain_slot 的零基槽位取出一基索引，按 C++ 路由规则还要减一并对指定版本的链表长度取模。
    arr
}
