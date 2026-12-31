//! Persistent file-layout mapping shared by Rust clients and the WebUI.
// InodeLayout 只提供映射参数，槽位对应的链序列需从原始布局另取。
use crate::types::InodeLayout;

/// ReqBase::clientFeatures bit 0; keep in sync with C++ ClientFeature.
// NodeClient 的 stat 和 batchStat 用最低位声明渐进条带能力，服务端会检查文件的主布局和已有的第二布局。
pub const PROGRESSIVE_STRIPE_LAYOUT: u8 = 1 << 0;

// 只根据 inode 保存的参数计算位置，文件增长时无需维护已用链数。
impl InodeLayout {
    /// Slot in the file's fixed chain order for a global chunk index.
    /// Widths grow 1,G,G²,...W. Stage [Q*A,Q*B) rotates over slots [A,B).
    /// After Q*W chunks every chain rotates. Existing chunks never move.
    // 将文件字节偏移整除块长所得的块号映射为零基槽位，这里不检查文件长度或动态授权范围。
    pub fn chain_slot(&self, chunk: u64) -> Result<usize, String> {
        // 将最大槽数提升到块号的位宽，后续配额乘积可能超出 u32。
        let width = u64::from(self.stripe_size);
        // 每个槽在全宽轮转前分到的块数与单块字节数无关。
        let quota = u64::from(self.stripe_quota_chunks);
        // 增长因子乘在累计宽度上，决定下一阶段覆盖到哪个槽。
        let growth = u64::from(self.stripe_growth_factor);
        // 没有槽时既不能轮转，也无法为第一个块选链。
        if width == 0 {
            // 把无效布局交回上层，避免对零取余。
            return Err("stripeSize is zero".into());
        }
        // 目录模板用成对的 255 强制禁用渐进条带，不能把它们当作普通配额和倍率。
        let force_disable = quota == 255 && growth == 255;
        // 两个保留值都必须成对出现，倍率为一还会让阶段宽度停滞。
        if (quota == 255) != (growth == 255) || (quota == 0) != (growth == 0) || growth == 1 {
            // 拒绝混合策略，静默改用旧映射可能把已有块定位到另一条链。
            return Err(
                "stripe quota/growth must be (0,0), (255,255), or Q=1..254,G=2..254".into(),
            );
        }
        // 旧布局缺少策略字段时反序列化为双零，与显式禁用共用全宽映射。
        if quota == 0 || force_disable {
            // 从第零块起依次用完所有槽，再回到槽零。
            return Ok((chunk % width) as usize);
        }
        // 每槽都拿满初始配额后，下一块的编号就是全宽轮转的起点。
        let full = quota * width;
        // 块号恰为 full 时就回到槽零，若继续进入扩宽循环，宽度封顶后循环将无法退出。
        if chunk >= full {
            // 扣除所有初始块，按固定链序列从头循环。
            return Ok(((chunk - full) % width) as usize);
        }
        // 每阶段只轮转半开区间 [previous, current) 内的槽，第一阶段只有槽零。
        let (mut previous, mut current) = (0, 1);
        // 块号达到下一阶段的起点时，跳过当前阶段的全部配额。
        while chunk >= quota * current {
            // 下一阶段从旧宽度处起分配，先前已拿满配额的槽暂不参与。
            previous = current;
            // 按倍率拓宽，最后一段截在实际槽数，即使宽度不是倍率的整数次幂也不会越界。
            current = width.min(current * growth);
        }
        // 减去前几阶段的块数，在新增槽之间轮转，再加回这段槽的起始下标。
        Ok((previous + (chunk - quota * previous) % (current - previous)) as usize)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_missing_fields_and_invalid_pairs() {
        let legacy: InodeLayout = serde_json::from_str(r#"{"stripeSize":200}"#).unwrap();
        assert_eq!(
            legacy.chain_slot(u64::MAX).unwrap(),
            (u64::MAX % 200) as usize
        );
        for (quota, growth) in [
            (0, 4),
            (8, 0),
            (8, 1),
            (255, 0),
            (0, 255),
            (255, 4),
            (8, 255),
        ] {
            let layout = InodeLayout {
                stripe_quota_chunks: quota,
                stripe_growth_factor: growth,
                ..legacy.clone()
            };
            assert!(layout.chain_slot(0).is_err());
        }
        assert!(InodeLayout::default().chain_slot(0).is_err());
    }

    #[test]
    fn force_disable_policy_uses_legacy_mapping() {
        let layout = InodeLayout {
            stripe_size: 200,
            stripe_quota_chunks: 255,
            stripe_growth_factor: 255,
            ..Default::default()
        };
        for chunk in [0, 8, 127, 512, 1600, u64::MAX] {
            assert_eq!(layout.chain_slot(chunk).unwrap(), (chunk % 200) as usize);
        }
    }

    #[test]
    fn stages_balance_for_arbitrary_widths_and_extreme_parameters() {
        for width in [1, 2, 3, 4, 5, 17, 64, 199, 200, 256] {
            for quota in [1, 8, 254] {
                for growth in [2, 3, 4, 254] {
                    let layout = InodeLayout {
                        stripe_size: width,
                        stripe_quota_chunks: quota,
                        stripe_growth_factor: growth,
                        ..Default::default()
                    };
                    let full = u64::from(width) * u64::from(quota);
                    let mut counts = vec![0_u32; width as usize];
                    for chunk in 0..full {
                        counts[layout.chain_slot(chunk).unwrap()] += 1;
                    }
                    assert!(counts.iter().all(|&n| n == u32::from(quota)));
                    for chunk in [full, full + 1, u64::from(u32::MAX), u64::MAX] {
                        assert_eq!(
                            layout.chain_slot(chunk).unwrap(),
                            ((chunk - full) % u64::from(width)) as usize
                        );
                    }
                }
            }
        }
    }
}
