/// A combined timestamp encoding both `primary_ts` and `secondary_ts` into a single u64.
///
/// Layout (big-endian interpretation):
/// - High 32 bits: `primary_ts` — second-level UTC timestamp of the last read operation.
/// - Low  32 bits: `secondary_ts` — second-level UTC timestamp of the last check operation.
///
/// The overall u64 is directly comparable: `primary_ts` is compared first (being the
/// high bits), then `secondary_ts` as a tiebreaker.  This allows GC rules to be
/// expressed independently:
/// - e.g. "don't delete if read within 5 days" checks `primary_ts`
/// - e.g. "don't delete if checked within 1 hour" checks `secondary_ts`
///
/// Defaults to 0 (both fields zero) for backward compatibility with old data that
/// has no access_timestamp stored.
// 把最近读取和检查的秒数打包成一个整数，旧记录缺失时两项均为零，派生排序优先比较读取时间。
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct AccessTimestamp(u64);

// 元数据沿用单个无符号整数的编码，两个时间分量没有独立的字段头。
impl derse::Serialize for AccessTimestamp {
    // 向外层元数据序列化器写入完整时间戳并传回写入结果。
    fn serialize_to<T: derse::Serializer>(&self, serializer: &mut T) -> derse::Result<()> {
        // 直接交给整数编码器，避免把高低位的逻辑顺序误当成存储字节序。
        self.0.serialize_to(serializer)
    }
}

// 从元数据中的一个整数恢复两个访问时间。
impl<'a> derse::Deserialize<'a> for AccessTimestamp {
    // 底层读取失败时向上传递解码错误，缺字段兼容由外层记录处理。
    fn deserialize_from<T: derse::Deserializer<'a>>(buf: &mut T) -> derse::Result<Self> {
        // 只有完整读出八字节整数才构造时间戳。
        Ok(Self(u64::deserialize_from(buf)?))
    }
}

// 分别维护读取和检查时间，供批量读取及写入合并旧记录时使用。
impl AccessTimestamp {
    /// Create an `AccessTimestamp` from its raw u64 representation.
    // 非删除写入把全零时间换成当前秒数，而更新条件中的全零上限表示跳过时间检查。
    #[inline]
    pub const fn from_u64(v: u64) -> Self {
        Self(v)
    }

    /// Return the raw u64 representation.
    // 导出原始位模式，便于跨语言接口同时传递两类时间。
    #[inline]
    pub const fn as_u64(self) -> u64 {
        self.0
    }

    /// Build an `AccessTimestamp` from separate second-level timestamps.
    // 将两个独立的秒数合成可按读取时间优先排序的值。
    #[inline]
    pub const fn new(primary_ts: u32, secondary_ts: u32) -> Self {
        // 先扩宽再左移，给低位的检查时间保留完整的三十二位。
        Self(((primary_ts as u64) << 32) | (secondary_ts as u64))
    }

    /// Extract the `primary_ts` (high 32 bits), in seconds.
    // 取出最近读取的秒数，忽略检查时间对整数大小的影响。
    #[inline]
    pub const fn primary_ts(self) -> u32 {
        (self.0 >> 32) as u32
    }

    /// Extract the `secondary_ts` (low 32 bits), in seconds.
    // 截掉高位读取时间，只保留最近检查的秒数。
    #[inline]
    pub const fn secondary_ts(self) -> u32 {
        self.0 as u32
    }

    /// Return the current UTC time as seconds since UNIX epoch, truncated to u32.
    // 批量读取只取一次墙钟时间，同批请求共用这一秒。
    #[inline]
    pub fn now_secs() -> u32 {
        std::time::SystemTime::now()
            // 以 Unix 纪元为起点，系统时间早于纪元会使下一步解包触发恐慌。
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            // 舍去不足一秒的部分，只保留整秒数的低三十二位。
            .as_secs() as u32
    }

    /// Return a new `AccessTimestamp` with `primary_ts` updated to `ts` if `ts` is
    /// greater than the current `primary_ts`.
    // batch_get 先更新已提交块的访问统计，允许读未提交版本时才用同键在写项替换返回值。
    #[inline]
    pub const fn with_primary_ts(self, ts: u32) -> Self {
        // 只有采样时间晚于原记录才替换高位，时钟回拨不会使读取时间倒退。
        if ts > self.primary_ts() {
            // 沿用原有检查时间，读取本身不推进低位。
            Self::new(ts, self.secondary_ts())
        } else {
            // 同秒或更早的读取保留原值，调用方仍可更新计数。
            self
        }
    }

    /// Return a new `AccessTimestamp` with `secondary_ts` updated to `ts` if `ts` is
    /// greater than the current `secondary_ts`.
    // 只推进检查时间，单独请求这类更新不会增加访问次数。
    #[inline]
    pub const fn with_secondary_ts(self, ts: u32) -> Self {
        // 比较低位秒数，读取时间再新也不影响这次判断。
        if ts > self.secondary_ts() {
            // 重新打包时保留高位，避免检查被当成一次读取。
            Self::new(self.primary_ts(), ts)
        } else {
            // 重复或过期的检查无需改变时间戳。
            self
        }
    }

    /// Return a new `AccessTimestamp` whose `primary_ts` and `secondary_ts` are each
    /// the maximum of the two inputs' respective components.
    ///
    /// This is **not** the same as `std::cmp::max` on the raw u64 (which would pick
    /// the lexicographically larger value), because here each component is maximised
    /// independently.
    // Chunk::update_meta 分别取两个分量的最大值，MetaStore 加载独立访问记录时则按整个整数取大。
    #[inline]
    pub const fn component_max(self, other: Self) -> Self {
        // 先独立选出较晚的读取时间，避免覆盖已有的新读记录。
        let primary = if self.primary_ts() > other.primary_ts() {
            self.primary_ts()
        } else {
            other.primary_ts()
        };
        // 重新比较检查时间，即使它来自读取时间较早的一方也要保留。
        let secondary = if self.secondary_ts() > other.secondary_ts() {
            self.secondary_ts()
        } else {
            other.secondary_ts()
        };
        // 例如旧值为 (10, 8)、请求为 (12, 5) 时，保留旧检查时间得到 (12, 8)。
        Self::new(primary, secondary)
    }
}

// 调试输出同时暴露打包值和两个分量，便于对照存储记录。
impl std::fmt::Debug for AccessTimestamp {
    // 将原始整数、读取秒数和检查秒数写入同一调试结构。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AccessTimestamp")
            .field("raw", &self.0)
            .field("primary_ts", &self.primary_ts())
            .field("secondary_ts", &self.secondary_ts())
            .finish()
    }
}

// 面向日志的展示格式只列出分量，省去手工拆位。
impl std::fmt::Display for AccessTimestamp {
    // 按读取在前、检查在后的顺序显示两个秒数。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "AccessTimestamp(primary_ts={}, secondary_ts={})",
            self.primary_ts(),
            self.secondary_ts()
        )
    }
}

// 允许持有打包整数的调用方通过标准转换构造时间戳。
impl From<u64> for AccessTimestamp {
    // 保留输入的所有位，包括旧记录使用的全零值。
    #[inline]
    fn from(v: u64) -> Self {
        Self(v)
    }
}

// 允许接收整数的接口通过标准转换取得打包时间。
impl From<AccessTimestamp> for u64 {
    // 直接返回底层整数，两个时间分量都保持秒级精度。
    #[inline]
    fn from(v: AccessTimestamp) -> Self {
        v.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_access_timestamp_basic() {
        let ts = AccessTimestamp::new(100, 200);
        assert_eq!(ts.primary_ts(), 100);
        assert_eq!(ts.secondary_ts(), 200);
        assert_eq!(ts.as_u64(), (100u64 << 32) | 200);
    }

    #[test]
    fn test_access_timestamp_ordering() {
        // Higher primary_ts wins regardless of secondary_ts.
        let a = AccessTimestamp::new(10, 999);
        let b = AccessTimestamp::new(11, 0);
        assert!(b > a);

        // Same primary_ts: higher secondary_ts wins.
        let c = AccessTimestamp::new(10, 100);
        let d = AccessTimestamp::new(10, 200);
        assert!(d > c);
    }

    #[test]
    fn test_access_timestamp_with_primary_ts() {
        let ts = AccessTimestamp::new(10, 20);
        // Update to higher value.
        let ts2 = ts.with_primary_ts(50);
        assert_eq!(ts2.primary_ts(), 50);
        assert_eq!(ts2.secondary_ts(), 20);
        // No-op if lower.
        let ts3 = ts2.with_primary_ts(30);
        assert_eq!(ts3.primary_ts(), 50);
    }

    #[test]
    fn test_access_timestamp_with_secondary_ts() {
        let ts = AccessTimestamp::new(10, 20);
        let ts2 = ts.with_secondary_ts(50);
        assert_eq!(ts2.primary_ts(), 10);
        assert_eq!(ts2.secondary_ts(), 50);
        // No-op if lower.
        let ts3 = ts2.with_secondary_ts(30);
        assert_eq!(ts3.secondary_ts(), 50);
    }

    #[test]
    fn test_access_timestamp_default() {
        let ts = AccessTimestamp::default();
        assert_eq!(ts.as_u64(), 0);
        assert_eq!(ts.primary_ts(), 0);
        assert_eq!(ts.secondary_ts(), 0);
    }

    #[test]
    fn test_access_timestamp_from_u64() {
        let raw: u64 = (42u64 << 32) | 7;
        let ts = AccessTimestamp::from_u64(raw);
        assert_eq!(ts.primary_ts(), 42);
        assert_eq!(ts.secondary_ts(), 7);
        assert_eq!(ts.as_u64(), raw);
        assert_eq!(u64::from(ts), raw);
    }

    #[test]
    fn test_access_timestamp_backward_compat_zero() {
        // Old data with access_timestamp = 0 should be treated as no access info.
        let ts = AccessTimestamp::from_u64(0);
        assert_eq!(ts.primary_ts(), 0);
        assert_eq!(ts.secondary_ts(), 0);
    }

    #[test]
    fn test_access_timestamp_backward_compat_old_micros() {
        // Old data may have stored microsecond timestamps as raw u64.
        // These values will have non-zero high bits interpreted as primary_ts,
        // which is acceptable — old data gets a large primary_ts, preventing
        // premature GC deletion.
        let old_micros: u64 = 1_700_000_000_000_000; // ~2023 in microseconds
        let ts = AccessTimestamp::from_u64(old_micros);
        // The high 32 bits will be non-zero, acting as a conservative primary_ts.
        assert!(ts.primary_ts() > 0);
    }

    #[test]
    fn test_access_timestamp_now_secs() {
        let secs = AccessTimestamp::now_secs();
        // Should be a plausible recent timestamp (after 2020).
        assert!(secs > 1_577_836_800); // 2020-01-01
    }

    #[test]
    fn test_access_timestamp_component_max() {
        let a = AccessTimestamp::new(10, 50);
        let b = AccessTimestamp::new(30, 20);
        let m = a.component_max(b);
        assert_eq!(m.primary_ts(), 30);
        assert_eq!(m.secondary_ts(), 50);

        // Commutative.
        assert_eq!(b.component_max(a), m);

        // With default (zero).
        let z = AccessTimestamp::default();
        assert_eq!(a.component_max(z), a);
        assert_eq!(z.component_max(a), a);

        // Same values.
        assert_eq!(a.component_max(a), a);
    }
}
