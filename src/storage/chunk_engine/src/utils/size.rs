// 按 C 布局保存一个公开的无符号字节计数，默认是零，排序和散列均取决于它。
#[derive(Default, Copy, Clone, Eq, PartialEq, Hash, PartialOrd, Ord)]
#[repr(C)]
pub struct Size(pub u64);

// 内部统一按字节计算，单位只参与构造和显示。
impl Size {
    // 字节是这里能表示的最小非零单位。
    pub const B: Size = Size::byte(1);
    // 名称中的 KB 采用二进制换算，对应 1024 字节。
    pub const KB: Size = Size::kibibyte(1);
    // 每个 MB 代表 1024 个 KiB。
    pub const MB: Size = Size::mebibyte(1);
    // 每个 GB 代表 1024 个 MiB。
    pub const GB: Size = Size::gibibyte(1);
    // 每个 TB 代表 1024 个 GiB，也是格式化时支持的最大单位。
    pub const TB: Size = Size::tebibyte(1);

    // 直接包装输入字节数，构造时不做对齐或取整。
    pub const fn new(v: u64) -> Size {
        Size(v)
    }

    // 为起始偏移和累计长度提供零字节值。
    pub const fn zero() -> Size {
        Size::new(0)
    }

    // 输入已按字节计量，无需缩放。
    pub const fn byte(value: u64) -> Size {
        Size::new(value)
    }

    // 按 KiB 构造字节数，左移超出 64 位的高位不会保留。
    pub const fn kibibyte(value: u64) -> Size {
        // 左移十位相当于每单位乘以 1024。
        Size::new(value << 10)
    }

    // 按 MiB 构造，输入需要能在放大后容纳于 u64。
    pub const fn mebibyte(value: u64) -> Size {
        // 左移二十位对应两次 1024 倍换算。
        Size::new(value << 20)
    }

    // 将 GiB 转成参与偏移计算的字节数。
    pub const fn gibibyte(value: u64) -> Size {
        // 左移三十位相当于乘以 1024 的三次方。
        Size::new(value << 30)
    }

    // 按 TiB 指定容量时仍返回字节计数。
    pub const fn tebibyte(value: u64) -> Size {
        // 左移四十位后只能保留输入的低二十四位。
        Size::new(value << 40)
    }

    // 生成近似读数，选取已达到半个单位的最大量级。
    pub fn around(&self) -> String {
        // 零固定显示为零字节，无需进行浮点换算。
        if self.0 == 0 {
            "0B".to_string()
        // 从半个 TiB 起采用最高单位，判断前的翻倍没有溢出保护。
        } else if *self * 2 >= Self::TB {
            // 先转浮点再除，保留两位小数表达非整数部分。
            format!("{:.2}TiB", (self.0 as f64 / Self::TB.0 as f64))
        // 低于半个 TiB 但达到半个 GiB 时按 GiB 显示。
        } else if *self * 2 >= Self::GB {
            format!("{:.2}GiB", (self.0 as f64 / Self::GB.0 as f64))
        // 剩余范围内至少有 512 KiB 时用 MiB 折算。
        } else if *self * 2 >= Self::MB {
            format!("{:.2}MiB", (self.0 as f64 / Self::MB.0 as f64))
        // 从 512 字节起即可用小数 KiB 表示。
        } else if *self * 2 >= Self::KB {
            format!("{:.2}KiB", (self.0 as f64 / Self::KB.0 as f64))
        // 更小的非零值直接显示整数字节数。
        } else {
            format!("{}B", self.0)
        }
    }

    // 检查块大小是否恰为二次幂，零不满足。
    pub fn is_power_of_two(&self) -> bool {
        self.0.is_power_of_two()
    }

    // 超过首档且未超上限时，标准分配按容量向上取二次幂，例如 100 KiB 选 128 KiB。
    // 查找已有位置必须沿用原槽宽，不能把 100 KiB 的精确档也取整到 128 KiB。
    pub fn next_power_of_two(&self) -> Size {
        // 沿用整数取整规则，超过最大可表示二次幂时没有饱和保护。
        Size(self.0.next_power_of_two())
    }

    // 标准槽宽是二次幂，字节数的尾零数减去首档指数 16 就是分配器下标。
    pub fn trailing_zeros(&self) -> u32 {
        // 零输入返回位宽 64，不能直接用作有效块大小的指数。
        self.0.trailing_zeros()
    }
}

// 为每种整数生成双向转换、双向相等比较及加法、乘法、取余运算。
// 整数参与比较或运算前按 u64 转换，负数会变为较大的无符号数。
// 两种操作数顺序的算术结果都包装为 Size，原地加法和乘法只修改左侧 Size。
// 从 Size 转回整数直接使用类型转换，目标类型较窄时会丢弃高位。
// 宏内加乘沿用整数溢出规则，两个方向的取余都要求右操作数非零。
macro_rules! impl_trait_for_size {
    ($($t:ty),*) => {
        $(impl From<$t> for Size {
            fn from(value: $t) -> Self {
                Self::new(value as _)
            }
        }

        impl From<Size> for $t {
            fn from(val: Size) -> Self {
                val.0 as _
            }
        }

        impl PartialEq<$t> for Size {
            fn eq(&self, other: &$t) -> bool {
                self.0 == *other as u64
            }
        }

        impl PartialEq<Size> for $t {
            fn eq(&self, other: &Size) -> bool {
                *self as u64 == other.0
            }
        }

        impl std::ops::Add<$t> for Size {
            type Output = Size;

            fn add(self, rhs: $t) -> Self::Output {
                Size::new(self.0 + rhs as u64)
            }
        }

        impl std::ops::Add<Size> for $t {
            type Output = Size;

            fn add(self, rhs: Size) -> Self::Output {
                Size::new(self as u64 + rhs.0)
            }
        }

        impl std::ops::AddAssign<$t> for Size {
            fn add_assign(&mut self, rhs: $t) {
                self.0 += rhs as u64;
            }
        }

        impl std::ops::Mul<$t> for Size {
            type Output = Size;

            fn mul(self, rhs: $t) -> Self::Output {
                Size::new(self.0 * rhs as u64)
            }
        }

        impl std::ops::Mul<Size> for $t {
            type Output = Size;

            fn mul(self, rhs: Size) -> Self::Output {
                Size::new(self as u64 * rhs.0)
            }
        }

        impl std::ops::MulAssign<$t> for Size {
            fn mul_assign(&mut self, rhs: $t) {
                self.0 *= rhs as u64;
            }
        }

        impl std::ops::Rem<$t> for Size {
            type Output = Size;

            fn rem(self, rhs: $t) -> Self::Output {
                Size::new(self.0 % rhs as u64)
            }
        }

        impl std::ops::Rem<Size> for $t {
            type Output = Size;

            fn rem(self, rhs: Size) -> Self::Output {
                Size::new(self as u64 % rhs.0)
            }
        }
    )*
    };
}

// 为有符号、无符号及平台字长整数分别展开上述接口。
impl_trait_for_size! {i32, i64, u32, u64, usize}

// 两个容量相加时仍按字节累计。
impl std::ops::Add<Self> for Size {
    // 和保留 Size 类型，便于继续与偏移或长度运算。
    type Output = Size;

    // 按普通无符号加法合并，不会自动限制在块容量内。
    fn add(self, rhs: Self) -> Self::Output {
        Size::new(self.0 + rhs.0)
    }
}

// 支持在原有偏移上累加一段已完成的长度。
impl std::ops::AddAssign<Self> for Size {
    // 通过独占借用更新计数，调用处无需重新封装结果。
    fn add_assign(&mut self, rhs: Self) {
        // 直接累计右侧字节数，调用方需保证总量可表示。
        self.0 += rhs.0;
    }
}

// 两个字节位置相减可求出区间长度。
impl std::ops::Sub<Self> for Size {
    // 差值仍为无符号大小，不能表达负偏移。
    type Output = Size;

    // 调用方需保证左值不小于右值，这里没有下溢保护。
    fn sub(self, rhs: Self) -> Self::Output {
        Size::new(self.0 - rhs.0)
    }
}

// 两个 Size 相乘时直接使用各自的底层数值。
impl std::ops::Mul<Self> for Size {
    // 乘积仍用 Size 包装，类型系统不区分乘积的量纲。
    type Output = Size;

    // 使用普通整数乘法，超范围时不做饱和处理。
    fn mul(self, rhs: Self) -> Self::Output {
        Size::new(self.0 * rhs.0)
    }
}

// 两个大小相除可计算能容纳的完整单元数。
impl std::ops::Div<Self> for Size {
    // 即使商表示个数，接口仍返回 Size。
    type Output = Size;

    // 除数必须非零，不能整除时舍去不足一个单元的部分。
    fn div(self, rhs: Self) -> Self::Output {
        Size::new(self.0 / rhs.0)
    }
}

// 对指定粒度取余可得到尾部未凑满一个单元的字节数。
impl std::ops::Rem<Self> for Size {
    // 余量与原始长度一样按 Size 表达。
    type Output = Size;

    // 右侧粒度必须非零，余数为零表示恰好整除。
    fn rem(self, rhs: Self) -> Self::Output {
        Size::new(self.0 % rhs.0)
    }
}

// Allocators::create 用精确大小拼目录名，例如 1536 KiB 写成 1536KiB，重开时可按整数和单位还原槽宽。
impl std::fmt::Display for Size {
    // 将精确结果直接写给格式化器并向上传递输出错误。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // 零可被所有非零单位整除，先固定为零字节以免写成零 TiB。
        if self.0 == 0 {
            write!(f, "0B")
        // 优先以完整 TiB 数显示，后续除法不会丢失余数。
        } else if *self % Self::TB == 0 {
            write!(f, "{}TiB", (*self / Self::TB).0)
        // 无法整除 TiB 时尝试以整数 GiB 表达。
        } else if *self % Self::GB == 0 {
            write!(f, "{}GiB", (*self / Self::GB).0)
        // 只有恰好由整 MiB 组成的剩余值才采用此单位。
        } else if *self % Self::MB == 0 {
            write!(f, "{}MiB", (*self / Self::MB).0)
        // 再检查最小的二进制倍数单位 KiB。
        } else if *self % Self::KB == 0 {
            write!(f, "{}KiB", (*self / Self::KB).0)
        // 存在不足一 KiB 的尾数时保留完整字节计数。
        } else {
            write!(f, "{}B", self.0)
        }
    }
}

// 调试输出优先展示量级，非整单位数值可能被舍入。
impl std::fmt::Debug for Size {
    // 交给近似显示逻辑选择单位，再写入调试格式化器。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // 同一槽宽在调试输出中可显示为 1.50MiB，目录解析只接受整数，不能用这个结果拼路径。
        write!(f, "{}", self.around())
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn test_size() {
        use super::Size;

        let size = Size::zero();
        assert_eq!(size, Size::new(0));
        assert_eq!(size.to_string(), "0B".to_string());

        let size = Size::kibibyte(64);
        assert_eq!(size, Size::new(65536));
        assert_eq!(size.to_string(), "64KiB".to_string());

        let size: Size = Size::MB * 23;
        assert_eq!(size, Size::new(23 << 20));
        assert_eq!(size.to_string(), "23MiB".to_string());

        let size: Size = 233 * Size::GB;
        assert_eq!(size, Size::new(233 << 30));
        assert_eq!(size.to_string(), "233GiB".to_string());

        assert_eq!(format!("{}", Size::zero()), "0B".to_string());
        assert_eq!(format!("{}", Size::byte(233)), "233B".to_string());
        assert_eq!(format!("{}", Size::byte(512)), "512B".to_string());
        assert_eq!(format!("{}", Size::kibibyte(512)), "512KiB".to_string());
        assert_eq!(format!("{}", Size::mebibyte(512)), "512MiB".to_string());
        assert_eq!(format!("{}", Size::gibibyte(512)), "512GiB".to_string());
        assert_eq!(format!("{}", Size::tebibyte(512)), "512TiB".to_string());

        assert_eq!(format!("{:?}", Size::zero()), "0B".to_string());
        assert_eq!(format!("{:?}", Size::byte(233)), "233B".to_string());
        assert_eq!(format!("{:?}", Size::byte(512)), "0.50KiB".to_string());
        assert_eq!(format!("{:?}", Size::kibibyte(512)), "0.50MiB".to_string());
        assert_eq!(format!("{:?}", Size::mebibyte(512)), "0.50GiB".to_string());
        assert_eq!(format!("{:?}", Size::gibibyte(512)), "0.50TiB".to_string());
        assert_eq!(format!("{:?}", Size::tebibyte(512)), "512.00TiB".to_owned());

        let r = rand::random::<u64>() % 1024;
        assert_eq!(0 + Size::kibibyte(r), Size::from(r << 10));
        assert_eq!(Size::mebibyte(r) + 0, Size::from(r << 20));
        assert_eq!(1 * Size::gibibyte(r), Size::from(r << 30));
        assert_eq!(Size::tebibyte(r) * 1, Size::from(r << 40));

        assert_eq!(Size::KB * Size::KB, Size::MB);
        let mut size = Size::B;
        size *= 1024;
        assert_eq!(size, Size::KB);
        assert_eq!(size % 1000, 24);

        assert_eq!(Size::KB + Size::KB, Size::kibibyte(2));
        assert_eq!(Size::KB % 1000, Size(24));
    }
}
