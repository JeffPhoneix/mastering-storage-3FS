// 选用与块引擎相同的 iSCSI 参数，分段续算时用 Digest 保存中间状态。
use crc_fast::{CrcAlgorithm::Crc32Iscsi, Digest};

// 借用本次调用的字节切片，返回整段数据的标准 CRC32C。
fn checksum(data: &[u8]) -> u32 {
    // 一次性计算直接交给 crc_fast，结果可作为下一段的 initial。
    crc_fast::crc32_iscsi(data)
}

// 把 data 接在已校验的前缀之后，initial 是前缀对外返回的校验值。
fn extend(initial: u32, data: &[u8]) -> u32 {
    // 没有新增字节时无需重建摘要。
    if data.is_empty() {
        // 保留前缀结果，包括非零的初值。
        return initial;
    }
    // 初值为零时，起算状态与从空前缀开始相同。
    if initial == 0 {
        // 复用整段计算路径，省去显式创建增量摘要。
        return checksum(data);
    }

    // The API accepts a finalized CRC; the digest starts from its internal state.
    // Keep this convention aligned with storage/chunk_engine/src/utils/crc32c.rs.
    // 先在 32 位宽度内取反撤销末次异或，再扩展到摘要接口要求的 64 位。
    let mut digest = Digest::new_with_init_state(Crc32Iscsi, (!initial) as u64);
    // 只读后缀字节，前缀的贡献已包含在初始状态中。
    digest.update(data);
    // 完成末次异或后按桥接签名交回 32 位结果。
    digest.finalize() as u32
}

// 把生成的 C++ 入口放在 detail 下，外层接口负责把指针和长度转成切片。
#[cxx::bridge(namespace = "hf3fs::crc32c::detail")]
mod ffi {
    // 两个函数都由 Rust 实现，调用期间数据仍归 C++ 调用方所有。
    extern "Rust" {
        // 接收只读字节范围，返回可直接与 BlobKV 记录比较的值。
        fn checksum(data: &[u8]) -> u32;
        // 续算入口额外接收已完成末次异或的前缀值。
        fn extend(initial: u32, data: &[u8]) -> u32;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reference_extend(initial: u32, data: &[u8]) -> u32 {
        let mut crc = !initial;
        for &byte in data {
            crc ^= byte as u32;
            for _ in 0..8 {
                crc = (crc >> 1) ^ (0x82f63b78 & 0u32.wrapping_sub(crc & 1));
            }
        }
        !crc
    }

    #[test]
    fn known_vectors() {
        assert_eq!(checksum(b""), 0);
        assert_eq!(checksum(b"123456789"), 0xe3069283);
        assert_eq!(checksum(&[0; 32]), 0x8a9136aa);
        assert_eq!(checksum(&[0xff; 32]), 0x62a8ab43);
    }

    #[test]
    fn empty_input_preserves_seed() {
        for initial in [0, u32::MAX, 0x12345678, 0x80000000] {
            assert_eq!(extend(initial, &[]), initial);
        }
    }

    #[test]
    fn seeded_and_unaligned_checksums_match_reference() {
        let data: Vec<u8> = (0..65552).map(|i| (i * 37 + i / 251) as u8).collect();
        for offset in [0, 1, 3, 7, 15] {
            for size in [1, 7, 16, 63, 64, 127, 128, 255, 256, 1024, 4096, 65536] {
                let bytes = &data[offset..offset + size];
                assert_eq!(checksum(bytes), reference_extend(0, bytes));
                for initial in [0, u32::MAX, 0x12345678, 0x80000000] {
                    assert_eq!(extend(initial, bytes), reference_extend(initial, bytes));
                }
            }
        }
    }

    #[test]
    fn extension_matches_concatenation() {
        let data: Vec<u8> = (0..8193).map(|i| (i * 37 + i / 251) as u8).collect();
        for split in [0, 1, 63, 64, 127, 128, 4096, 8192, 8193] {
            let (left, right) = data.split_at(split);
            for initial in [0, u32::MAX, 0x12345678] {
                let expected = reference_extend(initial, &data);
                let first = extend(initial, left);
                assert_eq!(extend(first, right), expected);
            }
        }
    }
}
