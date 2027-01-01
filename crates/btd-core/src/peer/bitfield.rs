//! bitfield（peer 已拥有 piece 的位图，M3，见 `docs/plan.md` §6 M3）。
//!
//! 编码规则（`docs/plan.md` §3.4）：
//! - 长度为 `ceil(piece_count / 8)` 字节；
//! - MSB 在前：piece `i` 对应 `byte[i / 8]` 的 bit `7 - i % 8`；
//! - 末字节多余位必须为 0，否则视为无效位图。
//!
//! 入口：[`Bitfield::from_bytes`]；访问与修改：[`Bitfield::has`]、[`Bitfield::set`]、
//! [`Bitfield::count`]、[`Bitfield::ranges`]；区间文本格式化：[`format_ranges`]。

/// bitfield 解析错误。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BitfieldError {
    /// 字节数与 `piece_count` 不匹配。
    #[error(
        "bitfield 长度错误：piece_count={piece_count} 需要 {expected} 字节，实际 {actual} 字节"
    )]
    Length {
        /// 对应的 piece 数量。
        piece_count: u32,
        /// 期望的字节数 `ceil(piece_count / 8)`。
        expected: usize,
        /// 实际的字节数。
        actual: usize,
    },
    /// 末字节多出的填充位不为 0。
    #[error("bitfield 末字节的多余位必须为 0")]
    TailBits,
}

/// 位图：记录 peer 已拥有的 piece。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bitfield {
    /// 原始位图字节（长度恒为 `ceil(piece_count / 8)`）。
    bytes: Vec<u8>,
    /// 位图对应的 piece 数量。
    piece_count: u32,
}

impl Bitfield {
    /// 计算 `piece_count` 个 piece 需要的位图字节数：`ceil(piece_count / 8)`。
    pub fn byte_len(piece_count: u32) -> usize {
        // 先用 u64 做 div_ceil 再转 usize，保证 32 位平台下也不会在 u32 范围内溢出。
        u64::from(piece_count).div_ceil(8) as usize
    }

    /// 构造全 0 的空位图：`piece_count` 个 piece 都未拥有。
    pub fn empty(piece_count: u32) -> Self {
        Self {
            bytes: vec![0u8; Self::byte_len(piece_count)],
            piece_count,
        }
    }

    /// 从字节解析并校验位图。
    ///
    /// # 错误
    /// - 字节数不等于 `ceil(piece_count / 8)`：[`BitfieldError::Length`]；
    /// - `piece_count % 8 != 0` 且末字节的低位（多余填充位）非 0：[`BitfieldError::TailBits`]。
    pub fn from_bytes(bytes: &[u8], piece_count: u32) -> Result<Self, BitfieldError> {
        let expected = Self::byte_len(piece_count);
        if bytes.len() != expected {
            return Err(BitfieldError::Length {
                piece_count,
                expected,
                actual: bytes.len(),
            });
        }
        let tail_bits = piece_count % 8;
        if tail_bits != 0 {
            // 末字节只有高 tail_bits 位有效，其余低位必须为 0。
            let mask: u8 = 0xFF >> tail_bits;
            if bytes[expected - 1] & mask != 0 {
                return Err(BitfieldError::TailBits);
            }
        }
        Ok(Self {
            bytes: bytes.to_vec(),
            piece_count,
        })
    }

    /// 位图对应的 piece 数量。
    pub fn piece_count(&self) -> u32 {
        self.piece_count
    }

    /// 原始位图字节。
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// piece `index` 是否已拥有；`index >= piece_count` 时返回 `false`（不 panic）。
    pub fn has(&self, index: u32) -> bool {
        if index >= self.piece_count {
            return false;
        }
        let byte = self.bytes[(index / 8) as usize];
        byte & (0x80 >> (index % 8)) != 0
    }

    /// 把 piece `index` 标记为已拥有；`index >= piece_count` 时忽略（不 panic）。
    pub fn set(&mut self, index: u32) {
        if index >= self.piece_count {
            return;
        }
        self.bytes[(index / 8) as usize] |= 0x80 >> (index % 8);
    }

    /// 已拥有的 piece 数量。
    pub fn count(&self) -> u32 {
        self.bytes.iter().map(|byte| byte.count_ones()).sum()
    }

    /// 已拥有 piece 的闭区间列表：升序、相邻合并（如 `[(0, 7), (10, 10), (12, 13)]`）。
    ///
    /// 文本形式可用 [`format_ranges`] 得到（如 `0-7, 10, 12-13`）。
    pub fn ranges(&self) -> Vec<(u32, u32)> {
        let mut ranges: Vec<(u32, u32)> = Vec::new();
        let mut run_start: Option<u32> = None;
        for index in 0..self.piece_count {
            if self.has(index) {
                if run_start.is_none() {
                    run_start = Some(index);
                }
            } else if let Some(start) = run_start.take() {
                ranges.push((start, index - 1));
            }
        }
        if let Some(start) = run_start {
            // 循环结束时 index 最大为 piece_count - 1，piece_count >= 1。
            ranges.push((start, self.piece_count - 1));
        }
        ranges
    }
}

/// 把闭区间列表格式化为文本：单点区间写成 `n`，否则写成 `start-end`，以 `, ` 连接。
///
/// 例如 `[(0, 7), (10, 10), (12, 13)]` → `"0-7, 10, 12-13"`；空列表返回空字符串。
pub fn format_ranges(ranges: &[(u32, u32)]) -> String {
    let mut out = String::new();
    for (position, &(start, end)) in ranges.iter().enumerate() {
        if position > 0 {
            out.push_str(", ");
        }
        if start == end {
            out.push_str(&start.to_string());
        } else {
            out.push_str(&start.to_string());
            out.push('-');
            out.push_str(&end.to_string());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    // ---------- 长度与尾位校验 ----------

    #[test]
    fn byte_len_is_ceil_div_8() {
        assert_eq!(Bitfield::byte_len(0), 0);
        assert_eq!(Bitfield::byte_len(1), 1);
        assert_eq!(Bitfield::byte_len(8), 1);
        assert_eq!(Bitfield::byte_len(9), 2);
        assert_eq!(Bitfield::byte_len(16), 2);
        assert_eq!(Bitfield::byte_len(17), 3);
    }

    #[test]
    fn length_mismatch_is_rejected() {
        // piece_count 10 需要 2 字节。
        match Bitfield::from_bytes(&[0xFF], 10) {
            Err(BitfieldError::Length {
                piece_count,
                expected,
                actual,
            }) => {
                assert_eq!(piece_count, 10);
                assert_eq!(expected, 2);
                assert_eq!(actual, 1);
            }
            other => panic!("期望 Length 错误，实际：{other:?}"),
        }
        assert!(matches!(
            Bitfield::from_bytes(&[0xFF, 0xC0, 0x00], 10),
            Err(BitfieldError::Length { .. })
        ));
        assert!(matches!(
            Bitfield::from_bytes(&[0x00], 0),
            Err(BitfieldError::Length { .. })
        ));
    }

    #[test]
    fn empty_bitfield_for_zero_pieces_is_valid() {
        let bitfield = Bitfield::from_bytes(&[], 0).expect("0 个 piece 的空位图应合法");
        assert_eq!(bitfield.piece_count(), 0);
        assert_eq!(bitfield.count(), 0);
        assert!(bitfield.ranges().is_empty());
        assert!(!bitfield.has(0));
    }

    #[test]
    fn tail_bits_must_be_zero() {
        // piece_count 10 → 末字节高 2 位有效（0xC0），低 6 位必须为 0。
        let ok = Bitfield::from_bytes(&[0xFF, 0xC0], 10).expect("尾位为 0 应合法");
        assert_eq!(ok.count(), 10);

        // 低 6 位任一为 1 → 拒绝。
        for bad_tail in [0x01u8, 0x20, 0x3F, 0x41, 0xFF] {
            assert!(
                matches!(
                    Bitfield::from_bytes(&[0x00, bad_tail], 10),
                    Err(BitfieldError::TailBits)
                ),
                "末字节 {bad_tail:#04x} 应被拒绝"
            );
        }

        // piece_count 是 8 的倍数时没有填充位，整个末字节都有效。
        assert!(Bitfield::from_bytes(&[0xFF], 8).is_ok());
        assert!(Bitfield::from_bytes(&[0xFF, 0xFF], 16).is_ok());
    }

    // ---------- 位序与访问 ----------

    #[test]
    fn msb_first_bit_order() {
        // piece 0 → byte0 的 bit7；piece 15 → byte1 的 bit0。
        let bitfield = Bitfield::from_bytes(&[0b1000_0000, 0b0000_0001], 16).expect("应合法");
        assert!(bitfield.has(0));
        for index in 1..15 {
            assert!(!bitfield.has(index), "piece {index} 应为 0");
        }
        assert!(bitfield.has(15));
        assert_eq!(bitfield.count(), 2);
    }

    #[test]
    fn set_and_count() {
        let mut bitfield = Bitfield::from_bytes(&[0; 2], 10).expect("应合法");
        assert_eq!(bitfield.count(), 0);
        bitfield.set(0);
        bitfield.set(9);
        assert_eq!(bitfield.count(), 2);
        assert!(bitfield.has(0));
        assert!(bitfield.has(9));
        assert_eq!(bitfield.as_bytes(), &[0x80, 0x40]);

        // 重复设置不改变计数。
        bitfield.set(0);
        assert_eq!(bitfield.count(), 2);
    }

    #[test]
    fn out_of_range_access_is_safe() {
        let mut bitfield = Bitfield::from_bytes(&[0; 2], 10).expect("应合法");
        assert!(!bitfield.has(10));
        assert!(!bitfield.has(u32::MAX));
        // 越界 set 应被忽略，不 panic 也不改变内容。
        bitfield.set(10);
        bitfield.set(u32::MAX);
        assert_eq!(bitfield.as_bytes(), &[0, 0]);
    }

    // ---------- ranges 与格式化 ----------

    #[test]
    fn ranges_single_bit() {
        let mut bitfield = Bitfield::from_bytes(&[0; 2], 16).expect("应合法");
        bitfield.set(3);
        assert_eq!(bitfield.ranges(), vec![(3, 3)]);
        assert_eq!(format_ranges(&bitfield.ranges()), "3");
    }

    #[test]
    fn ranges_full_byte() {
        let bitfield = Bitfield::from_bytes(&[0xFF], 8).expect("应合法");
        assert_eq!(bitfield.ranges(), vec![(0, 7)]);
        assert_eq!(format_ranges(&bitfield.ranges()), "0-7");
    }

    #[test]
    fn ranges_cross_byte() {
        // piece 6..=11：byte0 低 2 位 + byte1 高 4 位。
        let bitfield = Bitfield::from_bytes(&[0b0000_0011, 0b1111_0000], 16).expect("应合法");
        assert_eq!(bitfield.ranges(), vec![(6, 11)]);
        assert_eq!(format_ranges(&bitfield.ranges()), "6-11");
    }

    #[test]
    fn ranges_tail_partial_bits() {
        // piece_count 10，最后 2 个 piece（8、9）已拥有。
        let bitfield = Bitfield::from_bytes(&[0x00, 0xC0], 10).expect("应合法");
        assert_eq!(bitfield.ranges(), vec![(8, 9)]);
        assert_eq!(format_ranges(&bitfield.ranges()), "8-9");
    }

    #[test]
    fn ranges_all_ones() {
        let bitfield = Bitfield::from_bytes(&[0xFF, 0xC0], 10).expect("应合法");
        assert_eq!(bitfield.ranges(), vec![(0, 9)]);
        assert_eq!(format_ranges(&bitfield.ranges()), "0-9");
        assert_eq!(bitfield.count(), 10);
    }

    #[test]
    fn ranges_multiple_runs_matches_plan_example() {
        // piece 0-7、10、12-13 已拥有（piece_count 16）。
        // byte0 = 1111_1111；byte1：piece 8→bit7,9→bit6,10→bit5,11→bit4,12→bit3,13→bit2...
        // 10→0b0010_0000；12,13→0b0000_1100；合并 0b0010_1100 = 0x2C。
        let bitfield = Bitfield::from_bytes(&[0xFF, 0x2C], 16).expect("应合法");
        assert_eq!(bitfield.ranges(), vec![(0, 7), (10, 10), (12, 13)]);
        assert_eq!(format_ranges(&bitfield.ranges()), "0-7, 10, 12-13");
        assert_eq!(bitfield.count(), 11);
    }

    #[test]
    fn ranges_empty() {
        let bitfield = Bitfield::from_bytes(&[0, 0], 16).expect("应合法");
        assert!(bitfield.ranges().is_empty());
        assert_eq!(format_ranges(&bitfield.ranges()), "");
    }

    #[test]
    fn ranges_roundtrip_via_set() {
        // 从空位图逐位 set 后，ranges 与预期一致（跨字节、末尾部分位）。
        let mut bitfield = Bitfield::from_bytes(&[0; 3], 20).expect("应合法");
        for index in [0, 1, 2, 7, 8, 15, 19] {
            bitfield.set(index);
        }
        assert_eq!(bitfield.count(), 7);
        assert_eq!(bitfield.ranges(), vec![(0, 2), (7, 8), (15, 15), (19, 19)]);
        assert_eq!(format_ranges(&bitfield.ranges()), "0-2, 7-8, 15, 19");
    }
}
