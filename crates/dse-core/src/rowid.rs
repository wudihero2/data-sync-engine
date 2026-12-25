//! Oracle extended ROWID arithmetic for snapshot split cuts (design 7.2, GSS).
//!
//! An extended ROWID is 18 characters of Oracle's base64 alphabet (`A-Z a-z 0-9 + /`, in that
//! value order): data object number (6), relative file number (3), block number (6) and row
//! slot (3), each big-endian. Oracle compares ROWIDs by these fields in that order, which is
//! the same as comparing the strings character by character by base64 value (not ASCII).
//!
//! The cut points GSS needs are block boundaries: `(obj, file, block, row 0)` is not above any
//! row of that block. [`RowIdCoord::linear`] packs file and block into one number,
//! `file * 2^22 + block` (the smallfile layout: 10 file bits, 22 block bits; a bigfile
//! tablespace stores its 32-bit block number in the same two fields), so a ROWID range of one
//! data object is a range of linear block numbers. A synthetic bound for a block that holds no
//! row of the table is still a valid `CHARTOROWID` bound: the range scan just finds no row there.

use std::cmp::Ordering;

/// Bits of the block field in the linear block number.
pub const BLOCK_BITS: u32 = 22;
/// Largest relative file number of the smallfile layout.
pub const MAX_FILE: u64 = (1 << 10) - 1;
/// Largest linear block number (`file * 2^22 + block`).
pub const MAX_LINEAR: u64 = (1 << 32) - 1;

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn digit(b: u8) -> Option<u64> {
    Some(u64::from(match b {
        b'A'..=b'Z' => b - b'A',
        b'a'..=b'z' => 26 + (b - b'a'),
        b'0'..=b'9' => 52 + (b - b'0'),
        b'+' => 62,
        b'/' => 63,
        _ => return None,
    }))
}

fn field(s: &[u8]) -> Option<u64> {
    s.iter()
        .try_fold(0u64, |acc, b| Some(acc * 64 + digit(*b)?))
}

fn push_field(out: &mut String, mut v: u64, width: usize) {
    let mut buf = vec![b'A'; width];
    for slot in buf.iter_mut().rev() {
        *slot = ALPHABET[(v % 64) as usize];
        v /= 64;
    }
    out.push_str(std::str::from_utf8(&buf).expect("base64 alphabet is ASCII"));
}

/// Decoded fields of an extended ROWID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RowIdCoord {
    pub obj: u64,
    pub file: u64,
    pub block: u64,
    pub row: u64,
}

impl RowIdCoord {
    /// Decode an 18-character extended ROWID; `None` for anything else.
    pub fn parse(s: &str) -> Option<Self> {
        let b = s.as_bytes();
        if b.len() != 18 {
            return None;
        }
        Some(Self {
            obj: field(&b[0..6])?,
            file: field(&b[6..9])?,
            block: field(&b[9..15])?,
            row: field(&b[15..18])?,
        })
    }

    /// The 18-character extended ROWID text.
    pub fn encode(&self) -> String {
        let mut out = String::with_capacity(18);
        push_field(&mut out, self.obj, 6);
        push_field(&mut out, self.file, 3);
        push_field(&mut out, self.block, 6);
        push_field(&mut out, self.row, 3);
        out
    }

    /// `file * 2^22 + block`, or `None` when the fields do not fit the smallfile layout.
    pub fn linear(&self) -> Option<u64> {
        (self.file <= MAX_FILE && self.block < (1 << BLOCK_BITS))
            .then_some((self.file << BLOCK_BITS) | self.block)
    }

    /// Row 0 of linear block `linear` in data object `obj`: the lowest ROWID of that block.
    pub fn block_start(obj: u64, linear: u64) -> Self {
        Self {
            obj,
            file: linear >> BLOCK_BITS,
            block: linear & ((1 << BLOCK_BITS) - 1),
            row: 0,
        }
    }
}

/// Oracle's ROWID order on the text form (base64 value order, character by character).
pub fn cmp_rowid_text(a: &str, b: &str) -> Ordering {
    for (x, y) in a.bytes().zip(b.bytes()) {
        let rank = |c: u8| digit(c).unwrap_or(64 + u64::from(c));
        let ord = rank(x).cmp(&rank(y));
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn known_rowid_round_trips() {
        let r = RowIdCoord::parse("AAAS1aAAEAAAAADAAA").unwrap();
        assert_eq!(
            (r.obj, r.file, r.block, r.row),
            (0x12d5a, 4, 3, 0),
            "AAAS1a = 77146, file 4, block 3"
        );
        assert_eq!(r.encode(), "AAAS1aAAEAAAAADAAA");
        assert_eq!(r.linear(), Some((4 << 22) | 3));
        assert!(RowIdCoord::parse("AAAS1aAAEAAAAADAA").is_none());
        assert!(RowIdCoord::parse("AAAS1aAAEAAAAADAA-").is_none());
    }

    fn coord() -> impl Strategy<Value = RowIdCoord> {
        (
            0u64..(1 << 32),
            0u64..=MAX_FILE,
            0u64..(1 << BLOCK_BITS),
            0u64..(1 << 16),
        )
            .prop_map(|(obj, file, block, row)| RowIdCoord {
                obj,
                file,
                block,
                row,
            })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2000))]

        /// Encoding is lossless and the text order is the field order.
        #[test]
        fn text_order_is_field_order(a in coord(), b in coord()) {
            let (ta, tb) = (a.encode(), b.encode());
            prop_assert_eq!(RowIdCoord::parse(&ta), Some(a));
            prop_assert_eq!(cmp_rowid_text(&ta, &tb), a.cmp(&b));
        }

        /// Within one data object, linear block order is ROWID order, and a block start is
        /// not above any ROWID of its block and above every ROWID of earlier blocks.
        #[test]
        fn block_start_bounds_its_block(a in coord(), b in coord()) {
            let la = a.linear().unwrap();
            let start = RowIdCoord::block_start(b.obj, la);
            prop_assert_eq!(start.linear(), Some(la));
            let same_obj = RowIdCoord { obj: b.obj, ..a };
            prop_assert!(start <= same_obj);
            let lb = b.linear().unwrap();
            prop_assert_eq!(lb < la, b < start);
        }
    }
}
