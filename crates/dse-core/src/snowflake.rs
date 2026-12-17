//! Positive BIGINT IDs: 41 millisecond bits, 10 worker bits, 12 sequence bits.
//! Supply milliseconds since a deployment epoch. Rollback and sequence exhaustion
//! advance logical time; callers must keep worker numbers unique across generators.
use crate::{Error, Result};
pub struct Snowflake {
    worker: u16,
    last: Option<(u64, u16)>,
}
impl Snowflake {
    pub fn new(worker: u16) -> Result<Self> {
        if worker >= 1024 {
            return Err(Error::Overflow);
        }
        Ok(Self { worker, last: None })
    }
    pub fn next(&mut self, now_ms: u64) -> Result<u64> {
        let (time, sequence) = match self.last {
            Some((last, sequence)) if now_ms <= last => {
                if sequence == 4095 {
                    (last.checked_add(1).ok_or(Error::Overflow)?, 0)
                } else {
                    (last, sequence + 1)
                }
            }
            _ => (now_ms, 0),
        };
        if time >= 1 << 41 {
            return Err(Error::Overflow);
        }
        self.last = Some((time, sequence));
        Ok((time << 22) | (u64::from(self.worker) << 12) | u64::from(sequence))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    #[test]
    fn exhaustion_and_rollback() {
        let mut g = Snowflake::new(7).unwrap();
        let mut last = g.next(10).unwrap();
        for _ in 0..9000 {
            let next = g.next(0).unwrap();
            assert!(next > last);
            last = next;
        }
        assert!(Snowflake::new(1024).is_err());
        assert!(g.next(1 << 41).is_err());
    }
    proptest! { #[test] fn monotonic(times in proptest::collection::vec(0u64..100000,1..1000), worker in 0u16..1024) {
        let mut g=Snowflake::new(worker).unwrap(); let ids: Vec<_>=times.into_iter().map(|t|g.next(t).unwrap()).collect();
        prop_assert!(ids.windows(2).all(|w|w[0]<w[1]));
    } }
}
