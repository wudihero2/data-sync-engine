use crate::{Error, Result};
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Chunk<T> {
    Range { lower: Option<T>, upper: Option<T> },
    Null,
}
impl<T: Ord> Chunk<T> {
    pub fn contains(&self, key: Option<&T>) -> bool {
        match (self, key) {
            (Self::Null, None) => true,
            (Self::Range { lower, upper }, Some(k)) => {
                lower.as_ref().is_none_or(|l| k >= l) && upper.as_ref().is_none_or(|u| k < u)
            }
            _ => false,
        }
    }
}
/// Build gapless half-open chunks from boundaries that are already ordered in the
/// source database's native comparison order (e.g. Oracle `AL16UTF16` or legacy charset
/// binary order, which can differ from Rust UTF-8 `Ord`). Deduplicates consecutive
/// duplicates only without re-sorting.
pub fn from_ordered_samples<T: PartialEq + Clone>(
    samples: &[T],
    include_null: bool,
) -> Vec<Chunk<T>> {
    let mut boundaries = samples.to_vec();
    boundaries.dedup();
    let mut chunks = Vec::new();
    let mut lower = None;
    for boundary in boundaries {
        chunks.push(Chunk::Range {
            lower,
            upper: Some(boundary.clone()),
        });
        lower = Some(boundary);
    }
    chunks.push(Chunk::Range { lower, upper: None });
    if include_null {
        chunks.push(Chunk::Null);
    }
    chunks
}

pub fn from_samples<T: Ord + Clone>(samples: &[T], include_null: bool) -> Result<Vec<Chunk<T>>> {
    if samples.windows(2).any(|w| w[0] > w[1]) {
        return Err(Error::InvalidInput("samples must be sorted".into()));
    }
    Ok(from_ordered_samples(samples, include_null))
}
#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    #[test]
    fn duplicates_and_empty() {
        assert_eq!(from_samples(&[1, 1, 2], true).unwrap().len(), 4);
        assert_eq!(from_samples::<i32>(&[], false).unwrap().len(), 1);
        assert!(from_samples(&[2, 1], false).is_err());
    }
    proptest! { #[test] fn partition(mut samples in proptest::collection::vec(any::<i32>(),0..100), key in any::<i32>()) {
        samples.sort_unstable(); let chunks=from_samples(&samples,true).unwrap();
        for k in samples.iter().chain([&key,&i32::MIN,&i32::MAX]) {
            prop_assert_eq!(chunks.iter().filter(|c|c.contains(Some(k))).count(),1);
        }
        prop_assert_eq!(chunks.iter().filter(|c|c.contains(None)).count(),1);
    } }
}
