//! Sparse per-hour terminal counts. Missing hours leave the planner without an estimate.
use crate::{Error, error};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Clone, Debug, Default)]
pub(crate) struct Frequencies(BTreeMap<u64, Arc<[(u16, u32)]>>);

impl Frequencies {
    pub fn get(&self, hour: u64) -> Option<&[(u16, u32)]> {
        self.0.get(&hour).map(AsRef::as_ref)
    }

    pub fn insert(&mut self, hour: u64, counts: BTreeMap<u16, u32>) -> bool {
        // Avoid spending more on a histogram than on the row index it advises.
        let rows: u64 = counts.values().map(|&n| u64::from(n)).sum();
        let bytes = 12 + 6 * counts.len();
        if counts.is_empty() || bytes > 64 * 1024 || bytes as u64 >= rows * 6 {
            return self.0.remove(&hour).is_some();
        }
        let entries: Arc<[(u16, u32)]> = counts.into_iter().collect();
        if self.get(hour) == Some(entries.as_ref()) {
            return false;
        }
        let replaced = self.0.insert(hour, entries).is_some();
        let mut size: usize = self.0.values().map(|v| 12 + 6 * v.len()).sum();
        while size > 64 * 1024 {
            let Some((_, entries)) = self.0.pop_first() else {
                break;
            };
            size -= 12 + 6 * entries.len();
        }
        replaced || self.0.contains_key(&hour)
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        for (&hour, counts) in &self.0 {
            bytes.extend_from_slice(&hour.to_le_bytes());
            bytes.extend_from_slice(&(counts.len() as u32).to_le_bytes());
            for &(id, count) in counts.iter() {
                bytes.extend_from_slice(&id.to_le_bytes());
                bytes.extend_from_slice(&count.to_le_bytes());
            }
        }
        bytes
    }

    pub fn read(mut input: &[u8]) -> Result<Self, Error> {
        if input.len() > 64 * 1024 {
            return Err(error("Terminal frequency directory exceeds budget"));
        }
        let mut hours = BTreeMap::new();
        while !input.is_empty() {
            let (header, tail) = input.split_at_checked(12).ok_or(Error::Incomplete)?;
            let hour = u64::from_le_bytes(header[..8].try_into().unwrap());
            let n = u32::from_le_bytes(header[8..].try_into().unwrap()) as usize;
            let (raw, rest) = tail
                .split_at_checked(n.checked_mul(6).ok_or(Error::Overflow)?)
                .ok_or(Error::Incomplete)?;
            let counts: Vec<_> = raw
                .chunks_exact(6)
                .map(|v| {
                    (
                        u16::from_le_bytes(v[..2].try_into().unwrap()),
                        u32::from_le_bytes(v[2..].try_into().unwrap()),
                    )
                })
                .collect();
            if counts.is_empty()
                || counts.iter().any(|&(id, count)| id == 0 || count == 0)
                || counts.windows(2).any(|v| v[0].0 >= v[1].0)
                || hours.insert(hour, counts.into()).is_some()
            {
                return Err(error("Invalid terminal frequencies"));
            }
            input = rest;
        }
        Ok(Self(hours))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn repeated_publication_and_oversized_hours_preserve_the_directory() -> Result<(), Error> {
        let mut frequencies = Frequencies::default();
        let counts = BTreeMap::from([(2, 120), (8, 22)]);
        assert!(frequencies.insert(0, counts.clone()));
        assert!(!frequencies.insert(0, counts));
        let encoded = frequencies.encode();
        assert!(!frequencies.insert(1, (1..=12_000).map(|id| (id, 10)).collect()));
        assert_eq!(frequencies.encode(), encoded);
        let restored = Frequencies::read(&encoded)?;
        assert_eq!(restored.get(0), Some([(2, 120), (8, 22)].as_slice()));
        assert!(Frequencies::read(&encoded[..encoded.len() - 1]).is_err());
        assert!(frequencies.insert(0, BTreeMap::from([(2, 1)])));
        assert!(frequencies.get(0).is_none());
        Ok(())
    }
}
