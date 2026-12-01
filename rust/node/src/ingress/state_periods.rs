//! The origin checkpoints statistical evidence alongside each committed hour.
//! Leaf identities are append-only. Evidence, in contrast, must be applied once.
use super::{Result, TimeTrie, atomic, bounded, fs, suffix, sync_directory};
use data_seeds::statistics::StatePeriods;
use std::path::Path;

const MAX_BYTES: usize = 64 << 20;

pub(super) fn load(prefix: &Path) -> Result<StatePeriods> {
    let path = suffix(prefix, ".state-stats");
    if !path.try_exists()? {
        return Ok(StatePeriods::default());
    }
    let bytes = bounded(&path, MAX_BYTES)?;
    let (_, periods): (u64, StatePeriods) = ciborium::from_reader(bytes.as_slice())?;
    Ok(periods)
}

pub(super) fn stage(prefix: &Path, hour: u64, periods: &StatePeriods) -> Result<()> {
    let mut bytes = Vec::new();
    ciborium::into_writer(&(hour, periods), &mut bytes)?;
    if bytes.len() > MAX_BYTES {
        return Err("State statistics exceed the node metadata limit".into());
    }
    atomic(&suffix(prefix, ".state-stats.next"), &bytes)
}

pub(super) fn publish(prefix: &Path) -> Result<()> {
    fs::rename(
        suffix(prefix, ".state-stats.next"),
        suffix(prefix, ".state-stats"),
    )?;
    Ok(sync_directory(
        prefix.parent().ok_or("Missing resource directory")?,
    )?)
}

pub(super) fn recover(prefix: &Path, time: &TimeTrie) -> Result<()> {
    let next = suffix(prefix, ".state-stats.next");
    if !next.try_exists()? {
        return Ok(());
    }
    let bytes = bounded(&next, MAX_BYTES)?;
    let (hour, _): (u64, StatePeriods) = ciborium::from_reader(bytes.as_slice())?;
    if hour < time.header().sealed && time.leaf(hour)?.is_some_and(|slot| slot.count > 0) {
        publish(prefix)
    } else {
        // The spool still owns these records. Replay recomputes from the last committed period.
        fs::remove_file(next)?;
        Ok(sync_directory(
            prefix.parent().ok_or("Missing resource directory")?,
        )?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use data_seeds::{TIME_HOUR_MS, TimeLeaf};

    #[test]
    fn recover_only_counts_a_published_populated_hour() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let prefix = temp.path().join("reading");
        let at = 1_800_000_000_000;
        let next = at + TIME_HOUR_MS;
        let time = TimeTrie::create(at, [7; 16], 0)?;
        let periods = StatePeriods::default();
        stage(&prefix, at, &periods)?;
        recover(&prefix, &time)?;
        assert!(!suffix(&prefix, ".state-stats").exists());
        let committed = time.publish(
            next,
            Some(TimeLeaf {
                hour: at,
                start: 0,
                end: 2,
                count: 1,
                packs: 0,
                beds: 0,
            }),
        )?;
        stage(&prefix, at, &periods)?;
        recover(&prefix, &committed)?;
        let published = fs::read(suffix(&prefix, ".state-stats"))?;
        stage(&prefix, next, &periods)?;
        recover(&prefix, &committed.publish(next + TIME_HOUR_MS, None)?)?;
        assert_eq!(fs::read(suffix(&prefix, ".state-stats"))?, published);
        assert!(!suffix(&prefix, ".state-stats.next").exists());
        Ok(())
    }
}
