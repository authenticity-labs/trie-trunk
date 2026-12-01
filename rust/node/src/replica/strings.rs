//! Sparse ordinal lookup for one resource and BOX generation. Only entries
//! validated against the PAC's dictionary digest may become durable.
use crate::{Result, origin::STRING_BATCH};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::path::Path;

pub(super) fn contains(path: &Path, text: &str, equal: bool) -> Result<bool> {
    if !path.try_exists()? {
        return Ok(false);
    }
    let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let key = pil_codec::text::fold(text);
    let mut stmt = db.prepare("SELECT value FROM strings")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let value = row.get_ref(0)?.as_str()?;
        if if equal { pil_codec::text::compare(value, &key).is_eq() } else { pil_codec::text::contains(value, &key) } {
            return Ok(true);
        }
    }
    Ok(false)
}

fn lookup(db: &Connection, ids: &[usize]) -> Result<(Vec<(usize, String)>, Vec<usize>)> {
    let mut find = db.prepare_cached("SELECT value FROM strings WHERE ordinal = ?1")?;
    let mut entries = Vec::new();
    let mut missing = Vec::new();
    for &id in ids {
        match find
            .query_row([u32::try_from(id)?], |row| row.get(0))
            .optional()?
        {
            Some(value) => entries.push((id, value)),
            None => missing.push(id),
        }
    }
    Ok((entries, missing))
}

pub(super) fn resolve(
    path: &Path,
    ids: &[usize],
    mut fetch: impl FnMut(&[usize]) -> Result<Vec<(usize, String)>>,
    verify: impl FnOnce(&[(usize, String)]) -> Result<()>,
) -> Result<Vec<(usize, String)>> {
    let mut db = Connection::open(path)?;
    db.pragma_update(None, "synchronous", "FULL")?;
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS strings (ordinal INTEGER PRIMARY KEY, value TEXT NOT NULL)",
    )?;
    let (entries, missing) = lookup(&db, ids)?;
    if missing.is_empty() {
        return Ok(entries);
    }
    // A second reader may have filled the same ordinals since the first lookup.
    drop(entries);
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let (mut entries, missing) = lookup(&tx, ids)?;
    for batch in missing.chunks(STRING_BATCH) {
        let additions = fetch(batch)?;
        let mut insert =
            tx.prepare_cached("INSERT INTO strings (ordinal, value) VALUES (?1, ?2)")?;
        for (id, text) in &additions {
            insert.execute(params![u32::try_from(*id)?, text])?;
        }
        entries.extend(additions);
    }
    if !missing.is_empty() {
        verify(&entries)?;
    }
    tx.commit()?;
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fetches_only_gaps_and_rolls_back_every_page_on_failure() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("test.strings");
        let rows = |ids: &[usize]| ids.iter().map(|&id| (id, format!("value {id}"))).collect();
        resolve(&file, &[1, 8], |ids| Ok(rows(ids)), |_| Ok(()))?;
        let ids: Vec<_> = (0..STRING_BATCH + 4).collect();
        let expected: Vec<_> = ids
            .iter()
            .copied()
            .filter(|id| ![1, 8].contains(id))
            .collect();
        let mut pages = Vec::new();
        assert!(
            resolve(
                &file,
                &ids,
                |page| {
                    pages.push(page.to_vec());
                    Ok(rows(page))
                },
                |_| Err("invalid dictionary digest".into())
            )
            .is_err()
        );
        assert_eq!(pages, expected.chunks(STRING_BATCH).collect::<Vec<_>>());

        let mut retried = Vec::new();
        resolve(
            &file,
            &ids,
            |page| {
                retried.extend_from_slice(page);
                Ok(rows(page))
            },
            |_| Ok(()),
        )?;
        assert_eq!(retried, expected);
        resolve(
            &file,
            &ids,
            |_| panic!("warm cache fetched from origin"),
            |_| panic!("warm cache wrote entries"),
        )?;
        Ok(())
    }
}
