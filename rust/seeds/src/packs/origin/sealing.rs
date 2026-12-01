use super::Writer;
use crate::registration::{DEFINITION_HEADER, Storage};
use crate::{Error, Field, SeedDefinition, SeedPack, TIME_HOUR_MS, doc, integrity};

const HOUR: u64 = 480_000 * TIME_HOUR_MS;

fn hash(mut x: u64) -> u64 {
    // SplitMix64 finalizer. Identical reproducible entropy for both encoders.
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

fn rows(
    def: &SeedDefinition,
    hour: u64,
    n: usize,
    vocabulary: usize,
) -> Result<Vec<Vec<u8>>, Error> {
    let mut rows = Vec::with_capacity(n);
    for i in 0..n {
        let t = hour + i as u64 * TIME_HOUR_MS / n as u64;
        let bits = hash(t);
        let mut id = [0; 10];
        id[..8].copy_from_slice(&bits.to_le_bytes());
        id[8..].copy_from_slice(&(hash(bits) as u16).to_le_bytes());
        // For two events, show a true duplicate beside a singleton control.
        let key = match (vocabulary, n) {
            (0, 2) => t,
            (0, _) => hour + (i % (n / 2)) as u64,
            (_, 2) => 0,
            _ => bits % vocabulary as u64,
        };
        let message = format!(
            "pressure outside calibration band on channel {:016x}",
            hash(key)
        );
        let mut row = def.seed();
        row.set_uint(0, t)?
            .set_byte_string(1, &id)?
            .set_uint(2, bits % 70000)?
            .set_text_string(3, &message)?;
        row.cap()?;
        rows.push(row.bytes()?.into_owned());
    }
    Ok(rows)
}

fn fill<'a>(def: &'a SeedDefinition, hour: u64, rows: &[Vec<u8>]) -> Result<SeedPack<'a>, Error> {
    let mut pack = def.fill(rows.len())?;
    pack.register(1, def.prescription())?;
    pack.hour(hour)?;
    pack.header(DEFINITION_HEADER, 1u16.to_le_bytes())?;
    pack.header(integrity::HEADER, [0; 4])?;
    for row in rows {
        pack.load(row.as_slice())?;
    }
    Ok(pack)
}

#[test]
fn monthly_candidates_pay_for_their_stored_bytes() -> Result<(), Error> {
    let def = SeedDefinition::prescribe(
        &doc::new("sample")
            .field(Field::new("time").r#type("uint").size(6))
            .field(Field::new("id").r#type("bytes").size(10))
            .field(Field::new("duration").r#type("uint").size(4))
            .field(Field::new("message").r#type("tstr"))
            .sign()?,
    )?;
    for (n, vocabulary, worthwhile) in [(10_000, 8, false), (100_000, 512, true)] {
        let data = rows(&def, HOUR, n, vocabulary)?;
        let candidates = (0..vocabulary)
            .map(|key| {
                format!(
                    "pressure outside calibration band on channel {:016x}",
                    hash(key as u64)
                )
                .into_boxed_str()
            })
            .collect();
        let mut plain = Writer::new(&[])?;
        let mut reviewed = Writer::new(&[])?;
        for writer in [&mut plain, &mut reviewed] {
            writer.compression(Storage::Pack.compression().unwrap())?;
        }
        plain.append(fill(&def, HOUR, &data)?)?;
        reviewed.selected(fill(&def, HOUR, &data)?, &candidates)?;
        assert_eq!(reviewed.container.has_common_strings(), worthwhile);
        let before = plain.commit()?.length;
        let after = reviewed.commit()?.length;
        if worthwhile {
            assert!(after < before);
        } else {
            assert_eq!(plain.bytes()?, reviewed.bytes()?);
        }
    }
    Ok(())
}
