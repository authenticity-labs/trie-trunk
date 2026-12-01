//! Demand collection for native Beds. A reader requests a PAC only after its
//! hour and record selections survive pruning. All row evaluation stays local.
mod strings;

use trunk_uuid_index::positional::FileExt;
use crate::{Node, Result, ingress::suffix, origin::Client};
use data_seeds::{
    MemoryBudget, TIME_HOUR_MS, TimeTrie,
    reader::Storage as ReadStorage,
    registration::Packs,
    replication::{Replica, Window},
    writer::NativeFiles,
};
use std::{
    collections::HashMap,
    fs::{self, File},
    io,
    path::PathBuf,
    sync::Arc,
};
use trie_trunk_taxonomy::registration::Route;

pub(crate) const MAX_PACK: usize = 32 << 20;

struct ReplicaFiles {
    files: NativeFiles,
    path: PathBuf,
    time: Arc<TimeTrie>,
    layout: Replica,
    scope: Packs,
    footer: pil_codec::r#box::Box<'static>,
    _footer_charge: data_seeds::MemoryLease,
    route: Route,
    client: Client,
    origin: String,
    budget: MemoryBudget,
}

impl Node {
    pub(crate) fn query_storage(
        &self,
        files: NativeFiles,
        origin: Option<String>,
        path: PathBuf,
        publication: (pil_codec::r#box::Box<'static>, u64, data_seeds::MemoryLease),
        scope: &Packs,
        route: Route,
        time: Arc<TimeTrie>,
    ) -> Result<Arc<dyn ReadStorage>> {
        if let Some(origin) = origin {
            let (footer, length, charge) = publication;
            return Ok(Arc::new(ReplicaFiles {
                files,
                path,
                time,
                layout: scope.reconstruct(length, footer.len() as u64)?,
                scope: scope.reader_scope(),
                footer,
                _footer_charge: charge,
                route,
                client: self.origin.clone(),
                origin,
                budget: self.memory.clone(),
            }));
        }
        Ok(Arc::new(files))
    }
}

impl ReplicaFiles {
    fn resident(&self,id:u64,address:u64,hour:u64)->Result<bool>{
        let pinned=self.files.0.get(&id).ok_or("Missing Beds handle")?;
        let generation=crate::presentation::hex(&self.time.header().generation);
        let pending=suffix(&self.path,&format!(".{generation}.{hour}.collecting"));
        let mut prefix=[0;data_seeds::pack::MAX_PREFIX];
        let n=self.footer.next_address().checked_sub(address).ok_or("PAC outside Beds")?.min(prefix.len() as u64) as usize;
        pinned.read_exact_at(&mut prefix[..n],address)?;
        Ok(prefix[..n].iter().any(|&b|b!=0) && !pending.try_exists()?)
    }
    fn prepare(&self, id: u64, address: u64, hour: u64) -> Result<()> {
        let pinned = self.files.0.get(&id).ok_or("Missing Beds handle")?;
        let generation = crate::presentation::hex(&self.time.header().generation);
        let pending = suffix(&self.path, &format!(".{generation}.{hour}.collecting"));
        // Check the intent after reading the prefix. If a writer published in
        // between, its body is durable and the actual reader can start safely.
        if self.resident(id,address,hour)? {
            return Ok(());
        }
        // Independent open-file descriptions serialize concurrent fills of the
        // same datastore. A descriptor clone would share the lock with its owner.
        let writable = File::options().read(true).write(true).open(&self.path)?;
        if crate::platform::identity(&writable)? != crate::platform::identity(pinned)? {
            return Err("Replica Beds changed during query".into());
        }
        #[cfg(unix)]
        writable.lock()?;
        // A Windows byte-range lock on Beds would also block the pinned reader.
        #[cfg(windows)]
        let _fill_lock = {
            let lock = crate::ingress::file(&crate::ingress::suffix(&self.path, ".fill.lock"))?;
            lock.lock()?;
            lock
        };
        if self.resident(id,address,hour)? {
            return Ok(());
        }

        let mut writes = self.collect(id, address, hour)?;
        let directory = self.path.parent().ok_or("Missing Beds directory")?;
        // The native Time file pins placements. A durable intent distinguishes
        // a partially written PAC from a pre-existing resident one after restart.
        File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(&pending)?
            .sync_all()?;
        crate::sync_directory(directory)?;
        let mut writer = NativeFiles(HashMap::from([(id, writable)]));
        while !writes.poll(&mut writer, 32, 1 << 20)?.ready {}
        fs::remove_file(pending)?;
        crate::sync_directory(directory)?;
        Ok(())
    }
    fn dictionary(&self, plain: &[u8]) -> Result<Vec<(usize, String)>> {
        let ids = pil_codec::api::required_strings(plain)?;
        if ids.iter().all(|&id| self.footer.string(id).is_some()) {
            return Ok(Vec::new());
        }
        let generation = crate::presentation::hex(&self.time.header().generation);
        let path = suffix(&self.path, &format!(".{generation}.strings"));
        let (resident, absent): (Vec<_>, Vec<_>) = ids
            .into_iter()
            .partition(|&id| self.footer.string(id).is_some());
        let mut entries = resident
            .into_iter()
            .map(|id| (id, self.footer.string(id).unwrap().to_owned()))
            .collect::<Vec<_>>();
        let cached = strings::resolve(
            &path,
            &absent,
            |batch| {
                self.client
                    .strings(&self.origin, &self.route, &generation, batch, &self.budget)
            },
            |sparse| {
                // Resolve the header with the codec before committing any new
                // ordinal. Mixed PACs can carry a different digest per binding.
                let mut scope = self.scope.reader_scope();
                scope.strings(entries.iter().chain(sparse).cloned().collect())?;
                Ok(scope.verify_header(plain, &self.budget)?)
            },
        )?;
        entries.extend(cached);
        Ok(entries)
    }

    fn collect(&self, id: u64, address: u64, hour: u64) -> Result<data_seeds::writer::WriteCursor> {
        let end = hour + TIME_HOUR_MS;
        let header = self.time.header();
        let mut next = self.footer.next_address();
        if end < header.sealed {
            for leaf in self.time.range(end, header.sealed)? {
                let leaf = leaf?;
                if leaf.count > 0 {
                    next = leaf.beds;
                    break;
                }
            }
        }
        let capacity = usize::try_from(
            next.checked_sub(address)
                .ok_or("Unordered Beds placements")?,
        )?
        .min(MAX_PACK);
        let (received, wire) = self.client.pack(
            &self.origin,
            &self.route,
            header,
            hour,
            &self.layout,
            MAX_PACK,
            &self.budget,
        )?;
        let compressed = pil_codec::pac_envelope::Control::read(received.bytes()[0])?.compressed;
        let (limit, expansion) = if compressed {
            let (limit, lease) = self.budget.reserve_pack_expansion(capacity)?;
            (limit, Some(lease))
        } else {
            (capacity, None)
        };
        let verified = received.plain_for_write(limit)?;
        let bound = self
            .scope
            .with_strings(self.dictionary(verified.bytes())?)?;
        let pack = verified.resolve(bound.as_ref().unwrap_or(&self.scope), capacity)?;
        if pack.hour()? != Some(hour) || pack.stored_bytes().len() > capacity {
            return Err("Origin PAC does not fit the selected hour".into());
        }
        let mut collection = self.layout.collect(
            self.time.clone(),
            vec![hour..end],
            Window {
                generation: header.generation,
                retained: header.first,
                sealed: header.sealed,
            },
        )?;
        let mut batch = self.layout.batch(id, &self.budget, 2);
        drop((wire, expansion)); // The batch takes over admission of the opened PAC.
        collection.load(&mut batch, pack)?;
        collection.finish()?;
        Ok(batch.start()?)
    }
}

impl ReadStorage for ReplicaFiles {
    fn pack_resident(&self,id:u64,address:u64,hour:u64)->io::Result<bool>{
        self.resident(id,address,hour).map_err(io::Error::other)
    }
    fn cached_box_string_matches(&self, value: &str, equal: bool) -> bool {
        let generation = crate::presentation::hex(&self.time.header().generation);
        let path = suffix(&self.path, &format!(".{generation}.strings"));
        strings::contains(&path, value, equal).unwrap_or(false)
    }

    fn read_at(&self, file: u64, offset: u64, target: &mut [u8]) -> io::Result<usize> {
        self.files.read_at(file, offset, target)
    }

    fn box_strings(&self, plain: &[u8]) -> io::Result<Vec<(usize, String)>> {
        self.dictionary(plain).map_err(io::Error::other)
    }

    fn prepare_pack(&self, file: u64, address: u64, hour: u64) -> io::Result<()> {
        self.prepare(file, address, hour)
            .map_err(|err| io::Error::other(format!("Could not read Beds hour {hour}: {err}")))
    }
}
