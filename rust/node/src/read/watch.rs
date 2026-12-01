//! A vnode watch lets a warm native cursor check its complete dependency set
//! with one nonblocking poll. Missing files are covered by their directories.
//! If a watch cannot be installed, callers use normal file-version checks.
use super::cache::Files;
use std::path::Path;

#[cfg(target_os = "macos")]
pub(super) use macos::Watch;

#[cfg(not(target_os = "macos"))]
pub(super) struct Watch;
#[cfg(not(target_os = "macos"))]
impl Watch {
    pub(super) fn new(_: &Path, _: &Files, _: &[String]) -> Option<Self> {
        None
    }
    pub(super) fn clean(&self) -> bool {
        false
    }
}

#[cfg(target_os = "macos")]
mod macos {
    use super::*;
    use rustix::{
        event::kqueue::{Event, EventFilter, EventFlags, VnodeEvents, kevent, kqueue},
        event::{FdSetElement, Timespec, fd_set_insert, fd_set_num_elements, select},
        fd::{AsRawFd, OwnedFd},
        fs::{Mode, OFlags, open},
        io::{Errno, FdFlags, fcntl_setfd},
    };
    use std::{
        collections::BTreeMap,
        path::{Component, PathBuf},
        time::Duration,
    };

    pub(in crate::read) struct Watch {
        // The queue must close before any descriptors registered with it.
        queue: OwnedFd,
        paths: BTreeMap<PathBuf, OwnedFd>,
    }

    impl Watch {
        pub(in crate::read) fn new(root: &Path, files: &Files, scope: &[String]) -> Option<Self> {
            let queue = kqueue().ok()?;
            fcntl_setfd(&queue, FdFlags::CLOEXEC).ok()?;
            let mut watch = Self {
                queue,
                paths: BTreeMap::new(),
            };
            let mut config = PathBuf::new();
            for (depth, name) in std::iter::once("trunk")
                .chain(scope.iter().map(String::as_str))
                .enumerate()
            {
                if depth > 0 {
                    config.push(name);
                }
                watch
                    .cover(root, &config.join(format!("{name}.conf")))
                    .ok()?;
            }
            for file in [&files.time, &files.index, &files.data, &files.leaves] {
                watch.cover(root, Path::new(file)).ok()?;
            }
            Some(watch)
        }

        fn cover(&mut self, root: &Path, relative: &Path) -> Result<(), Errno> {
            let mut path = root.to_owned();
            if !self.add(&path)? {
                return Err(Errno::NOENT);
            }
            for component in relative.components() {
                let Component::Normal(name) = component else {
                    return Err(Errno::INVAL);
                };
                path.push(name);
                if !self.add(&path)? {
                    break;
                }
            }
            Ok(())
        }

        fn add(&mut self, path: &Path) -> Result<bool, Errno> {
            if self.paths.contains_key(path) {
                return Ok(true);
            }
            let fd = match open(
                path,
                OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC | OFlags::NOFOLLOW,
                Mode::empty(),
            ) {
                Err(Errno::NOENT) => return Ok(false),
                other => other?,
            };
            let flags = VnodeEvents::WRITE
                | VnodeEvents::EXTEND
                | VnodeEvents::ATTRIBUTES
                | VnodeEvents::LINK
                | VnodeEvents::RENAME
                | VnodeEvents::DELETE
                | VnodeEvents::REVOKE;
            let fd = self.paths.entry(path.to_owned()).or_insert(fd);
            let change = Event::new(
                EventFilter::Vnode {
                    vnode: fd.as_raw_fd(),
                    flags,
                },
                EventFlags::ADD,
                std::ptr::null_mut(),
            );
            // SAFETY: paths owns this descriptor until after queue is dropped.
            unsafe {
                kevent(
                    &self.queue,
                    &[change],
                    &mut [] as &mut [Event],
                    Some(Duration::ZERO),
                )?;
            }
            Ok(true)
        }

        pub(in crate::read) fn clean(&self) -> bool {
            // The cache lock serializes observers. The first event (or error)
            // evicts the entry before any other cursor can use this watch.
            let fd = self.queue.as_raw_fd();
            let mut read = vec![FdSetElement::default(); fd_set_num_elements(1, fd + 1)];
            fd_set_insert(&mut read, fd);
            // A readable kqueue has pending changes. Testing readiness leaves
            // the notification available until the binding is evicted.
            // SAFETY: self owns the only descriptor included in the read set.
            matches!(
                unsafe {
                    select(
                        fd + 1,
                        Some(&mut read),
                        None,
                        None,
                        Some(&Timespec::default()),
                    )
                },
                Ok(0)
            )
        }
    }
}
