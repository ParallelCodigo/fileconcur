//! Replacement-aware path leases and opt-in striped range coordination.
use crate::{
    LockStats, PathReadLease, PathWriteLease, RangeReadLease, RangeWriteLease, checked_end,
    coordination, invalid,
    locking::{Attempt, Guard, Policy, Wait},
    options::{Layout, MAX_STRIPES},
    read_exact, write_all, write_regions,
};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, ErrorKind},
    ops::Range,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
    time::Duration,
};

/// The locking protocol must be identical for every cooperating caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum LockProtocol {
    /// Compatible with SharedFile 0.1.x (provided data is never replaced while such handles exist).
    Native,
    /// Uses Injekt2's exact persistent .injekt-lock sidecar. No range leases.
    Injekt,
    /// Hashed stripes (default 32 × 64 KiB), incompatible with Native and Injekt.
    Striped,
}
impl LockProtocol {
    fn suffix(self) -> &'static str {
        match self {
            Self::Native => ".fileconcur-lock",
            Self::Injekt => ".injekt-lock",
            Self::Striped => ".fileconcur-range-lock",
        }
    }
}
pub(crate) fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let mut n = path.as_os_str().to_os_string();
    n.push(suffix);
    n.into()
}
pub(crate) fn canonical(path: &Path) -> io::Result<PathBuf> {
    match path.canonicalize() {
        Ok(p) => Ok(p),
        Err(e) if e.kind() == ErrorKind::NotFound => {
            if fs::symlink_metadata(path).is_ok() {
                return Err(e);
            }
            let name = path
                .file_name()
                .ok_or_else(|| invalid("missing filename"))?;
            let parent = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            Ok(parent.canonicalize()?.join(name))
        }
        Err(e) => Err(e),
    }
}
pub(crate) fn reserved(path: &Path) -> bool {
    let p = path
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .to_ascii_lowercase();
    p.ends_with(".fileconcur-domain")
        || p.ends_with(".fileconcur-protocol")
        || p.ends_with(".fileconcur-generation")
        || p.ends_with(".fc-init")
        || p.ends_with(".fileconcur-lock")
        || p.ends_with(".injekt-lock")
        || p.contains(".fileconcur-range-lock")
        || p.ends_with(".fileconcur-stage")
        || p.ends_with(".fileconcur-stage.tmp")
}
/// A path-based handle: opens the current data generation only after acquiring
/// its coordination lock. No data descriptor is retained between leases.
/// Cooperating replacement must hold the same exclusive sidecar lock and
/// preserve the canonical pathname and persistent sidecars.
#[derive(Clone, Debug)]
pub struct PathFile {
    path: PathBuf,
    protocol: LockProtocol,
    pub(crate) read_only: bool,
    pub(crate) verify: Option<u32>,
    pub(crate) policy: Policy,
    pub(crate) layout: Layout,
    pub(crate) workers: Option<usize>,
    layout_checked: Arc<OnceLock<()>>,
}
impl PathFile {
    /// Resolve a path, including a not-yet-created regular file.
    /// Does not create the data or lock files.
    pub fn new(path: impl AsRef<Path>, protocol: LockProtocol) -> io::Result<Self> {
        let path = canonical(path.as_ref())?;
        if reserved(&path) {
            return Err(invalid("reserved coordination path"));
        }
        let mut policy = Policy::default();
        policy.bind(&path);
        Ok(Self {
            path,
            protocol,
            read_only: false,
            verify: None,
            policy,
            layout: Layout::default(),
            workers: None,
            layout_checked: Arc::new(OnceLock::new()),
        })
    }
    /// Data file is opened read-only. Sidecar directory still needs write access.
    pub fn read_only(path: impl AsRef<Path>, protocol: LockProtocol) -> io::Result<Self> {
        let mut f = Self::new(path, protocol)?;
        f.read_only = true;
        Ok(f)
    }
    /// Canonical data pathname.
    pub fn path(&self) -> &Path {
        &self.path
    }
    /// Persistent sidecar shared by cooperating processes.
    pub fn lock_path(&self) -> PathBuf {
        sibling(&self.path, self.protocol.suffix())
    }
    /// Inspect lock attempts shared across clones.
    pub fn stats(&self) -> LockStats {
        self.policy.stats()
    }

    fn register(&self, attempt: &mut Attempt<'_>) -> io::Result<()> {
        if self.layout_checked.get().is_none() {
            let _guard = coordination::domain(&self.path, attempt)?;
            coordination::register(&self.path, self.protocol, &self.layout)?;
            let _ = self.layout_checked.set(());
        }
        Ok(())
    }
    fn locks(&self, exclusive: bool, wait: Wait, ranges: &[Range<u64>]) -> io::Result<Vec<Guard>> {
        let whole = ranges.is_empty();
        if !whole && self.protocol != LockProtocol::Striped {
            return Err(invalid("range leases require Striped protocol"));
        }
        if exclusive && self.read_only {
            return Err(ErrorKind::PermissionDenied.into());
        }
        let mut attempt = self.policy.start(wait, exclusive && whole);
        let gate = self.lock_path();
        if !exclusive {
            attempt.admit_reader(&gate)?
        }
        self.register(&mut attempt)?;
        let mut locks = vec![attempt.lock(&gate, exclusive && whole)?];
        if self.protocol == LockProtocol::Striped && (!exclusive || !whole) {
            let mut used = [false; MAX_STRIPES];
            let n = self.layout.stripes;
            if whole {
                used[..n].fill(true)
            }
            for r in ranges {
                let first = r.start / self.layout.block;
                let last = (r.end - 1) / self.layout.block;
                if last - first >= n as u64 - 1 {
                    used[..n].fill(true);
                    break;
                }
                for i in first..=last {
                    used[(i % n as u64) as usize] = true
                }
            }
            // A global stripe order precludes cycles. Deduplicate collisions,
            // even across ranges, and never release a partially acquired set to callers.
            locks.reserve(used[..n].iter().filter(|&&v| v).count());
            for (id, &needed) in used[..n].iter().enumerate() {
                if needed {
                    locks.push(attempt.lock(&sibling(&gate, &format!(".{id:02}")), exclusive)?);
                }
            }
        }
        attempt.finish();
        Ok(locks)
    }
    fn lease(
        &self,
        exclusive: bool,
        wait: Wait,
        ranges: Vec<Range<u64>>,
        create: bool,
    ) -> io::Result<PathLease> {
        if exclusive && self.read_only {
            return Err(ErrorKind::PermissionDenied.into());
        }
        if !create && self.layout_checked.get().is_none() {
            crate::fs_existing(&self.path)?;
        }
        let locks = self.locks(exclusive, wait, &ranges)?;
        let file = self.policy.retry.run(|| {
            OpenOptions::new()
                .read(true)
                .write(exclusive)
                .create(create)
                .truncate(false)
                .open(&self.path)
        })?;
        let meta = file.metadata()?;
        if !meta.is_file() {
            return Err(invalid("regular files only"));
        }
        if ranges.last().is_some_and(|r| r.end > meta.len()) {
            return Err(invalid("range exceeds existing file"));
        }
        if let Some(expected) = self.verify {
            if !ranges.is_empty() {
                return Err(invalid("verification requires a whole-file read"));
            }
            let actual = crate::publish::file_crc(&file)?;
            if actual != expected {
                return Err(crate::FileError::ChecksumMismatch { expected, actual }.into_io());
            }
        }
        Ok(PathLease {
            file,
            retry: self.policy.retry,
            _locks: locks,
            ranges,
            exclusive,
        })
    }
    /// Read the current generation, waiting for writers.
    pub fn read(&self) -> io::Result<PathReadLease> {
        self.lease(false, Wait::Default, vec![], false)
            .map(PathReadLease)
    }
    /// Fail with WouldBlock if the shared lock is busy.
    pub fn try_read(&self) -> io::Result<PathReadLease> {
        self.lease(false, Wait::Try, vec![], false)
            .map(PathReadLease)
    }
    /// Acquire exclusive access to an existing generation.
    pub fn write(&self) -> io::Result<PathWriteLease> {
        self.lease(true, Wait::Default, vec![], false)
            .map(PathWriteLease)
    }
    /// Fail with WouldBlock if the exclusive lock is busy.
    pub fn try_write(&self) -> io::Result<PathWriteLease> {
        self.lease(true, Wait::Try, vec![], false)
            .map(PathWriteLease)
    }
    /// Bound total lock wait for a whole-file read.
    pub fn read_timeout(&self, d: Duration) -> io::Result<PathReadLease> {
        self.lease(false, Wait::Timed(d), vec![], false)
            .map(PathReadLease)
    }
    /// Bound total lock wait for a whole-file write.
    pub fn write_timeout(&self, d: Duration) -> io::Result<PathWriteLease> {
        self.lease(true, Wait::Timed(d), vec![], false)
            .map(PathWriteLease)
    }
    /// Exclusively open or create the file without truncation.
    pub fn create_or_write(&self) -> io::Result<PathWriteLease> {
        self.lease(true, Wait::Default, vec![], true)
            .map(PathWriteLease)
    }
    fn ranges(
        &self,
        exclusive: bool,
        wait: Wait,
        requested: &[Range<u64>],
    ) -> io::Result<PathLease> {
        if requested.is_empty() || requested.iter().any(Range::is_empty) {
            return Err(invalid("empty range set or range"));
        }
        let mut ranges = requested.to_vec();
        ranges.sort_unstable_by_key(|r| r.start);
        ranges.dedup_by(|next, prev| {
            if next.start <= prev.end {
                prev.end = prev.end.max(next.end);
                true
            } else {
                false
            }
        });
        self.lease(exclusive, wait, ranges, false)
    }
    /// Read a nonempty byte range of an existing striped file.
    pub fn read_range(&self, r: Range<u64>) -> io::Result<RangeReadLease> {
        self.read_ranges(&[r])
    }
    /// Try a shared range without waiting.
    pub fn try_read_range(&self, r: Range<u64>) -> io::Result<RangeReadLease> {
        self.try_read_ranges(&[r])
    }
    /// Write a nonempty byte range of an existing striped file.
    pub fn write_range(&self, r: Range<u64>) -> io::Result<RangeWriteLease> {
        self.write_ranges(&[r])
    }
    /// Try an exclusive range without waiting.
    pub fn try_write_range(&self, r: Range<u64>) -> io::Result<RangeWriteLease> {
        self.try_write_ranges(&[r])
    }
    /// Read the union of ranges in one ordered acquisition. Gaps stay inaccessible.
    pub fn read_ranges(&self, r: &[Range<u64>]) -> io::Result<RangeReadLease> {
        self.ranges(false, Wait::Default, r).map(RangeReadLease)
    }
    /// Write the union of ranges in one ordered acquisition. Gaps stay inaccessible.
    pub fn write_ranges(&self, r: &[Range<u64>]) -> io::Result<RangeWriteLease> {
        self.ranges(true, Wait::Default, r).map(RangeWriteLease)
    }
    /// Attempt a shared range set without blocking.
    pub fn try_read_ranges(&self, r: &[Range<u64>]) -> io::Result<RangeReadLease> {
        self.ranges(false, Wait::Try, r).map(RangeReadLease)
    }
    /// Attempt an exclusive range set without blocking.
    pub fn try_write_ranges(&self, r: &[Range<u64>]) -> io::Result<RangeWriteLease> {
        self.ranges(true, Wait::Try, r).map(RangeWriteLease)
    }
    /// Time-bounded shared range acquisition with a single budget.
    pub fn read_ranges_timeout(&self, r: &[Range<u64>], d: Duration) -> io::Result<RangeReadLease> {
        self.ranges(false, Wait::Timed(d), r).map(RangeReadLease)
    }
    /// Time-bounded exclusive range acquisition with a single budget.
    pub fn write_ranges_timeout(
        &self,
        r: &[Range<u64>],
        d: Duration,
    ) -> io::Result<RangeWriteLease> {
        self.ranges(true, Wait::Timed(d), r).map(RangeWriteLease)
    }
    /// Hold the whole-file exclusive coordination lock without opening data.
    /// Never acquire another lease in this callback.
    pub fn with_exclusive_path<T>(&self, f: impl FnOnce(&Path) -> io::Result<T>) -> io::Result<T> {
        self.with_lock(|p| self.replacing(p, f))
    }
    pub(crate) fn replacing<T>(
        &self,
        p: &Path,
        f: impl FnOnce(&Path) -> io::Result<T>,
    ) -> io::Result<T> {
        if self.protocol != LockProtocol::Native {
            return f(p);
        }
        let mut a = self.policy.start(Wait::Default, false);
        let _init = coordination::domain(p, &mut a)?;
        coordination::invalidate(p)?;
        f(p)
    }
    pub(crate) fn with_lock<T>(&self, f: impl FnOnce(&Path) -> io::Result<T>) -> io::Result<T> {
        let _locks = self.locks(true, Wait::Default, &[])?;
        f(&self.path)
    }
    /// Acquire whole write leases for multiple existing files in canonical order.
    /// Leases are returned in argument order. Duplicate paths are rejected.
    /// All callers must use this ordering and hold no prior leases.
    pub fn write_many(files: &[&Self]) -> io::Result<Vec<PathWriteLease>> {
        Self::many(files, true, None).map(|leases| leases.into_iter().map(PathWriteLease).collect())
    }
    /// Acquire whole read leases in canonical order and return them in argument order.
    pub fn read_many(files: &[&Self]) -> io::Result<Vec<PathReadLease>> {
        Self::many(files, false, None).map(|leases| leases.into_iter().map(PathReadLease).collect())
    }
    /// Acquire exclusive leases with one shared contention budget.
    pub fn write_many_timeout(
        files: &[&Self],
        budget: Duration,
    ) -> io::Result<Vec<PathWriteLease>> {
        Self::many(files, true, Some(budget))
            .map(|leases| leases.into_iter().map(PathWriteLease).collect())
    }
    /// Acquire shared leases with one shared contention budget.
    pub fn read_many_timeout(files: &[&Self], budget: Duration) -> io::Result<Vec<PathReadLease>> {
        Self::many(files, false, Some(budget))
            .map(|leases| leases.into_iter().map(PathReadLease).collect())
    }
    fn many(files: &[&Self], write: bool, budget: Option<Duration>) -> io::Result<Vec<PathLease>> {
        let start = std::time::Instant::now();
        let mut order: Vec<_> = files.iter().enumerate().collect();
        order.sort_unstable_by(|a, b| a.1.path.cmp(&b.1.path));
        if order.windows(2).any(|p| p[0].1.path == p[1].1.path) {
            return Err(invalid("duplicate file in lease set"));
        }
        let mut leases = Vec::with_capacity(files.len());
        for (i, f) in order {
            let wait = budget.map_or(Wait::Default, |d| {
                Wait::Timed(d.saturating_sub(start.elapsed()))
            });
            leases.push((i, f.lease(write, wait, Vec::new(), false)?));
        }
        leases.sort_unstable_by_key(|x| x.0);
        Ok(leases.into_iter().map(|x| x.1).collect())
    }
}
/// Owned lease over one current file generation. Data closes before locks.
pub(crate) struct PathLease {
    pub(crate) file: File,
    pub(crate) retry: crate::RetryPolicy,
    _locks: Vec<Guard>,
    pub(crate) ranges: Vec<Range<u64>>,
    exclusive: bool,
}
impl PathLease {
    /// Return the current file length in bytes.
    pub fn len(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }
    /// Return true if the data file has length zero.
    pub fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }
    pub(crate) fn check(&self, offset: u64, len: usize, write: bool) -> io::Result<()> {
        if write && !self.exclusive {
            return Err(io::Error::from(ErrorKind::PermissionDenied));
        }
        let end = checked_end(offset, len)?;
        if !self.ranges.is_empty()
            && !self
                .ranges
                .iter()
                .any(|r| offset >= r.start && end <= r.end)
        {
            return Err(invalid("operation outside leased range"));
        }
        Ok(())
    }
    /// Fill the buffer at an absolute byte offset or return an error on short input.
    pub fn read_exact_at(&self, offset: u64, b: &mut [u8]) -> io::Result<()> {
        self.check(offset, b.len(), false)?;
        self.retry.run(|| read_exact(&self.file, offset, b))
    }
    /// Write every byte at the supplied absolute offset. I/O errors may leave partial changes.
    pub fn write_all_at(&mut self, offset: u64, b: &[u8]) -> io::Result<()> {
        self.check(offset, b.len(), true)?;
        self.retry.run(|| write_all(&self.file, offset, b))
    }
    fn whole_write(&self) -> io::Result<()> {
        if !self.exclusive {
            return Err(io::Error::from(ErrorKind::PermissionDenied));
        }
        if !self.ranges.is_empty() {
            return Err(invalid("requires whole-file exclusive lease"));
        }
        Ok(())
    }
    /// Truncate or extend the whole file while holding exclusive access.
    pub fn set_len(&mut self, len: u64) -> io::Result<()> {
        self.whole_write()?;
        self.file.set_len(len)
    }
    /// Append under a whole-file exclusive lock and return the starting offset.
    pub fn append(&mut self, b: &[u8]) -> io::Result<u64> {
        self.whole_write()?;
        let n = self.len()?;
        self.write_all_at(n, b)?;
        Ok(n)
    }
    /// Request data and metadata synchronization under a whole-file write lock.
    pub fn sync_all(&mut self) -> io::Result<()> {
        self.whole_write()?;
        self.retry.run(|| self.file.sync_all())
    }
    /// Validate and write preallocated nonoverlapping regions under a whole-file write lease.
    pub fn write_disjoint(&mut self, regions: &[(u64, &[u8])], workers: usize) -> io::Result<()> {
        self.whole_write()?;
        write_regions(&self.file, regions, workers)
    }
}
