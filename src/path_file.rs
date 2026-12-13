//! Replacement-aware path leases and opt-in striped range coordination.
use crate::{checked_end, invalid, read_exact, write_all, write_regions};
use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, ErrorKind},
    ops::Range,
    path::{Path, PathBuf},
};

const STRIPES: usize = 32;
const BLOCK: u64 = 64 * 1024;

/// The locking protocol must be identical for every cooperating caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LockProtocol {
    /// Compatible with SharedFile 0.1.x (provided data is never replaced while such handles exist).
    Native,
    /// Uses Injekt2's exact persistent .injekt-lock sidecar. No range leases.
    Injekt,
    /// Opt-in 64 KiB hashed stripes; NOT compatible with Native or Injekt.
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
fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let mut n = path.as_os_str().to_os_string();
    n.push(suffix);
    n.into()
}
fn canonical(path: &Path) -> io::Result<PathBuf> {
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
fn reserved(path: &Path) -> bool {
    let p = path.as_os_str().to_string_lossy().to_ascii_lowercase();
    p.ends_with(".fileconcur-lock")
        || p.ends_with(".injekt-lock")
        || p.contains(".fileconcur-range-lock")
}
fn lock(path: &Path, exclusive: bool, blocking: bool) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    if blocking {
        if exclusive {
            file.lock()?;
        } else {
            file.lock_shared()?;
        }
    } else {
        (if exclusive {
            file.try_lock()
        } else {
            file.try_lock_shared()
        })
        .map_err(|e| match e {
            TryLockError::WouldBlock => io::Error::from(ErrorKind::WouldBlock),
            TryLockError::Error(e) => e,
        })?;
    }
    Ok(file)
}
fn stripes(range: &Range<u64>) -> io::Result<Vec<usize>> {
    if range.start >= range.end {
        return Err(invalid("range must be nonempty"));
    }
    let first = range.start / BLOCK;
    let last = (range.end - 1) / BLOCK;
    if last - first >= STRIPES as u64 - 1 {
        return Ok((0..STRIPES).collect());
    }
    let mut ids: Vec<_> = (first..=last)
        .map(|n| (n % STRIPES as u64) as usize)
        .collect();
    ids.sort_unstable();
    ids.dedup();
    Ok(ids)
}
/// A path-based handle: opens the current data generation only after acquiring
/// its coordination lock. No data descriptor is retained between leases.
/// Cooperating replacement must hold the same exclusive sidecar lock and
/// preserve the canonical pathname and persistent sidecars.
#[derive(Clone, Debug)]
pub struct PathFile {
    path: PathBuf,
    protocol: LockProtocol,
    read_only: bool,
}
impl PathFile {
    /// Resolve a path, including a not-yet-created regular file.
    /// Does not create the data or lock files.
    pub fn new(path: impl AsRef<Path>, protocol: LockProtocol) -> io::Result<Self> {
        let path = canonical(path.as_ref())?;
        if reserved(&path) {
            return Err(invalid("reserved coordination path"));
        }
        Ok(Self {
            path,
            protocol,
            read_only: false,
        })
    }
    /// Data file is opened read-only. Sidecar directory still needs write access.
    pub fn read_only(path: impl AsRef<Path>, protocol: LockProtocol) -> io::Result<Self> {
        let mut f = Self::new(path, protocol)?;
        f.read_only = true;
        Ok(f)
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    pub fn lock_path(&self) -> PathBuf {
        sibling(&self.path, self.protocol.suffix())
    }
    fn locks(
        &self,
        exclusive: bool,
        blocking: bool,
        range: Option<&Range<u64>>,
    ) -> io::Result<Vec<File>> {
        if range.is_some() && self.protocol != LockProtocol::Striped {
            return Err(invalid("range leases require Striped protocol"));
        }
        if exclusive && self.read_only {
            return Err(io::Error::from(ErrorKind::PermissionDenied));
        }
        let mut locks = vec![lock(
            &self.lock_path(),
            exclusive && range.is_none(),
            blocking,
        )?];
        if self.protocol == LockProtocol::Striped && (!exclusive || range.is_some()) {
            let ids = match range {
                Some(r) => stripes(r)?,
                None => (0..STRIPES).collect(),
            };
            for id in ids {
                locks.push(lock(
                    &sibling(&self.lock_path(), &format!(".{id:02}")),
                    exclusive,
                    blocking,
                )?);
            }
        }
        Ok(locks)
    }
    fn lease(
        &self,
        exclusive: bool,
        blocking: bool,
        range: Option<Range<u64>>,
        create: bool,
    ) -> io::Result<PathLease> {
        let locks = self.locks(exclusive, blocking, range.as_ref())?;
        let file = OpenOptions::new()
            .read(true)
            .write(exclusive)
            .create(create)
            .truncate(false)
            .open(&self.path)?;
        let meta = file.metadata()?;
        if !meta.is_file() {
            return Err(invalid("regular files only"));
        }
        if range.as_ref().is_some_and(|r| r.end > meta.len()) {
            return Err(invalid("range exceeds existing file"));
        }
        Ok(PathLease {
            file,
            _locks: locks,
            range,
            exclusive,
        })
    }
    pub fn read(&self) -> io::Result<PathLease> {
        self.lease(false, true, None, false)
    }
    pub fn try_read(&self) -> io::Result<PathLease> {
        self.lease(false, false, None, false)
    }
    pub fn write(&self) -> io::Result<PathLease> {
        self.lease(true, true, None, false)
    }
    pub fn try_write(&self) -> io::Result<PathLease> {
        self.lease(true, false, None, false)
    }
    pub fn create_or_write(&self) -> io::Result<PathLease> {
        self.lease(true, true, None, true)
    }
    pub fn read_range(&self, r: Range<u64>) -> io::Result<PathLease> {
        self.lease(false, true, Some(r), false)
    }
    pub fn try_read_range(&self, r: Range<u64>) -> io::Result<PathLease> {
        self.lease(false, false, Some(r), false)
    }
    pub fn write_range(&self, r: Range<u64>) -> io::Result<PathLease> {
        self.lease(true, true, Some(r), false)
    }
    pub fn try_write_range(&self, r: Range<u64>) -> io::Result<PathLease> {
        self.lease(true, false, Some(r), false)
    }
    /// Hold the exact whole-file exclusive coordination lock without keeping
    /// a data handle open. Useful for cooperating atomic replacement.
    /// Callback must not acquire another lease in the same domain.
    pub fn with_exclusive_path<T>(&self, f: impl FnOnce(&Path) -> io::Result<T>) -> io::Result<T> {
        let _locks = self.locks(true, true, None)?;
        f(&self.path)
    }
}
/// Owned lease over one current file generation. Data closes before locks.
pub struct PathLease {
    file: File,
    _locks: Vec<File>,
    range: Option<Range<u64>>,
    exclusive: bool,
}
impl PathLease {
    pub fn len(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }
    pub fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }
    fn check(&self, offset: u64, len: usize, write: bool) -> io::Result<()> {
        if write && !self.exclusive {
            return Err(io::Error::from(ErrorKind::PermissionDenied));
        }
        let end = checked_end(offset, len)?;
        if self
            .range
            .as_ref()
            .is_some_and(|r| offset < r.start || end > r.end)
        {
            return Err(invalid("operation outside leased range"));
        }
        Ok(())
    }
    pub fn read_exact_at(&self, offset: u64, b: &mut [u8]) -> io::Result<()> {
        self.check(offset, b.len(), false)?;
        read_exact(&self.file, offset, b)
    }
    pub fn write_all_at(&mut self, offset: u64, b: &[u8]) -> io::Result<()> {
        self.check(offset, b.len(), true)?;
        write_all(&self.file, offset, b)
    }
    fn whole_write(&self) -> io::Result<()> {
        if !self.exclusive {
            return Err(io::Error::from(ErrorKind::PermissionDenied));
        }
        if self.range.is_some() {
            return Err(invalid("requires whole-file exclusive lease"));
        }
        Ok(())
    }
    pub fn set_len(&mut self, len: u64) -> io::Result<()> {
        self.whole_write()?;
        self.file.set_len(len)
    }
    pub fn append(&mut self, b: &[u8]) -> io::Result<u64> {
        self.whole_write()?;
        let n = self.len()?;
        self.write_all_at(n, b)?;
        Ok(n)
    }
    pub fn sync_all(&mut self) -> io::Result<()> {
        self.whole_write()?;
        self.file.sync_all()
    }
    pub fn write_disjoint(&mut self, regions: &[(u64, &[u8])], workers: usize) -> io::Result<()> {
        self.whole_write()?;
        write_regions(&self.file, regions, workers)
    }
}
