//! Cooperative concurrent access to local files on Unix and Windows.
//!
//! * [`SharedFile`] shares one stable handle. [`ReadLease`] and [`WriteLease`] support
//!   positioned operations, buffered cursors and disjoint batches.
//! * [`PathFile`] reopens data after locking. Use it for byte ranges,
//!   [`PathFile::atomic_update`] and [`PathFile::publish_snapshot`].
//! * [`FileOptions`] selects timeouts, worker caps, writer preference and stripe layout.
//! * [`IoPool`] reuses workers for repeated batches. The optional `async` feature
//!   runs complete operations on a bounded worker pool.
//!
//! All users must share a canonical path, [`LockProtocol`] and stripe layout in a
//! trusted local directory. Keep sidecars in place. Never nest or upgrade leases.
//! Ordinary writes may be partial on failure. Atomic publication requires a
//! filesystem that supports same-directory replacement. Never keep stable
//! handles open across replacement. See the repository README for migration.
//!
//! ```no_run
//! # use fileconcur::SharedFile;
//! # use std::time::Duration;
//! let f = SharedFile::open("messages.bin")?;
//! let mut w = f.write_timeout(Duration::from_secs(2))?;
//! w.append(b"hello")?;
//! w.sync_all()?;
//! # Ok::<(), std::io::Error>(())
//! ```
#![deny(missing_docs)]
#![forbid(unsafe_code)]
use std::{
    fs::{File, OpenOptions},
    io::{self, ErrorKind},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

#[cfg(not(any(unix, windows)))]
compile_error!("fileconcur currently supports Unix and Windows");
#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(windows)]
use std::os::windows::fs::FileExt;

mod coordination;
mod locking;
mod options;
mod retry;
pub use locking::{Backoff, FileError, LockStats};
use locking::{Guard, Policy, Wait};
pub use options::FileOptions;
pub use retry::RetryPolicy;

const SUFFIX: &str = ".fileconcur-lock";
fn fs_existing(p: &Path) -> io::Result<()> {
    if !std::fs::metadata(p)?.is_file() {
        return Err(invalid("regular files only"));
    }
    Ok(())
}
fn invalid(s: &str) -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, s)
}
fn checked_end(offset: u64, len: usize) -> io::Result<u64> {
    offset
        .checked_add(u64::try_from(len).map_err(|_| invalid("length overflow"))?)
        .ok_or_else(|| invalid("offset overflow"))
}
fn read_at(f: &File, b: &mut [u8], offset: u64) -> io::Result<usize> {
    #[cfg(unix)]
    {
        f.read_at(b, offset)
    }
    #[cfg(windows)]
    {
        f.seek_read(b, offset)
    }
}
fn write_at(f: &File, b: &[u8], offset: u64) -> io::Result<usize> {
    #[cfg(unix)]
    {
        f.write_at(b, offset)
    }
    #[cfg(windows)]
    {
        f.seek_write(b, offset)
    }
}
fn read_exact(f: &File, mut offset: u64, mut b: &mut [u8]) -> io::Result<()> {
    checked_end(offset, b.len())?;
    while !b.is_empty() {
        match read_at(f, b, offset) {
            Ok(0) => {
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "short positioned read",
                ));
            }
            Ok(n) => {
                offset += n as u64;
                b = &mut b[n..];
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
fn write_all(f: &File, mut offset: u64, mut b: &[u8]) -> io::Result<()> {
    checked_end(offset, b.len())?;
    while !b.is_empty() {
        match write_at(f, b, offset) {
            Ok(0) => {
                return Err(io::Error::new(
                    ErrorKind::WriteZero,
                    "short positioned write",
                ));
            }
            Ok(n) => {
                offset += n as u64;
                b = &b[n..];
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
struct Inner {
    file: File,
    path: PathBuf,
    lock_path: PathBuf,
    generation: u64,
    policy: Policy,
    workers: Option<usize>,
}
/// A cheaply cloneable file handle. Clones share one open data handle.
/// All cooperating instances must use the same canonical path and protocol.
#[derive(Clone)]
pub struct SharedFile(Arc<Inner>);

impl SharedFile {
    /// Open an existing regular file for read/write, or create it without truncation.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_impl(path.as_ref(), true, Policy::default(), None)
    }
    /// Open an existing regular file without creating missing data.
    pub fn open_existing(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_impl(path.as_ref(), false, Policy::default(), None)
    }
    fn open_impl(
        path: &Path,
        create: bool,
        mut policy: Policy,
        workers: Option<usize>,
    ) -> io::Result<Self> {
        let path = path_file::canonical(path)?;
        if path_file::reserved(&path) {
            return Err(invalid("reserved coordination path"));
        }
        if !create {
            fs_existing(&path)?;
        }
        policy.bind(&path);
        let mut init = policy.start(Wait::Default, false);
        let _domain = coordination::domain(&path, &mut init)?;
        coordination::register(&path, LockProtocol::Native, &options::Layout::default())?;
        let generation = coordination::generation(&path)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(create)
            .truncate(false)
            .open(&path)?;
        if !file.metadata()?.is_file() {
            return Err(invalid("regular files only"));
        }
        drop(init);
        let path = path.canonicalize()?;
        if path_file::reserved(&path) {
            return Err(invalid("reserved coordination path"));
        }
        let mut name = path.as_os_str().to_os_string();
        name.push(SUFFIX);
        let lock_path = PathBuf::from(name);
        Ok(Self(Arc::new(Inner {
            file,
            path,
            lock_path,
            generation,
            policy,
            workers,
        })))
    }
    /// Canonical pathname associated with this handle.
    pub fn path(&self) -> &Path {
        &self.0.path
    }
    fn lock(&self, write: bool, wait: Wait) -> io::Result<Guard> {
        let mut attempt = self.0.policy.start(wait, write);
        if !write {
            attempt.admit_reader(&self.0.lock_path)?;
        }
        let guard = attempt.lock(&self.0.lock_path, write)?;
        if self.0.generation != coordination::generation(&self.0.path)? {
            return Err(FileError::StaleHandle.into_io());
        }
        let now = std::fs::metadata(&self.0.path)?;
        let original = self.0.file.metadata()?;
        #[cfg(unix)]
        let changed = {
            use std::os::unix::fs::MetadataExt;
            (now.dev(), now.ino()) != (original.dev(), original.ino())
        };
        #[cfg(windows)]
        let changed = {
            use std::os::windows::fs::MetadataExt;
            now.creation_time() != original.creation_time()
                || now.len() != original.len()
                || now.last_write_time() != original.last_write_time()
        };
        if changed {
            return Err(FileError::StaleHandle.into_io());
        }
        attempt.finish();
        Ok(guard)
    }
    /// Inspect local lock attempts, waits and timeouts.
    pub fn stats(&self) -> LockStats {
        self.0.policy.stats()
    }
    /// Wait up to the given duration for a shared lease.
    pub fn read_timeout(&self, d: Duration) -> io::Result<ReadLease<'_>> {
        Ok(ReadLease {
            file: &self.0.file,
            retry: self.0.policy.retry,
            _lock: self.lock(false, Wait::Timed(d))?,
        })
    }
    /// Wait up to the given duration for an exclusive lease.
    pub fn write_timeout(&self, d: Duration) -> io::Result<WriteLease<'_>> {
        Ok(WriteLease {
            file: &self.0.file,
            retry: self.0.policy.retry,
            _lock: self.lock(true, Wait::Timed(d))?,
        })
    }
    /// Acquire a shared lease. Other readers can proceed concurrently.
    pub fn read(&self) -> io::Result<ReadLease<'_>> {
        Ok(ReadLease {
            file: &self.0.file,
            retry: self.0.policy.retry,
            _lock: self.lock(false, Wait::Default)?,
        })
    }
    /// Acquire an exclusive lease for a multi-step operation.
    pub fn write(&self) -> io::Result<WriteLease<'_>> {
        Ok(WriteLease {
            file: &self.0.file,
            retry: self.0.policy.retry,
            _lock: self.lock(true, Wait::Default)?,
        })
    }
    /// Nonblocking shared lease; contention returns WouldBlock.
    pub fn try_read(&self) -> io::Result<ReadLease<'_>> {
        Ok(ReadLease {
            file: &self.0.file,
            retry: self.0.policy.retry,
            _lock: self.lock(false, Wait::Try)?,
        })
    }
    /// Nonblocking exclusive lease; contention returns WouldBlock.
    pub fn try_write(&self) -> io::Result<WriteLease<'_>> {
        Ok(WriteLease {
            file: &self.0.file,
            retry: self.0.policy.retry,
            _lock: self.lock(true, Wait::Try)?,
        })
    }
    /// Fill the buffer at an absolute byte offset or return an error on short input.
    pub fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.read()?.read_exact_at(offset, buf)
    }
    /// Write every byte at the supplied absolute offset. I/O errors may leave partial changes.
    pub fn write_all_at(&self, offset: u64, buf: &[u8]) -> io::Result<()> {
        self.write()?.write_all_at(offset, buf)
    }
    /// Append atomically with respect to cooperating operations; return the starting offset.
    pub fn append(&self, buf: &[u8]) -> io::Result<u64> {
        self.write()?.append(buf)
    }
    /// Return the current file length in bytes.
    pub fn len(&self) -> io::Result<u64> {
        self.read()?.len()
    }
    /// Return true if the data file has length zero.
    pub fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }
    /// Request data and metadata synchronization under a whole-file write lock.
    pub fn sync_all(&self) -> io::Result<()> {
        self.write()?.sync_all()
    }
}
/// A shared read lease; dropping it closes the unique sidecar lock handle.
pub struct ReadLease<'a> {
    file: &'a File,
    retry: RetryPolicy,
    _lock: Guard,
}
impl ReadLease<'_> {
    /// Return the current file length in bytes.
    pub fn len(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }
    /// Return true if the data file has length zero.
    pub fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }
    /// Read up to the buffer length at an absolute offset, returning the count.
    pub fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        checked_end(offset, buf.len())?;
        read_at(self.file, buf, offset)
    }
    /// Fill the buffer at an absolute byte offset or return an error on short input.
    pub fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.retry.run(|| read_exact(self.file, offset, buf))
    }
}
/// Exclusive lease. Hold it across read-modify-write operations.
/// A lease is a synchronization boundary, NOT a rollback transaction.
pub struct WriteLease<'a> {
    file: &'a File,
    retry: RetryPolicy,
    _lock: Guard,
}
impl WriteLease<'_> {
    /// Return the current file length in bytes.
    pub fn len(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }
    /// Return true if the data file has length zero.
    pub fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }
    /// Fill the buffer at an absolute byte offset or return an error on short input.
    pub fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.retry.run(|| read_exact(self.file, offset, buf))
    }
    /// Write every byte at the supplied absolute offset. I/O errors may leave partial changes.
    pub fn write_all_at(&mut self, offset: u64, buf: &[u8]) -> io::Result<()> {
        self.retry.run(|| write_all(self.file, offset, buf))
    }
    /// Truncate or extend the whole file while holding exclusive access.
    pub fn set_len(&mut self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }
    /// Append under a whole-file exclusive lock and return the starting offset.
    pub fn append(&mut self, buf: &[u8]) -> io::Result<u64> {
        let offset = self.len()?;
        self.write_all_at(offset, buf)?;
        Ok(offset)
    }
    /// Request data and metadata synchronization under a whole-file write lock.
    pub fn sync_all(&mut self) -> io::Result<()> {
        self.retry.run(|| self.file.sync_all())
    }
    /// Write non-overlapping preallocated ranges in parallel, using at most
    /// `workers` worker threads. Validates all ranges before writing.
    /// Other cooperating readers/writers cannot observe intermediate results.
    /// An I/O failure can leave some ranges written; no rollback is promised.
    pub fn write_disjoint(&mut self, regions: &[(u64, &[u8])], workers: usize) -> io::Result<()> {
        write_regions(self.file, regions, workers)
    }
}
mod batch;
use batch::write_regions;
pub use batch::{Batch, BatchReport, IoPool, RegionOutcome, suggested_workers};

/// Independent cursor over a read lease, implementing ordinary Rust Read/Seek.
pub struct Reader<'a, 'f> {
    lease: &'a ReadLease<'f>,
    position: u64,
}
impl<'f> ReadLease<'f> {
    /// Start an independent logical cursor at offset zero.
    pub fn cursor(&self) -> Reader<'_, 'f> {
        Reader {
            lease: self,
            position: 0,
        }
    }
}
fn seek_position(position: u64, len: u64, from: io::SeekFrom) -> io::Result<u64> {
    match from {
        io::SeekFrom::Start(n) => Ok(n),
        io::SeekFrom::Current(n) => position
            .checked_add_signed(n)
            .ok_or_else(|| invalid("invalid seek")),
        io::SeekFrom::End(n) => len
            .checked_add_signed(n)
            .ok_or_else(|| invalid("invalid seek")),
    }
}
impl io::Read for Reader<'_, '_> {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        let n = self.lease.read_at(self.position, b)?;
        self.position += n as u64;
        Ok(n)
    }
}
impl io::Seek for Reader<'_, '_> {
    fn seek(&mut self, from: io::SeekFrom) -> io::Result<u64> {
        self.position = seek_position(self.position, self.lease.len()?, from)?;
        Ok(self.position)
    }
}
/// Independent cursor over an exclusive lease, implementing Read/Write/Seek.
pub struct Writer<'a, 'f> {
    lease: &'a mut WriteLease<'f>,
    position: u64,
}
impl<'f> WriteLease<'f> {
    /// Start an independent logical cursor at offset zero.
    pub fn cursor(&mut self) -> Writer<'_, 'f> {
        Writer {
            lease: self,
            position: 0,
        }
    }
}
impl io::Read for Writer<'_, '_> {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        checked_end(self.position, b.len())?;
        let n = read_at(self.lease.file, b, self.position)?;
        self.position += n as u64;
        Ok(n)
    }
}
impl io::Write for Writer<'_, '_> {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        checked_end(self.position, b.len())?;
        let n = write_at(self.lease.file, b, self.position)?;
        self.position += n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl io::Seek for Writer<'_, '_> {
    fn seek(&mut self, from: io::SeekFrom) -> io::Result<u64> {
        self.position = seek_position(self.position, self.lease.len()?, from)?;
        Ok(self.position)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{Read, Seek, SeekFrom, Write},
        process::Command,
        sync::{Barrier, mpsc},
        time::{Duration, SystemTime, UNIX_EPOCH},
    };
    struct Temp(PathBuf);
    impl Temp {
        fn new() -> Self {
            static ID: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
            let p = std::env::temp_dir().join(format!(
                "fileconcur-{}-{}-{}",
                std::process::id(),
                ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            std::fs::create_dir(&p).unwrap();
            Self(p)
        }
        fn file(&self) -> PathBuf {
            self.0.join("data.bin")
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    #[test]
    fn nontruncating_and_cursor_independence() {
        let t = Temp::new();
        let f = SharedFile::open(t.file()).unwrap();
        f.append(b"abcdefgh").unwrap();
        let g = SharedFile::open_existing(t.file()).unwrap();
        let a = f.read().unwrap();
        let b = g.read().unwrap();
        let mut x = a.cursor();
        let mut y = b.cursor();
        let mut buf = [0; 2];
        x.seek(SeekFrom::Start(4)).unwrap();
        x.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"ef");
        y.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"ab");
        x.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"gh");
        assert!(x.seek(SeekFrom::Current(-100)).is_err());
        drop(a);
        drop(b);
        let mut w = f.write().unwrap();
        let mut c = w.cursor();
        c.seek(SeekFrom::Start(2)).unwrap();
        c.write_all(b"XY").unwrap();
        c.seek(SeekFrom::Start(0)).unwrap();
        let mut buf = [0; 4];
        c.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"abXY");
    }
    #[test]
    fn multiple_readers_exclude_writer() {
        let t = Temp::new();
        let f = SharedFile::open(t.file()).unwrap();
        let g = SharedFile::open_existing(t.file()).unwrap();
        let a = f.read().unwrap();
        let b = g.try_read().unwrap();
        assert!(matches!(g.try_write(),Err(e)if e.kind()==ErrorKind::WouldBlock));
        drop(a);
        assert!(matches!(f.try_write(),Err(e)if e.kind()==ErrorKind::WouldBlock));
        drop(b);
        let w = f.try_write().unwrap();
        assert!(matches!(g.try_read(),Err(e)if e.kind()==ErrorKind::WouldBlock));
        drop(w);
        assert!(g.try_read().is_ok());
    }
    #[test]
    fn parallel_readers_and_blocking_writer() {
        let t = Temp::new();
        let f = SharedFile::open(t.file()).unwrap();
        f.append(b"abcd").unwrap();
        let ready = Barrier::new(5);
        let done = Barrier::new(5);
        std::thread::scope(|s| {
            for _ in 0..4 {
                let f = f.clone();
                let ready = &ready;
                let done = &done;
                s.spawn(move || {
                    let r = f.read().unwrap();
                    let mut b = [0; 4];
                    r.read_exact_at(0, &mut b).unwrap();
                    assert_eq!(&b, b"abcd");
                    ready.wait();
                    done.wait();
                });
            }
            ready.wait();
            let (tx, rx) = mpsc::channel();
            let g = f.clone();
            s.spawn(move || {
                let mut w = g.write().unwrap();
                w.write_all_at(0, b"WXYZ").unwrap();
                tx.send(()).unwrap();
            });
            let blocked = rx.recv_timeout(Duration::from_millis(60)).is_err();
            done.wait();
            assert!(blocked);
            rx.recv_timeout(Duration::from_secs(10)).unwrap();
        });
        let mut b = [0; 4];
        f.read_exact_at(0, &mut b).unwrap();
        assert_eq!(&b, b"WXYZ");
    }
    #[test]
    fn disjoint_writes_and_rejection() {
        let t = Temp::new();
        let f = SharedFile::open(t.file()).unwrap();
        let mut w = f.write().unwrap();
        w.set_len(8192).unwrap();
        let data: Vec<_> = (0..8).map(|i| vec![i as u8; 1024]).collect();
        let regions: Vec<_> = data
            .iter()
            .enumerate()
            .map(|(i, b)| ((i * 1024) as u64, b.as_slice()))
            .collect();
        w.write_disjoint(&regions, 4).unwrap();
        let mut actual = vec![0; 8192];
        w.read_exact_at(0, &mut actual).unwrap();
        assert_eq!(actual, data.concat());
        assert!(
            w.write_disjoint(&[(0, b"xyz"), (2, b"overlap")], 2)
                .is_err()
        );
        assert!(w.write_disjoint(&[(8191, b"outside")], 2).is_err());
        assert!(w.write_disjoint(&[(u64::MAX, b"x")], 2).is_err());
        assert!(w.write_disjoint(&regions, 0).is_err());
        let mut after = vec![0; 8192];
        w.read_exact_at(0, &mut after).unwrap();
        assert_eq!(actual, after);
    }
    #[test]
    fn threaded_append_and_read_modify_write() {
        let t = Temp::new();
        let f = SharedFile::open(t.file()).unwrap();
        f.append(&0u64.to_le_bytes()).unwrap();
        std::thread::scope(|s| {
            for i in 0..8u64 {
                let f = f.clone();
                s.spawn(move || {
                    for j in 0..40u64 {
                        let mut w = f.write().unwrap();
                        let mut b = [0; 8];
                        w.read_exact_at(0, &mut b).unwrap();
                        w.write_all_at(0, &(u64::from_le_bytes(b) + 1).to_le_bytes())
                            .unwrap();
                        w.append(&(i * 40 + j).to_le_bytes()).unwrap();
                    }
                });
            }
        });
        let r = f.read().unwrap();
        let mut b = [0; 8];
        r.read_exact_at(0, &mut b).unwrap();
        assert_eq!(u64::from_le_bytes(b), 320);
        assert_eq!(r.len().unwrap(), 8 + 320 * 8);
        let mut vals = vec![];
        for i in 0..320 {
            r.read_exact_at(8 + i * 8, &mut b).unwrap();
            vals.push(u64::from_le_bytes(b));
        }
        vals.sort_unstable();
        assert_eq!(vals, (0..320).collect::<Vec<_>>());
    }
    #[test]
    fn process_worker() {
        let Some(path) = std::env::var_os("FILECONCUR_TEST_CHILD") else {
            return;
        };
        let f = SharedFile::open_existing(path).unwrap();
        if std::env::var_os("FILECONCUR_TEST_BLOCKED").is_some() {
            assert!(matches!(f.try_read(),Err(e)if e.kind()==ErrorKind::WouldBlock));
            assert!(matches!(f.try_write(),Err(e)if e.kind()==ErrorKind::WouldBlock));
        } else {
            for i in 0..30u64 {
                f.append(&i.to_le_bytes()).unwrap();
            }
        }
    }
    #[test]
    fn cross_process_contention_and_append() {
        let t = Temp::new();
        let f = SharedFile::open(t.file()).unwrap();
        let child = || {
            let mut c = Command::new(std::env::current_exe().unwrap());
            c.args(["--exact", "tests::process_worker", "--nocapture"])
                .env("FILECONCUR_TEST_CHILD", t.file())
                .env_remove("FILECONCUR_TEST_BLOCKED");
            c
        };
        let w = f.write().unwrap();
        let out = child()
            .env("FILECONCUR_TEST_BLOCKED", "1")
            .output()
            .unwrap();
        assert!(out.status.success(), "{:?}", out);
        drop(w);
        let mut children: Vec<_> = (0..3).map(|_| child().spawn().unwrap()).collect();
        for i in 0..30u64 {
            f.append(&i.to_le_bytes()).unwrap();
        }
        for c in &mut children {
            assert!(c.wait().unwrap().success());
        }
        let r = f.read().unwrap();
        assert_eq!(r.len().unwrap(), 4 * 30 * 8);
        let mut counts = [0; 30];
        let mut b = [0; 8];
        for i in 0..120 {
            r.read_exact_at(i * 8, &mut b).unwrap();
            counts[u64::from_le_bytes(b) as usize] += 1;
        }
        assert_eq!(counts, [4; 30]);
    }
    #[test]
    fn eof_overflow_and_missing() {
        let t = Temp::new();
        assert!(SharedFile::open_existing(t.file()).is_err());
        let f = SharedFile::open(t.file()).unwrap();
        let mut b = [0; 1];
        assert_eq!(
            f.read_exact_at(0, &mut b).unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
        assert_eq!(
            f.write_all_at(u64::MAX, b"x").unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        f.append(b"abc").unwrap();
        f.sync_all().unwrap();
        assert_eq!(f.len().unwrap(), 3);
    }
}

mod path_file;
mod snapshot;
use path_file::PathLease;
pub use path_file::{LockProtocol, PathFile};
mod leases;
pub use leases::{PathReadLease, PathWriteLease, RangeReadLease, RangeWriteLease};
pub use snapshot::build_snapshot;
#[cfg(test)]
mod upgrade_tests;

mod publish;
pub use publish::{Durability, PublishOptions, RecoveryReport, StagedFile, crc32};

#[cfg(feature = "async")]
mod asynchronous;
#[cfg(feature = "async")]
pub use asynchronous::AsyncPool;
