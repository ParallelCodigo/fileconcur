//! Cooperative concurrent local-file access. See the README for the locking protocol.
#![forbid(unsafe_code)]
use std::{
    fs::{File, OpenOptions, TryLockError},
    io::{self, ErrorKind},
    path::{Path, PathBuf},
    sync::Arc,
};

#[cfg(not(any(unix, windows)))]
compile_error!("fileconcur currently supports Unix and Windows");
#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(windows)]
use std::os::windows::fs::FileExt;

const SUFFIX: &str = ".fileconcur-lock";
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
}
/// A cheaply cloneable file handle. Clones share one open data handle.
/// All cooperating instances must use the same canonical path and protocol.
#[derive(Clone)]
pub struct SharedFile(Arc<Inner>);

impl SharedFile {
    /// Open an existing regular file for read/write, or create it without truncation.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_impl(path.as_ref(), true)
    }
    /// Open an existing regular file without creating missing data.
    pub fn open_existing(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_impl(path.as_ref(), false)
    }
    fn open_impl(path: &Path, create: bool) -> io::Result<Self> {
        if path
            .as_os_str()
            .to_string_lossy()
            .to_ascii_lowercase()
            .ends_with(SUFFIX)
        {
            return Err(invalid("reserved lock-file suffix"));
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(create)
            .truncate(false)
            .open(path)?;
        if !file.metadata()?.is_file() {
            return Err(invalid("regular files only"));
        }
        let path = path.canonicalize()?;
        if path
            .as_os_str()
            .to_string_lossy()
            .to_ascii_lowercase()
            .ends_with(SUFFIX)
        {
            return Err(invalid("reserved lock-file suffix"));
        }
        let mut name = path.as_os_str().to_os_string();
        name.push(SUFFIX);
        let lock_path = PathBuf::from(name);
        Ok(Self(Arc::new(Inner {
            file,
            path,
            lock_path,
        })))
    }
    pub fn path(&self) -> &Path {
        &self.0.path
    }
    fn lock(&self, write: bool, blocking: bool) -> io::Result<File> {
        // Independently open each lease's sidecar handle; never duplicate a locked handle.
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&self.0.lock_path)?;
        if blocking {
            if write {
                f.lock()?;
            } else {
                f.lock_shared()?;
            }
        } else {
            let r = if write {
                f.try_lock()
            } else {
                f.try_lock_shared()
            };
            r.map_err(|e| match e {
                TryLockError::WouldBlock => io::Error::from(ErrorKind::WouldBlock),
                TryLockError::Error(e) => e,
            })?;
        }
        Ok(f)
    }
    /// Acquire a shared lease. Other readers can proceed concurrently.
    pub fn read(&self) -> io::Result<ReadLease<'_>> {
        Ok(ReadLease {
            file: &self.0.file,
            _lock: self.lock(false, true)?,
        })
    }
    /// Acquire an exclusive lease for a multi-step operation.
    pub fn write(&self) -> io::Result<WriteLease<'_>> {
        Ok(WriteLease {
            file: &self.0.file,
            _lock: self.lock(true, true)?,
        })
    }
    /// Nonblocking shared lease; contention returns WouldBlock.
    pub fn try_read(&self) -> io::Result<ReadLease<'_>> {
        Ok(ReadLease {
            file: &self.0.file,
            _lock: self.lock(false, false)?,
        })
    }
    /// Nonblocking exclusive lease; contention returns WouldBlock.
    pub fn try_write(&self) -> io::Result<WriteLease<'_>> {
        Ok(WriteLease {
            file: &self.0.file,
            _lock: self.lock(true, false)?,
        })
    }
    pub fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.read()?.read_exact_at(offset, buf)
    }
    pub fn write_all_at(&self, offset: u64, buf: &[u8]) -> io::Result<()> {
        self.write()?.write_all_at(offset, buf)
    }
    /// Append atomically with respect to cooperating operations; return the starting offset.
    pub fn append(&self, buf: &[u8]) -> io::Result<u64> {
        self.write()?.append(buf)
    }
    pub fn len(&self) -> io::Result<u64> {
        self.read()?.len()
    }
    pub fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }
    pub fn sync_all(&self) -> io::Result<()> {
        self.write()?.sync_all()
    }
}
/// A shared read lease; dropping it closes the unique sidecar lock handle.
pub struct ReadLease<'a> {
    file: &'a File,
    _lock: File,
}
impl ReadLease<'_> {
    pub fn len(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }
    pub fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }
    pub fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        checked_end(offset, buf.len())?;
        read_at(self.file, buf, offset)
    }
    pub fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        read_exact(self.file, offset, buf)
    }
}
/// Exclusive lease. Hold it across read-modify-write operations.
/// A lease is a synchronization boundary, NOT a rollback transaction.
pub struct WriteLease<'a> {
    file: &'a File,
    _lock: File,
}
impl WriteLease<'_> {
    pub fn len(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }
    pub fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }
    pub fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        read_exact(self.file, offset, buf)
    }
    pub fn write_all_at(&mut self, offset: u64, buf: &[u8]) -> io::Result<()> {
        write_all(self.file, offset, buf)
    }
    pub fn set_len(&mut self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }
    pub fn append(&mut self, buf: &[u8]) -> io::Result<u64> {
        let offset = self.len()?;
        self.write_all_at(offset, buf)?;
        Ok(offset)
    }
    pub fn sync_all(&mut self) -> io::Result<()> {
        self.file.sync_all()
    }
    /// Write non-overlapping preallocated ranges in parallel, using at most
    /// `workers` worker threads. Validates all ranges before writing.
    /// Other cooperating readers/writers cannot observe intermediate results.
    /// An I/O failure can leave some ranges written; no rollback is promised.
    pub fn write_disjoint(&mut self, regions: &[(u64, &[u8])], workers: usize) -> io::Result<()> {
        write_regions(self.file, regions, workers)
    }
}
fn write_regions(file: &File, regions: &[(u64, &[u8])], workers: usize) -> io::Result<()> {
    if workers == 0 {
        return Err(invalid("workers must be positive"));
    }
    let len = file.metadata()?.len();
    let mut ranges = Vec::with_capacity(regions.len());
    for &(start, data) in regions {
        let end = checked_end(start, data.len())?;
        if end > len {
            return Err(invalid("range exceeds preallocated file length"));
        }
        if !data.is_empty() {
            ranges.push((start, end));
        }
    }
    ranges.sort_unstable();
    if ranges.windows(2).any(|w| w[0].1 > w[1].0) {
        return Err(invalid("overlapping write regions"));
    }
    if regions.is_empty() {
        return Ok(());
    }
    let count = workers.min(regions.len()).min(64);
    if count == 1 {
        for &(start, data) in regions {
            write_all(file, start, data)?;
        }
        return Ok(());
    }

    std::thread::scope(|scope| {
        let mut tasks = Vec::with_capacity(count);
        for chunk in regions.chunks(regions.len().div_ceil(count)) {
            tasks.push(scope.spawn(move || -> io::Result<()> {
                for &(start, data) in chunk {
                    write_all(file, start, data)?;
                }
                Ok(())
            }));
        }
        let mut result = Ok(());
        for task in tasks {
            let r = task
                .join()
                .unwrap_or_else(|_| Err(io::Error::other("write worker panicked")));
            if result.is_ok() {
                result = r;
            }
        }
        result
    })
}

/// Independent cursor over a read lease, implementing ordinary Rust Read/Seek.
pub struct Reader<'a, 'f> {
    lease: &'a ReadLease<'f>,
    position: u64,
}
impl<'f> ReadLease<'f> {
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
            let p = std::env::temp_dir().join(format!(
                "fileconcur-{}-{}",
                std::process::id(),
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
pub use path_file::{LockProtocol, PathFile, PathLease};
pub use snapshot::build_snapshot;
#[cfg(test)]
mod upgrade_tests;
