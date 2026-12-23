//! Shared acquisition policy. One budget covers the gate and every stripe.
use crate::invalid;
use std::{
    fs::{File, OpenOptions, TryLockError},
    io::{self, ErrorKind},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

/// Structured details carried inside `io::Error`. Use [`FileError::get`] to inspect them.
#[derive(Debug)]
#[non_exhaustive]
pub enum FileError {
    /// A different protocol has already claimed the canonical pathname.
    ProtocolMismatch,
    /// A stable data handle was invalidated by a replacement.
    StaleHandle,
    /// Waiting without a deadline would conflict with this thread's own lease.
    NestedLease,
    /// The lock budget expired. No partial lease was returned.
    LockTimeout(Duration),
    /// Another participant already registered a different stripe layout.
    LayoutMismatch,
    /// The staged bytes failed verification, so publication was cancelled.
    ChecksumMismatch {
        /// CRC-32 supplied by the caller.
        expected: u32,
        /// CRC-32 read from the prepared file.
        actual: u32,
    },
    /// The rename succeeded but directory synchronization failed.
    /// Check the published generation before deciding whether to retry.
    PublishedButUnsynced(io::Error),
}
impl FileError {
    /// Extract details without losing compatibility with standard I/O errors.
    pub fn get(error: &io::Error) -> Option<&Self> {
        error.get_ref()?.downcast_ref()
    }
    pub(crate) fn into_io(self) -> io::Error {
        let kind = match self {
            Self::LockTimeout(_) => ErrorKind::TimedOut,
            Self::LayoutMismatch | Self::ProtocolMismatch => ErrorKind::InvalidInput,
            Self::NestedLease | Self::StaleHandle => ErrorKind::Other,
            Self::ChecksumMismatch { .. } => ErrorKind::InvalidData,
            Self::PublishedButUnsynced(_) => ErrorKind::Other,
        };
        io::Error::new(kind, self)
    }
}
impl std::fmt::Display for FileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::LockTimeout(d) => write!(f, "lock wait exceeded {d:?}"),
            Self::ProtocolMismatch => {
                f.write_str("different lock protocol registered for this path")
            }
            Self::StaleHandle => {
                f.write_str("stale file handle: drop and reopen after replacement")
            }
            Self::NestedLease => {
                f.write_str("conflicting nested lease: release the earlier lease first")
            }
            Self::LayoutMismatch => f.write_str("incompatible or corrupt stripe layout"),
            Self::ChecksumMismatch { expected, actual } => {
                write!(f, "expected CRC-32 {expected:08x}, found {actual:08x}")
            }
            Self::PublishedButUnsynced(e) => {
                write!(f, "file published but directory sync failed: {e}")
            }
        }
    }
}
impl std::error::Error for FileError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        if let Self::PublishedButUnsynced(e) = self {
            Some(e)
        } else {
            None
        }
    }
}

/// Initial and maximum sleep between busy lock attempts.
#[derive(Clone, Copy, Debug)]
pub struct Backoff {
    initial: Duration,
    max: Duration,
}
impl Backoff {
    /// Set a positive first interval and an upper bound for exponential backoff.
    pub fn new(initial: Duration, max: Duration) -> io::Result<Self> {
        if initial.is_zero() || initial > max {
            return Err(invalid("require 0 < initial <= maximum backoff"));
        }
        Ok(Self { initial, max })
    }
}
impl Default for Backoff {
    fn default() -> Self {
        Self {
            initial: Duration::from_micros(100),
            max: Duration::from_millis(8),
        }
    }
}

/// Snapshot of per-handle counters shared by clones. Independent opens have separate counters.
#[derive(Default, Copy, Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct LockStats {
    /// Requests that acquired all their coordination locks.
    pub acquired: usize,
    /// Requests that encountered contention at least once.
    pub contended: usize,
    /// Number of sleeps before retrying a busy lock.
    pub retries: usize,
    /// Requests that exhausted their time budget.
    pub timeouts: usize,
    /// Writers waiting on this path within this process.
    pub waiting_writers: usize,
    /// Lock acquisitions that reused an unlocked sidecar descriptor.
    pub reused_handles: usize,
}

#[derive(Default, Debug)]
struct Counts {
    acquired: AtomicUsize,
    reused: AtomicUsize,
    contended: AtomicUsize,
    retries: AtomicUsize,
    timeouts: AtomicUsize,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Policy {
    counts: Arc<Counts>,
    waiting: Arc<AtomicUsize>,
    idle: Cache,
    #[cfg(feature = "async")]
    pub(crate) cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    pub(crate) backoff: Backoff,
    pub(crate) retry: crate::RetryPolicy,
    pub(crate) timeout: Option<Duration>,
    pub(crate) prefer_writers: bool,
}

#[derive(Clone, Copy)]
pub(crate) enum Wait {
    Default,
    Try,
    Timed(Duration),
}

impl Policy {
    // Independent opens opt into the same in-process writer queue. Weak
    // references ensure one-off paths don't retain their queue forever.
    pub(crate) fn bind(&mut self, path: &Path) {
        use std::collections::HashMap;
        static QUEUES: OnceLock<Mutex<HashMap<PathBuf, Weak<AtomicUsize>>>> = OnceLock::new();
        let mut q = QUEUES
            .get_or_init(Default::default)
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(v) = q.get(path).and_then(Weak::upgrade) {
            self.waiting = v;
            return;
        }
        if q.len() >= 128 {
            q.retain(|_, v| v.strong_count() != 0)
        }
        q.insert(path.to_owned(), Arc::downgrade(&self.waiting));
    }
    pub(crate) fn stats(&self) -> LockStats {
        let c = &self.counts;
        LockStats {
            acquired: c.acquired.load(Relaxed),
            reused_handles: c.reused.load(Relaxed),
            contended: c.contended.load(Relaxed),
            retries: c.retries.load(Relaxed),
            timeouts: c.timeouts.load(Relaxed),
            waiting_writers: self.waiting.load(Relaxed),
        }
    }
    pub(crate) fn start(&self, wait: Wait, writer: bool) -> Attempt<'_> {
        if writer {
            self.waiting.fetch_add(1, Relaxed);
        }
        Attempt {
            policy: self,
            writer,
            busy: false,
            start: Instant::now(),
            delay: self.backoff.initial,
            wait: match wait {
                Wait::Default => self.timeout.map_or(Wait::Default, Wait::Timed),
                other => other,
            },
        }
    }
}

/// A distinct open file description per lock. Unlock explicitly to avoid transient
/// inherited descriptors prolonging flock during concurrent subprocess creation.
type Holdings = Arc<Mutex<Vec<(Arc<Path>, bool)>>>;
thread_local! {static HELD:Holdings=Default::default();}
fn conflicts(path: &Path, write: bool) -> bool {
    HELD.with(|held| {
        held.lock()
            .unwrap()
            .iter()
            .any(|(key, w)| key.as_ref() == path && (*w || write))
    })
}

#[derive(Debug)]
struct Entry {
    name: Arc<Path>,
    file: File,
}
type Cache = Arc<Mutex<Vec<Entry>>>;
pub(crate) struct Guard {
    entry: Option<Entry>,
    held: Holdings,
    write: bool,
    cache: Cache,
}
impl Guard {
    fn track(entry: Entry, write: bool, cache: Cache) -> Self {
        let held = HELD.with(Arc::clone);
        held.lock().unwrap().push((entry.name.clone(), write));
        Self {
            entry: Some(entry),
            write,
            held,
            cache,
        }
    }
}
impl Drop for Guard {
    fn drop(&mut self) {
        let Some(entry) = self.entry.take() else {
            return;
        };
        let unlocked = entry.file.unlock().is_ok();
        let mut held = self.held.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(i) = held
            .iter()
            .position(|(key, write)| Arc::ptr_eq(key, &entry.name) && *write == self.write)
        {
            held.swap_remove(i);
        }
        drop(held);
        // Every live lease owns a distinct open file description. Discard a
        // descriptor if unlocking failed or the per-handle cache is full.
        if unlocked {
            let mut idle = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            if idle.len() < 16 {
                idle.push(entry)
            }
        }
    }
}
pub(crate) struct Attempt<'a> {
    policy: &'a Policy,
    writer: bool,
    busy: bool,
    start: Instant,
    delay: Duration,
    wait: Wait,
}
impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        if self.writer {
            self.policy.waiting.fetch_sub(1, Relaxed);
        }
    }
}
impl Attempt<'_> {
    pub(crate) fn finish(self) {
        self.policy.counts.acquired.fetch_add(1, Relaxed);
    }
    fn contention(&mut self) {
        if !self.busy {
            self.policy.counts.contended.fetch_add(1, Relaxed);
            self.busy = true;
        }
    }
    fn expired(&self, d: Duration) -> io::Error {
        self.policy.counts.timeouts.fetch_add(1, Relaxed);
        FileError::LockTimeout(d).into_io()
    }
    fn cancellable(&self) -> bool {
        #[cfg(feature = "async")]
        {
            self.policy.cancel.is_some()
        }
        #[cfg(not(feature = "async"))]
        {
            false
        }
    }
    fn check_cancel(&self) -> io::Result<()> {
        #[cfg(feature = "async")]
        if self
            .policy
            .cancel
            .as_ref()
            .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire))
        {
            return Err(io::Error::new(
                ErrorKind::Interrupted,
                "operation cancelled while waiting",
            ));
        }
        Ok(())
    }
    fn pause(&mut self) -> io::Result<()> {
        self.check_cancel()?;
        self.contention();
        let delay = match self.wait {
            Wait::Try => return Err(ErrorKind::WouldBlock.into()),
            Wait::Timed(d) => self.delay.min(d.saturating_sub(self.start.elapsed())),
            Wait::Default => self.delay,
        };
        if !delay.is_zero() {
            self.policy.counts.retries.fetch_add(1, Relaxed);
            std::thread::sleep(delay);
            self.delay = self.delay.saturating_mul(2).min(self.policy.backoff.max);
        }
        if let Wait::Timed(d) = self.wait
            && self.start.elapsed() >= d
        {
            return Err(self.expired(d));
        }
        Ok(())
    }
    pub(crate) fn admit_reader(&mut self, gate: &Path) -> io::Result<()> {
        while self.policy.prefer_writers && self.policy.waiting.load(Relaxed) > 0 {
            if matches!(self.wait, Wait::Default) && conflicts(gate, true) {
                return Err(FileError::NestedLease.into_io());
            }
            self.pause()?;
        }
        Ok(())
    }
    pub(crate) fn lock(&mut self, path: &Path, exclusive: bool) -> io::Result<Guard> {
        self.check_cancel()?;
        let cached = {
            let mut idle = self.policy.idle.lock().unwrap();
            idle.iter()
                .rposition(|e| e.name.as_ref() == path)
                .map(|i| idle.swap_remove(i))
        };
        let entry = if let Some(e) = cached {
            self.policy.counts.reused.fetch_add(1, Relaxed);
            e
        } else {
            Entry {
                name: Arc::from(path),
                file: OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(path)?,
            }
        };
        let f = &entry.file;
        loop {
            self.check_cancel()?;
            let attempt = if exclusive {
                f.try_lock()
            } else {
                f.try_lock_shared()
            };
            match attempt {
                Ok(()) => return Ok(Guard::track(entry, exclusive, self.policy.idle.clone())),
                Err(TryLockError::Error(e)) => return Err(e),
                Err(TryLockError::WouldBlock) if matches!(self.wait, Wait::Default) => {
                    if conflicts(path, exclusive) {
                        return Err(FileError::NestedLease.into_io());
                    }
                    self.contention();
                    if self.cancellable() {
                        self.pause()?;
                        continue;
                    }
                    if exclusive {
                        f.lock()?
                    } else {
                        f.lock_shared()?
                    }
                    return Ok(Guard::track(entry, exclusive, self.policy.idle.clone()));
                }
                Err(TryLockError::WouldBlock) => self.pause()?,
            }
        }
    }
}
