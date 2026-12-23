//! Shared acquisition policy. One budget covers the gate and every stripe.
use crate::invalid;
use std::{
    fs::{File, OpenOptions, TryLockError},
    io::{self, ErrorKind},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

/// Structured details carried inside `io::Error`. Use [`FileError::get`] to inspect them.
#[derive(Debug)]
#[non_exhaustive]
pub enum FileError {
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
            Self::LayoutMismatch => ErrorKind::InvalidInput,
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
pub struct LockStats {
    /// Requests that acquired all their coordination locks.
    pub acquired: usize,
    /// Requests that encountered contention at least once.
    pub contended: usize,
    /// Number of sleeps before retrying a busy lock.
    pub retries: usize,
    /// Requests that exhausted their time budget.
    pub timeouts: usize,
    /// Whole-file writers currently trying to acquire locks.
    pub waiting_writers: usize,
}

#[derive(Default, Debug)]
struct Counts {
    acquired: AtomicUsize,
    contended: AtomicUsize,
    retries: AtomicUsize,
    timeouts: AtomicUsize,
    writers: AtomicUsize,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Policy {
    counts: Arc<Counts>,
    pub(crate) backoff: Backoff,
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
    pub(crate) fn stats(&self) -> LockStats {
        let c = &self.counts;
        LockStats {
            acquired: c.acquired.load(Relaxed),
            contended: c.contended.load(Relaxed),
            retries: c.retries.load(Relaxed),
            timeouts: c.timeouts.load(Relaxed),
            waiting_writers: c.writers.load(Relaxed),
        }
    }
    pub(crate) fn start(&self, wait: Wait, writer: bool) -> Attempt<'_> {
        if writer {
            self.counts.writers.fetch_add(1, Relaxed);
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
pub(crate) struct Guard(pub(crate) File);
impl Drop for Guard {
    fn drop(&mut self) {
        let _ = self.0.unlock();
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
            self.policy.counts.writers.fetch_sub(1, Relaxed);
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
    fn pause(&mut self) -> io::Result<()> {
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
    // Only whole writers announce intent. A range writer may legitimately run
    // concurrently with a reader of other stripes, so never gate on stripe locks.
    pub(crate) fn admit_reader(&mut self) -> io::Result<()> {
        while self.policy.prefer_writers && self.policy.counts.writers.load(Relaxed) > 0 {
            self.pause()?;
        }
        Ok(())
    }
    pub(crate) fn lock(&mut self, path: &Path, exclusive: bool) -> io::Result<Guard> {
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        loop {
            let attempt = if exclusive {
                f.try_lock()
            } else {
                f.try_lock_shared()
            };
            match attempt {
                Ok(()) => return Ok(Guard(f)),
                Err(TryLockError::Error(e)) => return Err(e),
                Err(TryLockError::WouldBlock) if matches!(self.wait, Wait::Default) => {
                    self.contention();
                    if exclusive {
                        f.lock()?
                    } else {
                        f.lock_shared()?
                    }
                    return Ok(Guard(f));
                }
                Err(TryLockError::WouldBlock) => self.pause()?,
            }
        }
    }
}
