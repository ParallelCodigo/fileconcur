use crate::{Backoff, LockProtocol, PathFile, SharedFile, invalid, locking::Policy};
use std::{io, path::Path, time::Duration};

pub(crate) const MAX_STRIPES: usize = 256;

#[derive(Clone, Debug)]
pub(crate) struct Layout {
    pub(crate) stripes: usize,
    pub(crate) block: u64,
}
impl Default for Layout {
    fn default() -> Self {
        Self {
            stripes: 32,
            block: 64 * 1024,
        }
    }
}

/// Build a [`PathFile`] or a stable [`SharedFile`]. Options are local to each open.
/// All striped participants must use the same block size and stripe count.
///
/// ```no_run
/// use fileconcur::FileOptions;
/// use std::time::Duration;
/// let file = FileOptions::new().stripes(128).block_size(4096)
///     .workers(8).timeout(Duration::from_secs(3)).open("data.bin")?;
/// file.create_or_write()?.set_len(8192)?;
/// file.write_ranges(&[0..4, 4096..4100])?.write_all_at(4096, b"more")?;
/// # Ok::<(),std::io::Error>(())
/// ```
#[derive(Clone, Debug, Default)]
pub struct FileOptions {
    protocol: Option<LockProtocol>,
    layout: Option<Layout>,
    workers: Option<usize>,
    timeout: Option<Duration>,
    backoff: Backoff,
    prefer_writers: bool,
    read_only: bool,
    retry: crate::RetryPolicy,
    verify: Option<u32>,
}
impl FileOptions {
    /// Use native locks, automatic worker selection and unlimited waiting.
    pub fn new() -> Self {
        Self::default()
    }
    /// Choose one protocol for the entire lifetime of the data path.
    pub fn protocol(mut self, protocol: LockProtocol) -> Self {
        self.protocol = Some(protocol);
        self
    }
    /// Set 1 through 256 stripes. Implies the striped protocol.
    pub fn stripes(mut self, n: usize) -> Self {
        self.layout.get_or_insert_with(Layout::default).stripes = n;
        self
    }
    /// Set a positive block size in bytes. Implies the striped protocol.
    pub fn block_size(mut self, n: u64) -> Self {
        self.layout.get_or_insert_with(Layout::default).block = n;
        self
    }
    /// Limit automatic batches to 1 through 64 concurrent workers.
    pub fn workers(mut self, n: usize) -> Self {
        self.workers = Some(n);
        self
    }
    /// Bound waits for ordinary lease calls. Explicit timeouts override this.
    pub fn timeout(mut self, d: Duration) -> Self {
        self.timeout = Some(d);
        self
    }
    /// Configure exponential retry delays for timed operations.
    pub fn backoff(mut self, b: Backoff) -> Self {
        self.backoff = b;
        self
    }
    /// Ask new readers to wait behind queued whole writers on this handle and its clones.
    /// This is local admission control, not a fairness guarantee across processes.
    pub fn prefer_writers(mut self, enable: bool) -> Self {
        self.prefer_writers = enable;
        self
    }
    /// Open only the data file read-only. Sidecars still require write access.
    pub fn read_only(mut self, enable: bool) -> Self {
        self.read_only = enable;
        self
    }
    /// Set retries for transient lease data I/O. Callbacks and rename are never replayed.
    pub fn retry(mut self, retry: crate::RetryPolicy) -> Self {
        self.retry = retry;
        self
    }
    /// Verify the complete file against this expected CRC-32 on each new read.
    /// Selects read-only access. Range-only reads cannot verify an entire file.
    pub fn verify_on_read(mut self, expected: u32) -> Self {
        self.verify = Some(expected);
        self.read_only = true;
        self
    }
    fn policy(&self) -> io::Result<Policy> {
        if self.workers.is_some_and(|n| !(1..=64).contains(&n)) {
            return Err(invalid("workers must be in 1..=64"));
        }
        let mut policy = Policy::default();
        policy.timeout = self.timeout;
        policy.retry = self.retry;
        policy.backoff = self.backoff;
        policy.prefer_writers = self.prefer_writers;
        Ok(policy)
    }
    /// Resolve a pathname without creating data. Layout compatibility is checked
    /// while locked at first use. Use `create_or_write` to create missing data.
    pub fn open(&self, path: impl AsRef<Path>) -> io::Result<PathFile> {
        let mut protocol = self.protocol.unwrap_or(LockProtocol::Native);
        if let Some(layout) = &self.layout {
            if self.protocol.is_some() && protocol != LockProtocol::Striped {
                return Err(invalid("custom layout requires Striped"));
            }
            protocol = LockProtocol::Striped;
            if !(1..=MAX_STRIPES).contains(&layout.stripes) || layout.block == 0 {
                return Err(invalid("require 1..=256 stripes and a positive block size"));
            }
        }
        let mut f = PathFile::new(path, protocol)?;
        f.policy = self.policy()?;
        let key = f.path().to_path_buf();
        f.policy.bind(&key);
        f.layout = self.layout.clone().unwrap_or_default();
        f.workers = self.workers;
        f.read_only = self.read_only || self.verify.is_some();
        f.verify = self.verify;
        Ok(f)
    }
    /// Open or create a stable native read/write handle. No replacement or range locks.
    pub fn open_shared(&self, path: impl AsRef<Path>) -> io::Result<SharedFile> {
        if self.read_only
            || self.verify.is_some()
            || self.layout.is_some()
            || self.protocol.is_some_and(|p| p != LockProtocol::Native)
        {
            return Err(invalid("SharedFile requires native read/write access"));
        }
        SharedFile::open_impl(path.as_ref(), true, self.policy()?, self.workers)
    }
}
