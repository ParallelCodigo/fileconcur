//! Bounded executor-neutral offload.
use crate::{PathFile, StagedFile, invalid};
use std::{
    future::Future,
    io,
    pin::Pin,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    task::{Context, Poll, Waker},
    thread,
};
type Job = Box<dyn FnOnce() + Send + 'static>;

/// Fixed worker set for blocking file operations. The final sender closing
/// lets workers drain accepted requests and exit. Submission never waits for space.
#[derive(Clone)]
pub struct AsyncPool {
    tx: mpsc::SyncSender<Job>,
}
impl AsyncPool {
    /// Start 1 to 64 workers with a bounded queue. A full queue returns WouldBlock.
    pub fn new(workers: usize, capacity: usize) -> io::Result<Self> {
        if !(1..=64).contains(&workers) || !(1..=65536).contains(&capacity) {
            return Err(invalid("expected 1..=64 workers and 1..=65536 queued jobs"));
        }
        let (tx, rx) = mpsc::sync_channel::<Job>(capacity);
        let rx = Arc::new(Mutex::new(rx));
        for _ in 0..workers {
            let input = rx.clone();
            thread::Builder::new()
                .name("fileconcur-async".into())
                .spawn(move || {
                    loop {
                        let received = input.lock().unwrap().recv();
                        let Ok(job) = received else { break };
                        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
                    }
                })?;
        }
        Ok(Self { tx })
    }
    fn shared() -> io::Result<Self> {
        static POOL: OnceLock<AsyncPool> = OnceLock::new();
        static INIT: Mutex<()> = Mutex::new(());
        if let Some(p) = POOL.get() {
            return Ok(p.clone());
        }
        let _lock = INIT.lock().unwrap();
        if let Some(p) = POOL.get() {
            return Ok(p.clone());
        }
        let workers = thread::available_parallelism()
            .map_or(2, usize::from)
            .clamp(2, 8);
        let p = Self::new(workers, workers * 16)?;
        let _ = POOL.set(p.clone());
        Ok(p)
    }
    /// Submit on first poll. Dropping a future skips jobs still queued and signals
    /// pending lock waits. Running I/O and user code can finish after cancellation.
    /// Never wait for work submitted to the same saturated pool from inside a job.
    pub async fn run<T: Send + 'static>(
        &self,
        file: &PathFile,
        job: impl FnOnce(PathFile) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let mut file = file.clone();
        let flag = Arc::new(AtomicBool::new(false));
        file.policy.cancel = Some(flag.clone());
        let shared = Arc::new(Mutex::new(State {
            result: None,
            waker: None,
        }));
        let pending = Pending {
            shared: shared.clone(),
            flag: flag.clone(),
            done: false,
        };
        let task = move || {
            if flag.load(Ordering::Acquire) {
                return;
            }
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| job(file)))
                .unwrap_or_else(|_| Err(io::Error::other("async file operation panicked")));
            let waker = {
                let mut state = shared.lock().unwrap();
                state.result = Some(result);
                state.waker.take()
            };
            if let Some(w) = waker {
                w.wake()
            }
        };
        self.tx.try_send(Box::new(task)).map_err(|e| match e {
            mpsc::TrySendError::Full(_) => {
                io::Error::new(io::ErrorKind::WouldBlock, "async queue full")
            }
            mpsc::TrySendError::Disconnected(_) => io::Error::other("async pool stopped"),
        })?;
        pending.await
    }
}
struct State<T> {
    result: Option<io::Result<T>>,
    waker: Option<Waker>,
}
struct Pending<T> {
    shared: Arc<Mutex<State<T>>>,
    flag: Arc<AtomicBool>,
    done: bool,
}
impl<T> Drop for Pending<T> {
    fn drop(&mut self) {
        if !self.done {
            self.flag.store(true, Ordering::Release);
            let waker = self.shared.lock().unwrap().waker.take();
            drop(waker);
        }
    }
}
impl<T> Future for Pending<T> {
    type Output = io::Result<T>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let new_waker = cx.waker().clone();
        let mut s = self.shared.lock().unwrap();
        if let Some(r) = s.result.take() {
            drop(s);
            self.done = true;
            Poll::Ready(r)
        } else {
            let old = s.waker.replace(new_waker);
            drop(s);
            drop(old);
            Poll::Pending
        }
    }
}
impl PathFile {
    /// Use the process-wide bounded pool. A full queue returns WouldBlock.
    /// Dropping the future cancels queued jobs and requests cancellation at lock waits.
    /// The worker may finish a started edit. See [`AsyncPool::run`].
    ///
    /// ```no_run
    /// # use fileconcur::PathFile;
    /// # async fn example(file:PathFile)->std::io::Result<()>{
    /// let size=file.run_async(|file|file.read()?.len()).await?;
    /// let bytes=file.read_async(0, size.min(1024) as usize).await?;
    /// # Ok(())}
    /// ```
    pub async fn run_async<T: Send + 'static>(
        &self,
        job: impl FnOnce(PathFile) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        AsyncPool::shared()?.run(self, job).await
    }
    /// Read exactly `len` bytes on a background thread. See [`Self::run_async`].
    pub async fn read_async(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.run_async(move |file| {
            let lease = file.read()?;
            if crate::checked_end(offset, len)? > lease.len()? && len != 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            let mut data = Vec::new();
            data.try_reserve_exact(len).map_err(io::Error::other)?;
            data.resize(len, 0);
            lease.read_exact_at(offset, &mut data)?;
            Ok(data)
        })
        .await
    }
    /// Write an owned buffer in place. Once started this can outlive the future.
    pub async fn write_async(&self, offset: u64, data: Vec<u8>) -> io::Result<()> {
        self.run_async(move |file| file.write()?.write_all_at(offset, &data))
            .await
    }
    /// Run an atomic update off the executor thread. Dropping the future does
    /// not roll back the operation or prevent publication after it starts.
    pub async fn atomic_update_async<T: Send + 'static>(
        &self,
        edit: impl FnOnce(&mut StagedFile<'_>) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        self.run_async(move |file| file.atomic_update(edit)).await
    }
}
