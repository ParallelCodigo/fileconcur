//! Executor-neutral blocking offload. No runtime dependency.
use crate::{PathFile, StagedFile};
use std::{
    future::poll_fn,
    io,
    sync::{Arc, Mutex},
    task::{Poll, Waker},
    thread,
};

struct State<T> {
    result: Option<io::Result<T>>,
    waker: Option<Waker>,
}

impl PathFile {
    /// Run a complete synchronous operation on a separate thread, including
    /// lock acquisition. Starts on first poll. Dropping a polled future does
    /// not cancel an operation. Use a timeout and bound concurrent calls.
    /// Panics in the job are reported as I/O errors on unwinding builds.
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
        let file = self.clone();
        let state = Arc::new(Mutex::new(State {
            result: None,
            waker: None,
        }));
        let worker = state.clone();
        thread::Builder::new()
            .name("fileconcur-async".into())
            .spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| job(file)))
                    .unwrap_or_else(|_| Err(io::Error::other("async file operation panicked")));
                let waker = {
                    let mut state = worker.lock().unwrap();
                    state.result = Some(result);
                    state.waker.take()
                };
                if let Some(w) = waker {
                    w.wake()
                }
            })?;
        poll_fn(move |cx| {
            let mut state = state.lock().unwrap();
            if let Some(result) = state.result.take() {
                Poll::Ready(result)
            } else {
                state.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await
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
