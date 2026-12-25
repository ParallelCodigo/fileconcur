//! Validated borrowed batches and an optional reusable pool for owned buffers.
use crate::{
    PathFile, PathLease, ReadLease, Reader, SharedFile, WriteLease, Writer, checked_end, invalid,
    read_exact, write_all,
};
use std::{
    fs::File,
    io,
    sync::{Arc, Mutex, mpsc},
    thread,
};

/// Choose a worker count for a batch, bounded by logical parallelism, batch
/// length, and 64 workers. A small batch uses the calling thread.
pub fn suggested_workers(regions: usize, bytes: usize) -> usize {
    static CPUS: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    let cpus = *CPUS.get_or_init(|| thread::available_parallelism().map_or(1, usize::from));
    cpus.min(regions)
        .min(bytes.div_ceil(64 * 1024))
        .clamp(1, 64)
}
fn count(cap: Option<usize>, regions: usize, sizes: impl Iterator<Item = usize>) -> usize {
    suggested_workers(regions, sizes.fold(0, usize::saturating_add)).min(cap.unwrap_or(64))
}

// Avoid a scratch allocation on the common ordered path. Only sort when
// encountering an out-of-order region or a possible overlap.
pub(crate) fn validate(
    regions: impl Iterator<Item = (u64, usize)> + Clone,
    len: u64,
    exact: bool,
) -> io::Result<()> {
    let mut last = 0;
    let mut sum = 0u64;
    for (start, size) in regions.clone() {
        let end = checked_end(start, size)?;
        if end > len {
            return Err(invalid("range exceeds file length"));
        }
        if size == 0 {
            continue;
        }
        if start < last {
            let mut spans = Vec::with_capacity(regions.size_hint().0);
            for (offset, n) in regions {
                let end = checked_end(offset, n)?;
                if end > len {
                    return Err(invalid("range exceeds file length"));
                }
                if n > 0 {
                    spans.push((offset, end))
                }
            }
            spans.sort_unstable();
            let mut pos = 0;
            for (a, b) in spans {
                if a < pos {
                    return Err(invalid("overlapping regions"));
                }
                if exact && a != pos {
                    return Err(invalid("incomplete snapshot coverage"));
                }
                pos = b;
            }
            if exact && pos != len {
                return Err(invalid("incomplete snapshot coverage"));
            }
            return Ok(());
        }
        last = end;
        sum += size as u64;
    }
    if exact && sum != len {
        return Err(invalid("incomplete snapshot coverage"));
    }
    Ok(())
}

// Join every started task even if a later spawn or I/O operation fails.
fn parallel<T: Send>(
    chunks: impl Iterator<Item = T>,
    job: impl Fn(T) -> io::Result<()> + Sync,
) -> io::Result<()> {
    thread::scope(|scope| {
        let mut tasks = Vec::with_capacity(chunks.size_hint().0);
        let mut result = Ok(());
        for chunk in chunks {
            let f = &job;
            match thread::Builder::new().spawn_scoped(scope, move || f(chunk)) {
                Ok(h) => tasks.push(h),
                Err(e) => {
                    result = Err(e);
                    break;
                }
            }
        }
        for task in tasks {
            let r = task
                .join()
                .unwrap_or_else(|_| Err(io::Error::other("batch worker panicked")));
            result = result.and(r);
        }
        result
    })
}
pub(crate) fn write_regions(
    file: &File,
    regions: &[(u64, &[u8])],
    workers: usize,
) -> io::Result<()> {
    if workers == 0 {
        return Err(invalid("workers must be positive"));
    }
    validate(
        regions.iter().map(|(a, b)| (*a, b.len())),
        file.metadata()?.len(),
        false,
    )?;
    write_validated(file, regions, workers)
}
pub(crate) fn write_validated(
    file: &File,
    regions: &[(u64, &[u8])],
    workers: usize,
) -> io::Result<()> {
    let job = |chunk: &[(u64, &[u8])]| {
        chunk
            .iter()
            .try_for_each(|(offset, data)| write_all(file, *offset, data))
    };
    let count = workers.min(regions.len()).min(64);
    if count <= 1 {
        return job(regions);
    }
    parallel(regions.chunks(regions.len().div_ceil(count)), job)
}
fn read_regions(file: &File, regions: &mut [(u64, &mut [u8])], workers: usize) -> io::Result<()> {
    if workers == 0 {
        return Err(invalid("workers must be positive"));
    }
    validate(
        regions.iter().map(|(a, b)| (*a, b.len())),
        file.metadata()?.len(),
        false,
    )?;
    let job = |chunk: &mut [(u64, &mut [u8])]| {
        chunk
            .iter_mut()
            .try_for_each(|(offset, data)| read_exact(file, *offset, data))
    };
    let count = workers.min(regions.len()).min(64);
    if count <= 1 {
        return job(regions);
    }
    parallel(regions.chunks_mut(regions.len().div_ceil(count)), job)
}

impl<'f> ReadLease<'f> {
    /// Read disjoint preallocated ranges. Validate the entire request before filling any buffer.
    pub fn read_disjoint(
        &self,
        regions: &mut [(u64, &mut [u8])],
        workers: usize,
    ) -> io::Result<()> {
        read_regions(self.file, regions, workers)
    }
    /// Start a standard buffered reader at offset zero.
    pub fn buffered_reader(&self, capacity: usize) -> io::BufReader<Reader<'_, 'f>> {
        io::BufReader::with_capacity(capacity.max(1), self.cursor())
    }
}
impl<'f> WriteLease<'f> {
    /// Start a buffered writer at offset zero. Explicitly flush it before syncing the lease.
    pub fn buffered_writer(&mut self, capacity: usize) -> io::BufWriter<Writer<'_, 'f>> {
        io::BufWriter::with_capacity(capacity.max(1), self.cursor())
    }
}
impl PathLease {
    /// Read disjoint regions within this lease's allowed ranges.
    pub fn read_disjoint(
        &self,
        regions: &mut [(u64, &mut [u8])],
        workers: usize,
    ) -> io::Result<()> {
        for (offset, buffer) in &*regions {
            self.check(*offset, buffer.len(), false)?
        }
        read_regions(&self.file, regions, workers)
    }
}
impl PathFile {
    /// Use one whole-file read lease and adapt worker count to batch size.
    pub fn read_batch(&self, regions: &mut [(u64, &mut [u8])]) -> io::Result<()> {
        let n = count(
            self.workers,
            regions.len(),
            regions.iter().map(|x| x.1.len()),
        );
        self.read()?.read_disjoint(regions, n)
    }
    /// Use one exclusive lease for a preallocated, nonoverlapping batch.
    pub fn write_batch(&self, regions: &[(u64, &[u8])]) -> io::Result<()> {
        let n = count(
            self.workers,
            regions.len(),
            regions.iter().map(|x| x.1.len()),
        );
        self.write()?.write_disjoint(regions, n)
    }
}
impl SharedFile {
    /// Use one shared lease for a disjoint read batch.
    pub fn read_batch(&self, regions: &mut [(u64, &mut [u8])]) -> io::Result<()> {
        let n = count(
            self.0.workers,
            regions.len(),
            regions.iter().map(|x| x.1.len()),
        );
        self.read()?.read_disjoint(regions, n)
    }
    /// Use one exclusive lease for a preallocated disjoint write batch.
    pub fn write_batch(&self, regions: &[(u64, &[u8])]) -> io::Result<()> {
        let n = count(
            self.0.workers,
            regions.len(),
            regions.iter().map(|x| x.1.len()),
        );
        self.write()?.write_disjoint(regions, n)
    }
}

/// Reusable offset and buffer pairs for [`IoPool`].
pub type Batch = Vec<(u64, Vec<u8>)>;
/// An individual operation in a reported batch.
#[derive(Debug)]
#[non_exhaustive]
pub enum RegionOutcome {
    /// The complete region was transferred.
    Complete,
    /// The operation failed and may have transferred a prefix.
    Failed(io::Error),
    /// A previous region in this chunk failed, or preflight rejected the batch.
    Skipped,
}
/// Per-region outcomes in input order. Check the report even when no worker failed.
#[must_use]
#[non_exhaustive]
pub struct BatchReport {
    /// Original buffers, including any partially filled read buffers.
    pub buffers: Batch,
    /// One status per input region.
    pub outcomes: Vec<RegionOutcome>,
    /// Lease or validation error before any transfer.
    pub rejected: Option<io::Error>,
}
impl BatchReport {
    /// True only if all requested transfers completed.
    pub fn is_complete(&self) -> bool {
        self.rejected.is_none()
            && self
                .outcomes
                .iter()
                .all(|s| matches!(s, RegionOutcome::Complete))
    }
    fn into_result(self) -> io::Result<Batch> {
        if let Some(e) = self.rejected {
            return Err(e);
        }
        for status in self.outcomes {
            if let RegionOutcome::Failed(e) = status {
                return Err(e);
            }
        }
        Ok(self.buffers)
    }
}
fn process_chunk(
    chunk: &mut Batch,
    mut transfer: impl FnMut(u64, &mut [u8]) -> io::Result<()>,
) -> Vec<RegionOutcome> {
    let mut stop = false;
    chunk
        .iter_mut()
        .map(|(offset, buf)| {
            if stop {
                return RegionOutcome::Skipped;
            }
            match transfer(*offset, buf) {
                Ok(()) => RegionOutcome::Complete,
                Err(e) => {
                    stop = true;
                    RegionOutcome::Failed(e)
                }
            }
        })
        .collect()
}
type Job = Box<dyn FnOnce() + Send>;

/// A bounded pool for repeated whole-file batches with owned buffers. The
/// result has the original order, allowing reuse across calls without copies.
/// No worker is created until the pool is explicitly constructed.
pub struct IoPool {
    tx: Option<mpsc::SyncSender<Job>>,
    threads: Vec<thread::JoinHandle<()>>,
}
impl IoPool {
    /// Start between one and 64 persistent workers. Dropping the pool joins them.
    pub fn new(workers: usize) -> io::Result<Self> {
        if !(1..=64).contains(&workers) {
            return Err(invalid("workers must be in 1..=64"));
        }
        let (tx, rx) = mpsc::sync_channel::<Job>(workers);
        let receiver = Arc::new(Mutex::new(rx));
        let mut pool = Self {
            tx: Some(tx),
            threads: Vec::with_capacity(workers),
        };
        for _ in 0..workers {
            let rx = receiver.clone();
            pool.threads
                .push(
                    thread::Builder::new()
                        .name("fileconcur-io".into())
                        .spawn(move || {
                            loop {
                                let msg = rx.lock().unwrap().recv();
                                match msg {
                                    Ok(job) => job(),
                                    Err(_) => break,
                                }
                            }
                        })?,
                );
        }
        Ok(pool)
    }
    /// Fill the supplied buffers at their respective offsets using one lease.
    pub fn read_batch(&self, file: &PathFile, batch: Batch) -> io::Result<Batch> {
        self.read_batch_report(file, batch)?.into_result()
    }
    /// Write the supplied regions in parallel under one exclusive lease.
    /// Failures after validation can leave partial changes.
    pub fn write_batch(&self, file: &PathFile, batch: Batch) -> io::Result<Batch> {
        self.write_batch_report(file, batch)?.into_result()
    }
    /// Keep buffers and individual read outcomes, including on validation errors.
    /// An outer error indicates pool infrastructure failure.
    pub fn read_batch_report(&self, file: &PathFile, batch: Batch) -> io::Result<BatchReport> {
        self.run(file, batch, false)
    }
    /// Keep buffers and individual write outcomes. Other chunks may complete
    /// after one chunk fails. Inspect rejection and outcomes before retrying.
    pub fn write_batch_report(&self, file: &PathFile, batch: Batch) -> io::Result<BatchReport> {
        self.run(file, batch, true)
    }
    fn run(&self, file: &PathFile, batch: Batch, write: bool) -> io::Result<BatchReport> {
        let preflight = (|| {
            let lease = if write {
                file.write()?.0
            } else {
                file.read()?.0
            };
            validate(
                batch.iter().map(|(a, b)| (*a, b.len())),
                lease.len()?,
                false,
            )?;
            Ok(lease)
        })();
        let lease = match preflight {
            Err(e) => {
                return Ok(BatchReport {
                    outcomes: (0..batch.len()).map(|_| RegionOutcome::Skipped).collect(),
                    buffers: batch,
                    rejected: Some(e),
                });
            }
            Ok(lease) => Arc::new(lease),
        };
        if batch.is_empty() {
            return Ok(BatchReport {
                buffers: batch,
                outcomes: vec![],
                rejected: None,
            });
        }
        // Transfer one chunk per worker, not a channel round-trip for every
        // small I/O. Moving a Vec transfers ownership of its backing allocation.
        let bytes = batch
            .iter()
            .map(|(_, b)| b.len())
            .fold(0, usize::saturating_add);
        // Approximate per-request seek/setup cost so small scattered requests
        // can still use several workers without dispatching one job per region.
        let work = bytes.saturating_add(batch.len().saturating_mul(4096));
        let workers = self
            .threads
            .len()
            .min(file.workers.unwrap_or(64))
            .min(suggested_workers(batch.len(), work));
        let chunk_size = batch.len().div_ceil(workers);
        let chunks = batch.len().div_ceil(chunk_size);
        let (done, results) = mpsc::channel();
        let mut input = batch;
        let mut output = Vec::with_capacity(chunks);
        let mut error = None;
        for index in (0..chunks).rev() {
            let mut chunk = if index == 0 {
                std::mem::take(&mut input)
            } else {
                input.split_off(index * chunk_size)
            };
            let worker = lease.clone();
            let tx = done.clone();
            let job = move || {
                let result = process_chunk(&mut chunk, |offset, buf| {
                    worker.retry.run(|| {
                        if write {
                            write_all(&worker.file, offset, buf)
                        } else {
                            read_exact(&worker.file, offset, buf)
                        }
                    })
                });
                drop(worker);
                let _ = tx.send((index, chunk, result));
            };
            if self.tx.as_ref().unwrap().send(Box::new(job)).is_err() {
                error = Some(io::Error::other("I/O pool unavailable"));
                break;
            }
        }
        drop(done);
        for (i, chunk, result) in results {
            output.push((i, chunk, result));
        }
        if let Some(e) = error {
            return Err(e);
        }
        if output.len() != chunks {
            return Err(io::Error::other("I/O worker stopped early"));
        }
        output.sort_unstable_by_key(|x| x.0);
        let mut ordered = output.into_iter();
        let (_, mut buffers, mut outcomes) = ordered.next().unwrap();
        for (_, mut chunk, mut statuses) in ordered {
            buffers.append(&mut chunk);
            outcomes.append(&mut statuses)
        }
        Ok(BatchReport {
            buffers,
            outcomes,
            rejected: None,
        })
    }
}
impl Drop for IoPool {
    fn drop(&mut self) {
        drop(self.tx.take());
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn injected_full_disk_keeps_partial_progress() {
        let mut batch = vec![(0, vec![1]), (1, vec![2]), (2, vec![3])];
        let report = process_chunk(&mut batch, |off, _| {
            if off == 1 {
                Err(io::ErrorKind::StorageFull.into())
            } else {
                Ok(())
            }
        });
        assert!(
            matches!(&report[..],[RegionOutcome::Complete,RegionOutcome::Failed(e),RegionOutcome::Skipped] if e.kind()==io::ErrorKind::StorageFull)
        );
    }
}
