//! Reproducible local workloads. Set FILECONCUR_FULL=1 for the large sparse matrix.
#![forbid(unsafe_code)]
use fileconcur::{IoPool, LockProtocol, PathFile, SharedFile};
use std::{
    fs::{self, File},
    hint::black_box,
    io,
    path::PathBuf,
    sync::Barrier,
    thread,
    time::Instant,
};

struct Temp(PathBuf);
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn random_io(
    size: u64,
    threads: usize,
    ops: usize,
    mode: &str,
    raw: &File,
    shared: &SharedFile,
    striped: &PathFile,
) -> io::Result<()> {
    #[cfg(unix)]
    use std::os::unix::fs::FileExt;
    #[cfg(windows)]
    use std::os::windows::fs::FileExt;
    let barrier = Barrier::new(threads + 1);
    let elapsed = thread::scope(|scope| -> io::Result<_> {
        let mut joins = Vec::new();
        for id in 0..threads {
            let gate = &barrier;
            joins.push(scope.spawn(move || -> io::Result<()> {
                let mut buf = [0u8; 64];
                let mut seed = 1234 + id as u64;
                gate.wait();
                for i in 0..ops {
                    seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                    let offset = ((seed >> 16) % (size / 64)) * 64;
                    match mode {
                        "std-read" => {
                            #[cfg(unix)]
                            let n = raw.read_at(&mut buf, offset)?;
                            #[cfg(windows)]
                            let n = raw.seek_read(&mut buf, offset)?;
                            assert_eq!(n, buf.len());
                        }
                        "shared-read" => shared.read_exact_at(offset, &mut buf)?,
                        "shared-mixed" if i % 5 == 0 => shared.write_all_at(offset, &buf)?,
                        "shared-mixed" => shared.read_exact_at(offset, &mut buf)?,
                        "striped-mixed" if i % 5 == 0 => striped
                            .write_range(offset..offset + 64)?
                            .write_all_at(offset, &buf)?,
                        "striped-mixed" => striped
                            .read_range(offset..offset + 64)?
                            .read_exact_at(offset, &mut buf)?,
                        _ => unreachable!(),
                    }
                    black_box(&buf);
                }
                Ok(())
            }));
        }
        let now = Instant::now();
        barrier.wait();
        for h in joins {
            h.join().unwrap()?;
        }
        Ok(now.elapsed().as_secs_f64())
    })?;
    let total = threads * ops;
    println!(
        "{mode},{},{threads},{total},{:.0}",
        size >> 20,
        total as f64 / elapsed
    );
    Ok(())
}

fn main() -> io::Result<()> {
    let large = std::env::var("FILECONCUR_FULL").as_deref() == Ok("1");
    let sizes: &[u64] = if large {
        &[1, 64, 1024, 10240]
    } else {
        &[1, 16]
    };
    let levels: &[usize] = if large {
        &[1, 2, 4, 8, 16, 32, 64]
    } else {
        &[1, 4]
    };
    let ops: usize = if large { 128 } else { 32 };
    let path = std::env::temp_dir().join(format!("fileconcur-bench-{}", std::process::id()));
    fs::create_dir(&path)?;
    let temp = Temp(path);
    let shared = SharedFile::open(temp.0.join("shared"))?;
    let raw = File::open(shared.path())?;
    let striped = PathFile::new(temp.0.join("striped"), LockProtocol::Striped)?;
    println!("workload,logical_mib,threads,operations,ops_per_sec");
    for &mib in sizes {
        let size = mib << 20;
        shared.write()?.set_len(size)?;
        striped.create_or_write()?.set_len(size)?;
        for &threads in levels {
            for mode in ["std-read", "shared-read", "shared-mixed", "striped-mixed"] {
                random_io(size, threads, ops, mode, &raw, &shared, &striped)?;
            }
        }
    }
    let f = PathFile::new(temp.0.join("batches"), LockProtocol::Native)?;
    f.create_or_write()?.set_len(1 << 20)?;
    let mut buffers: Vec<_> = (0..16).map(|i| (i << 16, vec![0u8; 1 << 16])).collect();
    let iterations = if large { 64 } else { 4 };
    for workers in [1, 4] {
        let pool = IoPool::new(workers)?;
        for reuse in [false, true] {
            let now = Instant::now();
            for _ in 0..iterations {
                if reuse {
                    buffers = pool.read_batch(&f, buffers)?;
                } else {
                    let mut regions: Vec<_> = buffers
                        .iter_mut()
                        .map(|(off, b)| (*off, b.as_mut_slice()))
                        .collect();
                    f.read()?.read_disjoint(&mut regions, workers)?;
                }
            }
            let mode = if reuse { "pool-read" } else { "scoped-read" };
            println!(
                "{mode},1,{workers},{iterations},{:.0}",
                f64::from(iterations) / now.elapsed().as_secs_f64()
            );
            black_box(&buffers);
        }
    }
    Ok(())
}
