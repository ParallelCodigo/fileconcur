//! End-to-end latency including lock acquisition. Values in nanoseconds.
#![forbid(unsafe_code)]
use fileconcur::{LockProtocol, PathFile, SharedFile};
use std::{fs, hint::black_box, io, time::Instant};
fn measure(mode: &str, mut op: impl FnMut(usize) -> io::Result<()>) -> io::Result<()> {
    for i in 0..64 {
        op(i)?
    }
    let mut samples = Vec::with_capacity(4096);
    for i in 0..4096 {
        let now = Instant::now();
        op(i)?;
        samples.push(now.elapsed().as_nanos());
    }
    samples.sort_unstable();
    let at = |p: usize| samples[(samples.len() * p).div_ceil(100) - 1];
    println!("{mode},{},{},{},{}", samples.len(), at(50), at(95), at(99));
    Ok(())
}
fn main() -> io::Result<()> {
    let dir = std::env::temp_dir().join(format!("fileconcur-latency-{}", std::process::id()));
    fs::create_dir(&dir)?;
    let result = (|| {
        let stable = SharedFile::open(dir.join("native"))?;
        stable.write()?.set_len(1 << 20)?;
        let striped = PathFile::new(dir.join("striped"), LockProtocol::Striped)?;
        striped.create_or_write()?.set_len(1 << 20)?;
        let mut b = [0; 64];
        println!("operation,samples,p50_ns,p95_ns,p99_ns");
        measure("read", |i| {
            stable.read_exact_at((i * 64) as u64, &mut b)?;
            black_box(&b);
            Ok(())
        })?;
        measure("write", |i| stable.write_all_at((i * 64) as u64, &b))?;
        measure("striped", |i| {
            let off = ((i * 8191) % (1_048_576 - 64)) as u64;
            striped
                .read_range(off..off + 64)?
                .read_exact_at(off, &mut b)
        })
    })();
    fs::remove_dir_all(dir)?;
    result
}
