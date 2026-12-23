//! Independent comparison crate. No benchmark dependencies in the shipped library.
#![forbid(unsafe_code)]
use fileconcur::SharedFile;
use memmap2::MmapMut;
use parking_lot::RwLock;
use std::{
    fs::{self, File, OpenOptions},
    hint::black_box,
    io::{self, Read},
    path::PathBuf,
    sync::Barrier,
    thread,
    time::Instant,
};
struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn positioned(f: &File, offset: u64, b: &mut [u8]) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        f.read_exact_at(b, offset)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        if f.seek_read(b, offset)? == b.len() {
            Ok(())
        } else {
            Err(io::ErrorKind::UnexpectedEof.into())
        }
    }
}
fn open_lock(p: &std::path::Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(p)
}
fn main() -> io::Result<()> {
    let p = std::env::temp_dir().join(format!("fileconcur-compare-{}", std::process::id()));
    fs::create_dir(&p)?;
    let tmp = Scratch(p);
    let shared = SharedFile::open(tmp.0.join("data"))?;
    const SIZE: usize = 1 << 20;
    shared.write_all_at(0, &vec![73; SIZE])?;
    let raw = File::open(shared.path())?;
    let local = RwLock::new(File::open(shared.path())?);
    let lock = tmp.0.join("compare.lock");
    // Mapping a live external file requires unsafe code. Use a private preloaded
    // memory-only reference and label it separately from filesystem timings.
    let mut memory = MmapMut::map_anon(SIZE)?;
    File::open(shared.path())?.read_exact(&mut memory)?;
    let memory = memory.make_read_only()?;
    let ops = 1000;
    println!("mode,threads,ops_per_sec");
    for threads in [1, 4, 16] {
        for mode in [
            "std",
            "fileconcur",
            "fs2",
            "fs4",
            "parking_lot",
            "memmap2-ram",
        ] {
            let start = Barrier::new(threads + 1);
            let elapsed = thread::scope(|s| -> io::Result<_> {
                let mut joins = vec![];
                for id in 0..threads {
                    let (start, shared, raw, local, lock, memory) =
                        (&start, &shared, &raw, &local, &lock, &memory);
                    joins.push(s.spawn(move || -> io::Result<()> {
                        let mut buf = [0u8; 64];
                        start.wait();
                        for i in 0..ops {
                            let off = ((id + 1) * 1237 + i * 7919) % (SIZE - 64);
                            let offset = off as u64;
                            match mode {
                                "std" => positioned(raw, offset, &mut buf)?,
                                "fileconcur" => shared.read_exact_at(offset, &mut buf)?,
                                "fs2" => {
                                    let f = open_lock(lock)?;
                                    fs2::FileExt::lock_shared(&f)?;
                                    positioned(raw, offset, &mut buf)?;
                                    fs2::FileExt::unlock(&f)?;
                                }
                                "fs4" => {
                                    let f = open_lock(lock)?;
                                    fs4::fs_std::FileExt::lock_shared(&f)?;
                                    positioned(raw, offset, &mut buf)?;
                                    fs4::fs_std::FileExt::unlock(&f)?;
                                }
                                "parking_lot" => positioned(&local.read(), offset, &mut buf)?,
                                "memmap2-ram" => buf.copy_from_slice(&memory[off..off + 64]),
                                _ => unreachable!(),
                            }
                            black_box(&buf);
                        }
                        Ok(())
                    }));
                }
                let now = Instant::now();
                start.wait();
                for h in joins {
                    h.join().unwrap()?
                }
                Ok(now.elapsed().as_secs_f64())
            })?;
            println!("{mode},{threads},{:.0}", (threads * ops) as f64 / elapsed);
        }
    }
    Ok(())
}
