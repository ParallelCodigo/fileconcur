//! Reproducible stress tests. Run explicitly with cargo run --release --example qualify -- quick.
#![forbid(unsafe_code)]
use fileconcur::{FileOptions, LockProtocol, PathFile, SharedFile, crc32};
use std::{
    env, fs,
    io::{self, ErrorKind, Write},
    path::{Path, PathBuf},
    process::{Command, exit},
    sync::Barrier,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

struct Scratch(PathBuf);
impl Scratch {
    fn new() -> io::Result<Self> {
        let id = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = env::temp_dir().join(format!("fileconcur-qualify-{}-{id}", std::process::id()));
        fs::create_dir(&dir)?;
        Ok(Self(dir))
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn check_len(root: &Path, bytes: u64) -> io::Result<()> {
    let f = SharedFile::open(root.join("limits"))?;
    let mut lease = f.write()?;
    lease.set_len(bytes)?;
    for offset in [0, bytes / 2, bytes - 8] {
        lease.write_all_at(offset, &offset.to_le_bytes())?
    }
    for offset in [0, bytes / 2, bytes - 8] {
        let mut buf = [0; 8];
        lease.read_exact_at(offset, &mut buf)?;
        assert_eq!(u64::from_le_bytes(buf), offset);
    }
    assert_eq!(lease.len()?, bytes);
    println!("boundary checks: {bytes} logical bytes");
    Ok(())
}

fn randomized(root: &Path, n: usize) -> io::Result<()> {
    let f = SharedFile::open(root.join("random"))?;
    let mut model = vec![0u8; 1 << 20];
    f.write()?.set_len(model.len() as u64)?;
    let mut state = 0x9e3779b97f4a7c15_u64;
    for start in (0..n).step_by(128) {
        let mut w = f.write()?;
        for _ in start..(start + 128).min(n) {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let at = (state as usize >> 1) % (model.len() - 7);
            let data = &mut model[at..at + 8];
            if state & 1 == 0 {
                let value = state.to_le_bytes();
                w.write_all_at(at as u64, &value)?;
                data.copy_from_slice(&value);
            } else {
                let mut actual = [0; 8];
                w.read_exact_at(at as u64, &mut actual)?;
                assert_eq!(actual.as_slice(), &*data);
            }
        }
    }
    assert_eq!(fs::read(f.path())?, model);
    println!("{n} randomized positioned reads/writes and final image match");
    Ok(())
}

fn increment(f: &SharedFile, n: u64) -> io::Result<()> {
    for _ in 0..n {
        let mut w = f.write_timeout(Duration::from_secs(60))?;
        let mut buf = [0; 8];
        w.read_exact_at(0, &mut buf)?;
        w.write_all_at(0, &(u64::from_le_bytes(buf) + 1).to_le_bytes())?;
    }
    Ok(())
}
fn counter(f: &SharedFile) -> io::Result<u64> {
    let mut buf = [0; 8];
    f.read_exact_at(0, &mut buf)?;
    Ok(u64::from_le_bytes(buf))
}
fn threads(dir: &Path, n: usize) -> io::Result<()> {
    let f = SharedFile::open(dir.join("threads"))?;
    f.write_all_at(0, &0u64.to_le_bytes())?;
    let start = Barrier::new(n);
    thread::scope(|scope| -> io::Result<()> {
        let mut joins = Vec::new();
        for _ in 0..n {
            joins.push(scope.spawn(|| {
                start.wait();
                increment(&f, 8)
            }));
        }
        for h in joins {
            h.join().unwrap()?
        }
        Ok(())
    })?;
    assert_eq!(counter(&f)?, 8 * n as u64);
    println!("{n} threads, all increments accounted for");
    Ok(())
}
fn child(dir: &Path, id: &str) -> io::Result<()> {
    let f = SharedFile::open_existing(dir.join("processes"))?;
    assert!(matches!(f.try_write(),Err(e) if e.kind()==ErrorKind::WouldBlock));
    assert!(matches!(f.try_read(),Err(e) if e.kind()==ErrorKind::WouldBlock));
    fs::write(dir.join(format!("ready-{id}")), b"")?;
    increment(&f, 16)
}
fn processes(dir: &Path, n: usize) -> io::Result<()> {
    let f = SharedFile::open(dir.join("processes"))?;
    let mut w = f.write()?;
    w.write_all_at(0, &0u64.to_le_bytes())?;
    let mut children = vec![];
    for id in 0..n {
        children.push(
            Command::new(env::current_exe()?)
                .arg("worker")
                .arg(dir)
                .arg(id.to_string())
                .spawn()?,
        );
    }
    let start = Instant::now();
    while (0..n).any(|id| !dir.join(format!("ready-{id}")).exists()) {
        assert!(
            start.elapsed() < Duration::from_secs(45),
            "workers did not reach barrier"
        );
        thread::sleep(Duration::from_millis(5));
    }
    drop(w);
    for (id, mut c) in children.into_iter().enumerate() {
        assert!(c.wait()?.success());
        fs::remove_file(dir.join(format!("ready-{id}")))?;
    }
    assert_eq!(counter(&f)?, 16 * n as u64);
    println!("{n} processes, all conflicting accesses rejected and increments accounted for");
    Ok(())
}
fn crash(dir: &Path, phase: &str) -> io::Result<()> {
    let f = PathFile::new(dir.join("crash"), LockProtocol::Native)?;
    f.atomic_update::<()>(|candidate| {
        if phase == "0" {
            exit(73)
        }
        candidate.set_len(0)?;
        if phase == "1" {
            exit(73)
        }
        candidate.append(b"incomplete")?;
        if phase == "2" {
            exit(73)
        }
        candidate.append(b" never committed")?;
        exit(73)
    })
}
fn interruptions(dir: &Path, n: usize) -> io::Result<()> {
    let f = PathFile::new(dir.join("crash"), LockProtocol::Native)?;
    f.publish_verified(4, &[(0, b"live")], 1)?;
    let exe = env::current_exe()?;
    for i in 0..n {
        let status = Command::new(&exe)
            .arg("crash")
            .arg(dir)
            .arg((i % 4).to_string())
            .status()?;
        assert_eq!(status.code(), Some(73));
        assert!(f.recover()?);
        assert_eq!(fs::read(f.path())?, b"live");
        if (i + 1) % 1000 == 0 {
            println!("recovered {} abruptly exited children", i + 1)
        }
    }
    assert!(!f.recover()?);
    println!("{n} interrupted publications, live image intact");
    Ok(())
}

fn soak(dir: &Path, seconds: u64) -> io::Result<()> {
    let stable = SharedFile::open(dir.join("soak-counter"))?;
    stable.write_all_at(0, &0u64.to_le_bytes())?;
    let file = FileOptions::new()
        .block_size(512)
        .stripes(4)
        .timeout(Duration::from_secs(5))
        .open(dir.join("soak"))?;
    let baseline = [0; 1024];
    file.publish_verified(1024, &[(0, &baseline)], 1)?;
    let mut tick = 0u64;
    let mut active = Duration::ZERO;
    let mut gaps = 0;
    let start = Instant::now();
    let mut previous = start;
    let mut report = Duration::ZERO;
    println!(
        "START fileconcur={} target_seconds={seconds} pid={}",
        env!("CARGO_PKG_VERSION"),
        std::process::id()
    );
    io::stdout().flush()?;
    while active < Duration::from_secs(seconds) {
        tick += 1;
        increment(&stable, 1)?;
        assert_eq!(counter(&stable)?, tick);
        let bytes = tick.to_le_bytes();
        {
            let mut w = file.write_ranges(&[512..520, 0..8])?;
            w.write_all_at(0, &bytes)?;
            w.write_all_at(512, &bytes)?;
            assert!(matches!(file.try_read_range(0..8),Err(e) if e.kind()==ErrorKind::WouldBlock));
        }
        let mut observed = [0; 1024];
        file.read()?.read_exact_at(0, &mut observed)?;
        let mut expected = [0; 1024];
        expected[..8].copy_from_slice(&bytes);
        expected[512..520].copy_from_slice(&bytes);
        assert_eq!(observed, expected);
        if tick % 300 == 1 {
            file.atomic_update(|work| {
                assert_eq!(work.crc32()?, crc32(&expected));
                Ok(())
            })?;
            assert_eq!(file.read()?.crc32()?, crc32(&expected));
        }
        thread::sleep(Duration::from_secs(1));
        let now = Instant::now();
        let delta = now.duration_since(previous);
        if delta <= Duration::from_secs(5) {
            active += delta
        } else {
            gaps += 1
        }
        previous = now;
        if tick == 1 || active.saturating_sub(report) >= Duration::from_secs(60) {
            println!(
                "CHECK ticks={tick} active_seconds={} gaps={gaps}",
                active.as_secs()
            );
            io::stdout().flush()?;
            report = active;
        }
    }
    assert_eq!(counter(&stable)?, tick);
    println!(
        "PASS active_seconds={} ticks={tick} gaps={gaps} elapsed_seconds={}",
        active.as_secs(),
        start.elapsed().as_secs()
    );
    Ok(())
}
fn main() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    let mode = args.next().unwrap_or_default();
    if mode == "worker" || mode == "crash" {
        let path = PathBuf::from(args.next().expect("child path"));
        let id = args.next().unwrap().into_string().unwrap();
        assert!(id.parse::<usize>().is_ok());
        return if mode == "worker" {
            child(&path, &id)
        } else {
            crash(&path, &id)
        };
    }
    let scratch = Scratch::new()?;
    let dir = &scratch.0;
    if mode == "soak" {
        return soak(dir, 86400);
    }
    if mode == "soak-smoke" {
        return soak(dir, 3);
    }
    let full = mode == "full";
    if !full && mode != "quick" {
        return Err(io::Error::other("use quick, full, soak-smoke or soak"));
    }
    if full && !cfg!(target_os = "linux") {
        return Err(io::Error::other(
            "full requires a Linux sparse-file test volume",
        ));
    }
    for size in [1024, 1 << 20] {
        check_len(dir, size)?
    }
    if full {
        for size in [1 << 30, 10 << 30, 100 << 30] {
            check_len(dir, size)?
        }
    }
    for n in [1, 2, 4, 8, 16, 32, 64, 128, 256] {
        if full || n <= 8 {
            threads(dir, n)?
        }
        if n <= 64 && (full || n <= 4) {
            processes(dir, n)?
        }
    }
    randomized(dir, if full { 10_000_000 } else { 4096 })?;
    interruptions(dir, if full { 10_000 } else { 8 })?;
    println!("Qualification passed");
    Ok(())
}
