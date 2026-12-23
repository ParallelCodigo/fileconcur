use fileconcur::{
    Backoff, Durability, FileError, FileOptions, IoPool, LockProtocol, PathFile, PublishOptions,
    SharedFile, crc32, suggested_workers,
};
use std::{
    fs,
    io::{self, ErrorKind, Read, Write},
    path::PathBuf,
    process::Command,
    sync::{
        Arc, Barrier,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

static NEXT: AtomicUsize = AtomicUsize::new(0);
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "fileconcur-05-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&p).unwrap();
        Self(p)
    }
    fn path(&self) -> PathBuf {
        self.0.join("data")
    }
    fn file(&self) -> PathFile {
        PathFile::new(self.path(), LockProtocol::Native).unwrap()
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn error<T>(r: io::Result<T>) -> io::Error {
    match r {
        Err(e) => e,
        Ok(_) => panic!("unexpected success"),
    }
}

#[test]
fn timeout_stats_and_nonblocking_are_distinct() -> io::Result<()> {
    let t = Temp::new();
    let backoff = Backoff::new(Duration::from_millis(1), Duration::from_millis(3))?;
    let file = FileOptions::new().backoff(backoff).open_shared(t.path())?;
    let clone = file.clone();
    let w = file.write()?;
    assert_eq!(error(clone.try_read()).kind(), ErrorKind::WouldBlock);
    let d = Duration::from_millis(15);
    let start = Instant::now();
    let e = error(clone.read_timeout(d));
    assert!(start.elapsed() >= d);
    assert_eq!(e.kind(), ErrorKind::TimedOut);
    assert!(matches!(FileError::get(&e),Some(FileError::LockTimeout(x)) if x==&d));
    drop(w);
    drop(clone.write_timeout(Duration::ZERO)?);
    let s = file.stats();
    assert_eq!((s.acquired, s.contended, s.timeouts), (2, 2, 1));
    assert!(s.retries > 0);
    assert_eq!(s.waiting_writers, 0);
    Ok(())
}
#[test]
fn default_timeout_and_writer_preference() -> io::Result<()> {
    let t = Temp::new();
    let f = FileOptions::new()
        .timeout(Duration::from_millis(10))
        .prefer_writers(true)
        .open(t.path())?;
    drop(f.create_or_write()?);
    let reader = f.read()?;
    assert_eq!(error(f.write()).kind(), ErrorKind::TimedOut);
    let g = f.clone();
    let worker = thread::spawn(move || g.write_timeout(Duration::from_secs(5))?.append(b"done"));
    let start = Instant::now();
    while f.stats().waiting_writers == 0 {
        assert!(start.elapsed() < Duration::from_secs(4));
        thread::yield_now();
    }
    assert_eq!(error(f.try_read()).kind(), ErrorKind::WouldBlock);
    drop(reader);
    assert_eq!(worker.join().unwrap()?, 0);
    assert_eq!(f.try_read()?.len()?, 4);
    Ok(())
}
#[test]
fn invalid_options_do_not_create_data() {
    let t = Temp::new();
    assert!(Backoff::new(Duration::ZERO, Duration::ZERO).is_err());
    assert!(Backoff::new(Duration::from_millis(2), Duration::from_millis(1)).is_err());
    for opts in [
        FileOptions::new().stripes(0),
        FileOptions::new().stripes(257),
        FileOptions::new().block_size(0),
        FileOptions::new().workers(65),
        FileOptions::new().protocol(LockProtocol::Injekt).stripes(4),
    ] {
        assert!(opts.open(t.path()).is_err())
    }
    assert!(
        FileOptions::new()
            .read_only(true)
            .open_shared(t.path())
            .is_err()
    );
    assert!(IoPool::new(0).is_err());
    assert!(IoPool::new(65).is_err());
    assert!(!t.path().exists());
}
#[test]
fn incompatible_layout_rejected_across_handles_and_processes() -> io::Result<()> {
    let t = Temp::new();
    let options = FileOptions::new().block_size(16).stripes(4);
    let f = options.open(t.path())?;
    f.create_or_write()?.set_len(128)?;
    let r = f.read_range(0..4)?;
    let second = options.open(t.path())?;
    assert_eq!(
        error(second.try_write_range(64..68)).kind(),
        ErrorKind::WouldBlock
    );
    drop(second.try_write_range(16..20)?);
    let wrong = FileOptions::new()
        .stripes(4)
        .block_size(32)
        .open(t.path())?;
    let e = error(wrong.try_read());
    assert!(matches!(
        FileError::get(&e),
        Some(FileError::LayoutMismatch)
    ));
    let child = Command::new(std::env::current_exe()?)
        .args(["--exact", "child_process"])
        .env("FC05_LAYOUT", t.path())
        .output()?;
    assert!(child.status.success(), "{child:?}");
    drop(r);
    Ok(())
}
#[test]
fn multi_range_union_rejects_gaps_and_releases_partial_locks() -> io::Result<()> {
    let t = Temp::new();
    let f = FileOptions::new().stripes(4).block_size(8).open(t.path())?;
    f.create_or_write()?.set_len(128)?;
    let mut w = f.write_ranges(&[16..20, 2..6, 0..3, 6..8, 32..36])?;
    w.write_all_at(0, b"12345678")?;
    assert!(w.write_all_at(6, b"bad").is_err());
    assert!(w.read_exact_at(8, &mut [0; 1]).is_err());
    assert!(w.crc32().is_err());
    assert!(w.set_len(9).is_err());
    assert!(w.sync_all().is_err());
    assert!(f.try_write_range(8..12).is_ok());
    drop(w);
    assert!(f.read_ranges(&[]).is_err());
    assert!(f.read_range(2..2).is_err());
    assert!(f.read_range(0..129).is_err());
    let busy = f.read_range(16..20)?;
    let e = error(f.write_ranges_timeout(&[16..20, 0..4], Duration::from_millis(5)));
    assert_eq!(e.kind(), ErrorKind::TimedOut);
    drop(f.try_write_range(0..4)?);
    drop(busy);
    let mut a = [0; 4];
    let mut b = [0; 4];
    f.read_ranges_timeout(&[0..4, 16..20], Duration::from_secs(2))?
        .read_disjoint(&mut [(16, &mut b), (0, &mut a)], 2)?;
    assert_eq!(&a, b"1234");
    Ok(())
}
#[test]
fn opposite_file_orders_and_duplicate_paths() -> io::Result<()> {
    let t = Temp::new();
    let opts = FileOptions::new().timeout(Duration::from_secs(4));
    let a = opts.open(t.path())?;
    let b = opts.open(t.0.join("other"))?;
    a.create_or_write()?.set_len(1)?;
    b.create_or_write()?.set_len(2)?;
    assert!(PathFile::write_many(&[&a, &a]).is_err());
    let start = Barrier::new(2);
    thread::scope(|scope| {
        for reverse in [true, false] {
            let (a, b, start) = (&a, &b, &start);
            scope.spawn(move || {
                start.wait();
                for _ in 0..12 {
                    let files = if reverse { [b, a] } else { [a, b] };
                    let leases = PathFile::write_many(&files).unwrap();
                    assert_eq!(leases[0].len().unwrap(), if reverse { 2 } else { 1 });
                }
            });
        }
    });
    let reads = PathFile::read_many(&[&b, &a])?;
    assert_eq!(reads[0].len()?, 2);
    Ok(())
}
#[test]
fn opposite_stripe_order_never_upgrades_or_self_deadlocks() -> io::Result<()> {
    let t = Temp::new();
    let f = FileOptions::new()
        .block_size(8)
        .stripes(4)
        .timeout(Duration::from_secs(4))
        .open(t.path())?;
    f.create_or_write()?.set_len(32)?;
    let start = Barrier::new(2);
    thread::scope(|scope| {
        for ranges in [[0..8, 16..24], [16..24, 0..8]] {
            let (f, start) = (&f, &start);
            scope.spawn(move || {
                start.wait();
                for _ in 0..10 {
                    let mut lease = f.write_ranges(&ranges).unwrap();
                    let mut buf = [0; 8];
                    lease.read_exact_at(0, &mut buf).unwrap();
                    let next = (u64::from_le_bytes(buf) + 1).to_le_bytes();
                    lease.write_all_at(0, &next).unwrap();
                    lease.write_all_at(16, &next).unwrap();
                }
            });
        }
    });
    let mut buf = [0; 8];
    f.read()?.read_exact_at(16, &mut buf)?;
    assert_eq!(u64::from_le_bytes(buf), 20);
    Ok(())
}
#[test]
fn buffered_and_batched_operations() -> io::Result<()> {
    let t = Temp::new();
    let file = SharedFile::open(t.path())?;
    {
        let mut w = file.write()?;
        let mut buf = w.buffered_writer(32);
        buf.write_all(b"abcdefgh")?;
        buf.flush()?;
    }
    file.write_batch(&[(6, b"GH"), (0, b"AB")])?;
    let mut a = [0; 2];
    let mut b = [0; 2];
    file.read_batch(&mut [(6, &mut b), (0, &mut a)])?;
    assert_eq!((&a, &b), (b"AB", b"GH"));
    let r = file.read()?;
    let mut all = String::new();
    r.buffered_reader(3).read_to_string(&mut all)?;
    assert_eq!(all, "ABcdefGH");
    assert!(r.read_disjoint(&mut [(1, &mut a), (2, &mut b)], 2).is_err());
    assert!(
        r.read_disjoint(&mut [(0, &mut a), (u64::MAX, &mut b)], 2)
            .is_err()
    );
    assert_eq!((&a, &b), (b"AB", b"GH"));
    assert_eq!(suggested_workers(0, 0), 1);
    assert_eq!(suggested_workers(1, usize::MAX), 1);
    Ok(())
}
#[test]
fn pool_reuses_buffers_and_preserves_request_order() -> io::Result<()> {
    let t = Temp::new();
    let f = t.file();
    f.create_or_write()?.set_len(1024)?;
    let pool = IoPool::new(3)?;
    let mut regions: Vec<_> = (0..64u8)
        .rev()
        .map(|i| (u64::from(i) * 16, vec![i; 16]))
        .collect();
    let ptr = regions[0].1.as_ptr();
    regions = pool.write_batch(&f, regions)?;
    for (_, b) in &mut regions {
        b.fill(0)
    }
    let read = pool.read_batch(&f, regions)?;
    assert_eq!(read[0].1.as_ptr(), ptr);
    for (i, (offset, b)) in read.iter().enumerate() {
        assert_eq!(*offset, (63 - i as u64) * 16);
        assert_eq!(*b, vec![63 - i as u8; 16]);
    }
    assert!(
        pool.write_batch(&f, vec![(0, vec![255; 16]), (1, vec![1; 8])])
            .is_err()
    );
    assert!(pool.read_batch(&f, vec![(1024, vec![0; 1])]).is_err());
    assert_eq!(fs::read(t.path())?[0], 0);
    drop(f.try_write()?);
    Ok(())
}
#[test]
fn parallel_path_batches_validate_before_io() -> io::Result<()> {
    let t = Temp::new();
    let f = FileOptions::new().workers(2).open(t.path())?;
    f.create_or_write()?.set_len(262144)?;
    let data = vec![41; 131072];
    let second = vec![42; 131072];
    f.write_batch(&[(0, &data), (131072, &second)])?;
    let mut a = vec![0; 131072];
    let mut b = vec![0; 131072];
    f.read_batch(&mut [(131072, &mut b), (0, &mut a)])?;
    assert_eq!(a, data);
    assert_eq!(b, second);
    assert!(f.write_batch(&[(0, b"fail"), (262143, b"xx")]).is_err());
    assert_eq!(fs::read(t.path())?[0], 41);
    Ok(())
}

#[test]
fn crc_and_verified_publication() -> io::Result<()> {
    assert_eq!(crc32(b"123456789"), 0xcbf43926);
    assert_eq!(crc32(b""), 0);
    let t = Temp::new();
    let file = t.file();
    let data = vec![37; 65539];
    let opts = PublishOptions {
        expected_crc32: Some(crc32(&data)),
        ..Default::default()
    };
    file.publish_snapshot_with(
        data.len() as u64,
        &[(32768, &data[32768..]), (0, &data[..32768])],
        2,
        opts,
    )?;
    assert_eq!(file.read()?.crc32()?, crc32(&data));
    let changed = file.atomic_update(|work| {
        let mut byte = [0];
        work.read_exact_at(65538, &mut byte)?;
        assert_eq!(byte, [37]);
        work.set_len(1)?;
        assert_eq!(work.append(b"123")?, 1);
        assert_eq!(work.crc32()?, crc32(b"%123"));
        work.write_all_at(0, b"A")?;
        work.len()
    })?;
    assert_eq!(changed, 4);
    assert_eq!(fs::read(t.path())?, b"A123");
    file.publish_snapshot(0, &[], 1)?;
    assert!(file.read()?.is_empty()?);
    Ok(())
}
#[test]
fn failed_candidates_and_panics_preserve_old_generation() -> io::Result<()> {
    let t = Temp::new();
    let file = t.file();
    file.publish_snapshot(3, &[(0, b"old")], 1)?;
    let bad = PublishOptions {
        expected_crc32: Some(crc32(b"old")),
        ..Default::default()
    };
    let mismatch = file
        .publish_snapshot_with(3, &[(0, b"new")], 1, bad)
        .unwrap_err();
    assert!(matches!(
        FileError::get(&mismatch),
        Some(FileError::ChecksumMismatch { .. })
    ));
    assert_eq!(mismatch.kind(), ErrorKind::InvalidData);
    assert!(
        file.publish_snapshot(3, &[(0, b"a"), (2, b"b")], 1)
            .is_err()
    );
    assert!(
        file.publish_snapshot(3, &[(1, b"ab"), (0, b"ab")], 1)
            .is_err()
    );
    assert!(file.publish_snapshot(3, &[(0, b"abc")], 0).is_err());
    let injected = file.atomic_update::<()>(|w| {
        w.write_all_at(0, b"new")?;
        Err(io::Error::other("injected error"))
    });
    assert!(injected.is_err());
    let failure = std::panic::catch_unwind(|| {
        file.atomic_update::<()>(|w| {
            w.set_len(0)?;
            panic!("injected panic")
        })
    });
    assert!(failure.is_err());
    assert_eq!(fs::read(t.path())?, b"old");
    assert!(!file.recover()?);
    drop(file.try_write()?);
    Ok(())
}
#[test]
fn cooperative_reader_cannot_observe_partial_update() -> io::Result<()> {
    let t = Temp::new();
    let file = t.file();
    file.publish_snapshot(3, &[(0, b"old")], 1)?;
    let started = Arc::new(Barrier::new(2));
    let g = file.clone();
    let other = started.clone();
    let worker = thread::spawn(move || {
        g.atomic_update(|w| {
            w.write_all_at(0, b"pa")?;
            other.wait();
            other.wait();
            w.write_all_at(0, b"new")
        })
    });
    started.wait();
    let blocked = error(file.try_read());
    let original = fs::read(t.path());
    started.wait();
    worker.join().unwrap()?;
    assert_eq!(blocked.kind(), ErrorKind::WouldBlock);
    assert_eq!(original?, b"old");
    assert_eq!(file.read()?.crc32()?, crc32(b"new"));
    Ok(())
}
#[test]
fn child_process() -> io::Result<()> {
    if let Some(p) = std::env::var_os("FC05_CRASH") {
        let file = PathFile::new(p, LockProtocol::Native)?;
        file.atomic_update::<()>(|work| {
            work.set_len(0)?;
            work.append(b"unpublished")?;
            std::process::exit(73)
        })?;
    }
    if let Some(p) = std::env::var_os("FC05_LAYOUT") {
        let f = PathFile::new(p, LockProtocol::Striped)?;
        assert!(matches!(
            FileError::get(&error(f.try_read())),
            Some(FileError::LayoutMismatch)
        ));
    }
    Ok(())
}
#[test]
fn interrupted_publication_is_discarded_and_recovery_is_idempotent() -> io::Result<()> {
    let t = Temp::new();
    let file = t.file();
    fs::write(t.path(), b"old")?;
    for explicit in [true, false] {
        let status = Command::new(std::env::current_exe()?)
            .args(["--exact", "child_process"])
            .env("FC05_CRASH", t.path())
            .output()?
            .status;
        assert_eq!(status.code(), Some(73));
        assert_eq!(fs::read(t.path())?, b"old");
        assert_eq!(
            fs::read(t.0.join("data.fileconcur-stage.tmp"))?,
            b"unpublished"
        );
        if explicit {
            assert!(file.recover()?);
            assert!(!file.recover()?);
        } else {
            file.atomic_update(|w| w.write_all_at(0, b"new"))?;
            assert!(!file.recover()?);
            assert_eq!(fs::read(t.path())?, b"new");
        }
    }
    Ok(())
}
#[test]
fn recovery_refuses_unrecognized_files() -> io::Result<()> {
    let t = Temp::new();
    let file = t.file();
    let foreign = t.0.join("data.fileconcur-stage.tmp");
    fs::write(&foreign, b"keep")?;
    assert_eq!(error(file.recover()).kind(), ErrorKind::AlreadyExists);
    assert!(file.publish_snapshot(0, &[], 1).is_err());
    fs::write(t.0.join("data.fileconcur-stage"), b"foreign")?;
    assert!(file.recover().is_err());
    assert_eq!(fs::read(&foreign)?, b"keep");
    assert!(!t.path().exists());
    assert!(SharedFile::open(&foreign).is_err());
    assert!(PathFile::new(&foreign, LockProtocol::Native).is_err());
    Ok(())
}
#[test]
fn read_only_cannot_recover_or_replace() -> io::Result<()> {
    let t = Temp::new();
    let f = FileOptions::new().read_only(true).open(t.path())?;
    assert_eq!(error(f.recover()).kind(), ErrorKind::PermissionDenied);
    assert_eq!(
        error(f.publish_snapshot(0, &[], 1)).kind(),
        ErrorKind::PermissionDenied
    );
    assert_eq!(
        error(f.atomic_update(|_| Ok(()))).kind(),
        ErrorKind::PermissionDenied
    );
    assert!(!t.path().exists());
    Ok(())
}
#[test]
fn explicit_directory_durability() -> io::Result<()> {
    let t = Temp::new();
    let f = t.file();
    let opts = PublishOptions {
        durability: Durability::FileAndDirectory,
        expected_crc32: None,
    };
    let result = f.publish_snapshot_with(1, &[(0, b"x")], 1, opts);
    #[cfg(windows)]
    {
        assert_eq!(error(result).kind(), ErrorKind::Unsupported);
        assert!(!t.path().exists());
    }
    #[cfg(unix)]
    {
        result?;
        assert_eq!(fs::read(t.path())?, b"x");
    }
    Ok(())
}
#[cfg(unix)]
#[test]
fn replacement_preserves_restrictive_mode_and_avoids_staging_links() -> io::Result<()> {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let t = Temp::new();
    let f = t.file();
    fs::write(t.path(), b"live")?;
    fs::set_permissions(t.path(), fs::Permissions::from_mode(0o600))?;
    f.atomic_update(|w| w.append(b"!"))?;
    assert_eq!(fs::metadata(t.path())?.permissions().mode() & 0o777, 0o600);
    symlink(t.path(), t.0.join("data.fileconcur-stage.tmp"))?;
    assert!(f.recover().is_err());
    assert!(f.atomic_update(|w| w.set_len(0)).is_err());
    assert_eq!(fs::read(t.path())?, b"live!");
    Ok(())
}
#[cfg(feature = "async")]
#[test]
fn async_wakes_and_propagates_errors() -> io::Result<()> {
    use std::{
        future::Future,
        pin::pin,
        task::{Context, Poll, Wake, Waker},
    };
    struct Notify(thread::Thread);
    impl Wake for Notify {
        fn wake(self: Arc<Self>) {
            self.0.unpark()
        }
    }
    fn run<T>(f: impl Future<Output = T>) -> T {
        let mut f = pin!(f);
        let w = Waker::from(Arc::new(Notify(thread::current())));
        let mut cx = Context::from_waker(&w);
        let start = Instant::now();
        loop {
            if let Poll::Ready(v) = f.as_mut().poll(&mut cx) {
                return v;
            }
            assert!(start.elapsed() < Duration::from_secs(5));
            thread::park_timeout(Duration::from_millis(500));
        }
    }
    let t = Temp::new();
    let f = t.file();
    drop(f.create_or_write()?);
    run(f.write_async(0, b"1234".to_vec()))?;
    assert_eq!(run(f.read_async(1, 2))?, b"23");
    assert_eq!(
        error(run(f.read_async(0, 9))).kind(),
        ErrorKind::UnexpectedEof
    );
    assert_eq!(run(f.atomic_update_async(|w| w.append(b"5")))?, 4);
    assert_eq!(
        error(run(f.run_async::<()>(|_| panic!("injected")))).kind(),
        ErrorKind::Other
    );
    Ok(())
}

#[test]
fn pool_handles_uneven_chunks_and_repeated_use() -> io::Result<()> {
    let t = Temp::new();
    let f = FileOptions::new().workers(3).open(t.path())?;
    f.create_or_write()?.set_len(97)?;
    let pool = IoPool::new(5)?;
    for n in [0, 1, 2, 5, 7, 8, 19, 97] {
        let spans: Vec<_> = (0..n).map(|i| (i, vec![i as u8])).collect();
        let returned = pool.write_batch(&f, spans.clone())?;
        assert_eq!(returned, spans);
        assert_eq!(pool.read_batch(&f, returned)?, spans);
    }
    Ok(())
}

#[test]
fn stale_native_handles_fail_after_replacement() -> io::Result<()> {
    let t = Temp::new();
    let stable = SharedFile::open(t.path())?;
    stable.write_all_at(0, b"old")?;
    t.file()
        .atomic_update(|copy| copy.write_all_at(0, b"new"))?;
    for e in [error(stable.write_all_at(0, b"bad")), error(stable.read())] {
        assert!(matches!(FileError::get(&e), Some(FileError::StaleHandle)));
    }
    assert_eq!(fs::read(t.path())?, b"new");
    SharedFile::open_existing(t.path())?.append(b"!")?;
    assert_eq!(fs::read(t.path())?, b"new!");
    Ok(())
}
#[test]
fn missing_reads_leave_no_registration() -> io::Result<()> {
    let t = Temp::new();
    let f = PathFile::read_only(t.path(), LockProtocol::Striped)?;
    assert_eq!(error(f.read()).kind(), ErrorKind::NotFound);
    assert_eq!(fs::read_dir(&t.0)?.count(), 0);
    drop(
        FileOptions::new()
            .block_size(4096)
            .stripes(8)
            .open(t.path())?
            .create_or_write()?,
    );
    Ok(())
}
#[test]
fn conflict_process() -> io::Result<()> {
    if let Some(p) = std::env::var_os("FC_PROTOCOL_TEST") {
        for mode in [LockProtocol::Striped, LockProtocol::Injekt] {
            let e = error(PathFile::new(&p, mode)?.try_write());
            assert!(matches!(
                FileError::get(&e),
                Some(FileError::ProtocolMismatch)
            ));
        }
    }
    Ok(())
}
#[test]
fn mismatched_clients_are_rejected_across_processes() -> io::Result<()> {
    let t = Temp::new();
    let f = t.file();
    let _w = f.create_or_write()?;
    let out = Command::new(std::env::current_exe()?)
        .args(["--exact", "conflict_process"])
        .env("FC_PROTOCOL_TEST", t.path())
        .output()?;
    assert!(out.status.success(), "{out:?}");
    Ok(())
}
#[test]
fn conflicting_unbounded_lease_fails_instead_of_waiting() -> io::Result<()> {
    let t = Temp::new();
    let f = t.file();
    let _w = f.create_or_write()?;
    let e = error(t.file().read());
    assert!(matches!(FileError::get(&e), Some(FileError::NestedLease)));
    assert_eq!(error(f.try_read()).kind(), ErrorKind::WouldBlock);
    Ok(())
}
#[test]
fn many_timeout_releases_earlier_leases() -> io::Result<()> {
    let t = Temp::new();
    let f = t.file();
    let g = PathFile::new(t.0.join("second"), LockProtocol::Native)?;
    drop(f.create_or_write()?);
    let _w = g.create_or_write()?;
    let d = Duration::from_millis(10);
    assert_eq!(
        error(PathFile::write_many_timeout(&[&g, &f], d)).kind(),
        ErrorKind::TimedOut
    );
    drop(f.try_write()?);
    assert_eq!(
        error(PathFile::read_many_timeout(&[&g, &f], d)).kind(),
        ErrorKind::TimedOut
    );
    drop(f.try_write()?);
    Ok(())
}

#[test]
fn cache_never_duplicates_live_locks() -> io::Result<()> {
    let t = Temp::new();
    let f = SharedFile::open(t.path())?;
    let g = SharedFile::open_existing(t.path())?;
    for _ in 0..8 {
        let r1 = f.read()?;
        let r2 = f.read()?;
        drop(r1);
        assert_eq!(error(g.try_write()).kind(), ErrorKind::WouldBlock);
        drop(r2);
        drop(g.try_write()?);
    }
    assert!(f.stats().reused_handles >= 12);
    Ok(())
}

#[cfg(feature = "async")]
#[test]
fn queued_job_cancellation_backpressure_and_worker_reuse() -> io::Result<()> {
    use std::{
        future::Future,
        sync::mpsc,
        task::{Context, Poll, Waker},
    };
    let t = Temp::new();
    let file = t.file();
    fs::write(t.path(), b"base")?;
    let pool = fileconcur::AsyncPool::new(1, 1)?;
    let (tx, rx) = mpsc::channel();
    let (start, started) = mpsc::channel();
    let mut first = Box::pin(pool.run(&file, move |_| {
        start.send(thread::current().id()).unwrap();
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
        Ok(())
    }));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(first.as_mut().poll(&mut cx).is_pending());
    let id = started.recv_timeout(Duration::from_secs(5)).unwrap();
    let mut canceled = Box::pin(pool.run(&file, |f| f.write()?.write_all_at(0, b"oops")));
    assert!(canceled.as_mut().poll(&mut cx).is_pending());
    let mut full = Box::pin(pool.run(&file, |_| Ok(())));
    assert!(
        matches!(full.as_mut().poll(&mut cx),Poll::Ready(Err(e)) if e.kind()==ErrorKind::WouldBlock)
    );
    drop(canceled);
    tx.send(()).unwrap();
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        assert!(Instant::now() < until);
        let mut next = Box::pin(pool.run(&file, |_| Ok(thread::current().id())));
        match next.as_mut().poll(&mut cx) {
            Poll::Ready(Err(e)) if e.kind() == ErrorKind::WouldBlock => thread::yield_now(),
            Poll::Ready(r) => {
                assert_eq!(r?, id);
                break;
            }
            Poll::Pending => {
                loop {
                    assert!(Instant::now() < until);
                    if let Poll::Ready(r) = next.as_mut().poll(&mut cx) {
                        assert_eq!(r?, id);
                        break;
                    }
                    thread::yield_now();
                }
                break;
            }
        }
    }
    assert_eq!(fs::read(t.path())?, b"base");
    Ok(())
}
#[cfg(feature = "async")]
#[test]
fn cancelled_wait_does_not_write_after_unlock() -> io::Result<()> {
    use std::{
        future::Future,
        task::{Context, Waker},
    };
    let t = Temp::new();
    let f = t.file();
    let mut w = f.create_or_write()?;
    w.append(b"base")?;
    let mut future = Box::pin(f.write_async(0, b"oops".to_vec()));
    assert!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    let start = Instant::now();
    while f.stats().contended == 0 {
        assert!(start.elapsed() < Duration::from_secs(5));
        thread::yield_now()
    }
    drop(future);
    while f.stats().waiting_writers > 0 {
        assert!(start.elapsed() < Duration::from_secs(5));
        thread::yield_now()
    }
    drop(w);
    assert_eq!(fs::read(t.path())?, b"base");
    Ok(())
}

#[test]
fn truncated_markers_recover_safely() -> io::Result<()> {
    for bytes in [&b""[..], &b"fileconcur private"[..]] {
        let t = Temp::new();
        fs::write(t.path(), b"safe")?;
        fs::write(t.0.join("data.fileconcur-stage"), bytes)?;
        let f = t.file();
        let report = f.recover_detailed()?;
        assert!(report.repaired_marker && !report.discarded_candidate);
        assert!(!f.recover_detailed()?.repaired_marker);
        f.atomic_update(|w| w.append(b"!"))?;
        assert_eq!(fs::read(t.path())?, b"safe!");
    }
    Ok(())
}
#[test]
fn ambiguous_marker_cannot_authorize_deletion() -> io::Result<()> {
    let t = Temp::new();
    fs::write(t.0.join("data.fileconcur-stage"), b"")?;
    let pending = t.0.join("data.fileconcur-stage.tmp");
    fs::write(&pending, b"keep")?;
    assert!(t.file().recover().is_err());
    assert_eq!(fs::read(&pending)?, b"keep");
    Ok(())
}
#[test]
fn automatic_checksum_and_tamper_detection() -> io::Result<()> {
    let t = Temp::new();
    let crc = t
        .file()
        .publish_verified(6, &[(3, b"def"), (0, b"abc")], 2)?;
    assert_eq!(crc, crc32(b"abcdef"));
    let checked = FileOptions::new().verify_on_read(crc).open(t.path())?;
    assert_eq!(checked.read()?.len()?, 6);
    assert_eq!(error(checked.write()).kind(), ErrorKind::PermissionDenied);
    fs::write(t.path(), b"corrupt")?;
    assert!(matches!(
        FileError::get(&error(checked.read())),
        Some(FileError::ChecksumMismatch { .. })
    ));
    Ok(())
}
#[test]
fn batch_reports_retain_rejected_buffers() -> io::Result<()> {
    let t = Temp::new();
    let f = t.file();
    let pool = IoPool::new(2)?;
    f.create_or_write()?.set_len(3)?;
    let report = pool.write_batch_report(&f, vec![(0, b"abc".to_vec()), (1, b"x".to_vec())])?;
    assert!(!report.is_complete());
    assert_eq!(report.rejected.unwrap().kind(), ErrorKind::InvalidInput);
    assert!(
        report
            .outcomes
            .iter()
            .all(|s| matches!(s, fileconcur::RegionOutcome::Skipped))
    );
    assert_eq!(report.buffers[0].1, b"abc");
    let report = pool.write_batch_report(&f, vec![(0, b"abc".to_vec())])?;
    assert!(report.is_complete());
    let result = pool.read_batch_report(&f, vec![(1, vec![0; 2]), (0, vec![0; 1])])?;
    assert!(result.is_complete());
    assert_eq!(result.buffers[0].1, b"bc");
    Ok(())
}
#[test]
fn interrupted_setup_and_empty_legacy_layout() -> io::Result<()> {
    let t = Temp::new();
    fs::write(t.0.join("data.fileconcur-protocol.fc-init"), b"stri")?;
    fs::write(t.0.join("data.fileconcur-range-lock.layout"), b"")?;
    let f = FileOptions::new().block_size(4).stripes(4).open(t.path())?;
    f.create_or_write()?.set_len(8)?;
    assert_eq!(f.read_range(0..8)?.len()?, 8);
    assert!(!t.0.join("data.fileconcur-protocol.fc-init").exists());
    Ok(())
}
