use super::*;
use std::{
    fs,
    process::Command,
    sync::Barrier,
    time::{SystemTime, UNIX_EPOCH},
};
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        static ID: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let p = std::env::temp_dir().join(format!(
            "fileconcur-v2-{}-{}-{}",
            std::process::id(),
            ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&p).unwrap();
        Self(p)
    }
    fn path(&self) -> PathBuf {
        self.0.join("data.dat")
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
#[test]
fn replacement_reopens_current_generation() {
    let t = Temp::new();
    let path = t.path();
    fs::write(&path, b"old").unwrap();
    let f = PathFile::new(&path, LockProtocol::Injekt).unwrap();
    let mut b = [0; 3];
    f.read().unwrap().read_exact_at(0, &mut b).unwrap();
    assert_eq!(&b, b"old");
    f.with_exclusive_path(|p| {
        let next = p.with_extension("tmp");
        fs::write(&next, b"new")?;
        fs::rename(next, p)
    })
    .unwrap();
    f.read().unwrap().read_exact_at(0, &mut b).unwrap();
    assert_eq!(&b, b"new");
    f.write().unwrap().write_all_at(0, b"NEW").unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"NEW");
}
#[test]
fn read_only_permissions_and_legacy_native_lock() {
    let t = Temp::new();
    let path = t.path();
    fs::write(&path, b"abc").unwrap();
    let f = PathFile::read_only(&path, LockProtocol::Native).unwrap();
    let old = SharedFile::open_existing(&path).unwrap();
    let r = f.read().unwrap();
    assert!(matches!(old.try_write(),Err(e)if e.kind()==ErrorKind::WouldBlock));
    drop(r);
    let mut r = f.read().unwrap();
    assert_eq!(
        r.0.write_all_at(0, b"x").unwrap_err().kind(),
        ErrorKind::PermissionDenied
    );
    drop(r);
    assert!(matches!(f.write(),Err(e)if e.kind()==ErrorKind::PermissionDenied));
    drop(old);
    let mut perms = fs::metadata(&path).unwrap().permissions();
    let original_permissions = perms.clone();
    perms.set_readonly(true);
    fs::set_permissions(&path, perms).unwrap();
    let mut b = [0; 3];
    f.read().unwrap().read_exact_at(0, &mut b).unwrap();
    assert_eq!(&b, b"abc");
    fs::set_permissions(&path, original_permissions).unwrap();
}
#[test]
fn exact_injekt_sidecar_and_process() {
    let t = Temp::new();
    let path = t.path();
    fs::write(&path, b"abc").unwrap();
    let f = PathFile::new(&path, LockProtocol::Injekt).unwrap();
    let sidecar = f.lock_path();
    assert!(sidecar.to_string_lossy().ends_with(".injekt-lock"));
    let legacy = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(sidecar)
        .unwrap();
    legacy.lock().unwrap();
    assert!(matches!(f.try_read(),Err(e)if e.kind()==ErrorKind::WouldBlock));
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "upgrade_tests::worker"])
        .env("FILECONCUR_UPGRADE_CHILD", &path)
        .env("FILECONCUR_UPGRADE_MODE", "injekt")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    legacy.unlock().unwrap();
    drop(legacy);
    assert!(f.try_read().is_ok());
}
#[test]
fn worker() {
    let Some(p) = std::env::var_os("FILECONCUR_UPGRADE_CHILD") else {
        return;
    };
    if std::env::var("FILECONCUR_UPGRADE_MODE").unwrap() == "injekt" {
        let f = PathFile::new(p, LockProtocol::Injekt).unwrap();
        assert!(matches!(f.try_write(),Err(e)if e.kind()==ErrorKind::WouldBlock));
    } else {
        let f = PathFile::new(p, LockProtocol::Striped).unwrap();
        assert!(matches!(f.try_write_range(0..8),Err(e)if e.kind()==ErrorKind::WouldBlock));
        let mut w = f.try_write_range(65536..65544).unwrap();
        w.write_all_at(65536, b"child!!!").unwrap();
    }
}
#[test]
fn range_overlap_and_cross_process() {
    let t = Temp::new();
    let path = t.path();
    let f = PathFile::new(&path, LockProtocol::Striped).unwrap();
    f.create_or_write().unwrap().set_len(131072).unwrap();
    let mut a = f.write_range(0..8).unwrap();
    assert!(matches!(f.try_read_range(4..9),Err(e)if e.kind()==ErrorKind::WouldBlock));
    assert!(matches!(f.try_write_range(8..16),Err(e)if e.kind()==ErrorKind::WouldBlock)); // same stripe
    assert!(matches!(f.try_read(),Err(e)if e.kind()==ErrorKind::WouldBlock));
    assert!(matches!(f.try_write(),Err(e)if e.kind()==ErrorKind::WouldBlock));
    assert!(a.write_all_at(7, b"xx").is_err());
    assert!(a.0.append(b"x").is_err());
    assert!(a.0.set_len(0).is_err());
    let out = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "upgrade_tests::worker"])
        .env("FILECONCUR_UPGRADE_CHILD", &path)
        .env("FILECONCUR_UPGRADE_MODE", "range")
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    a.write_all_at(0, b"parent!!").unwrap();
    drop(a);
    let mut b = [0; 8];
    let r = f.read().unwrap();
    r.read_exact_at(0, &mut b).unwrap();
    assert_eq!(&b, b"parent!!");
    r.read_exact_at(65536, &mut b).unwrap();
    assert_eq!(&b, b"child!!!");
}
#[test]
fn range_threads_and_full_read_exclusion() {
    let t = Temp::new();
    let f = PathFile::new(t.path(), LockProtocol::Striped).unwrap();
    f.create_or_write().unwrap().set_len(4 * 65536).unwrap();
    let b = Barrier::new(4);
    std::thread::scope(|s| {
        for i in 0..4u64 {
            let f = &f;
            let b = &b;
            s.spawn(move || {
                let mut w = f.write_range(i * 65536..i * 65536 + 4).unwrap();
                b.wait();
                w.write_all_at(i * 65536, &(i as u32).to_le_bytes())
                    .unwrap();
            });
        }
    });
    let r = f.read().unwrap();
    for i in 0..4u64 {
        let mut b = [0; 4];
        r.read_exact_at(i * 65536, &mut b).unwrap();
        assert_eq!(u32::from_le_bytes(b), i as u32);
    }
    assert!(matches!(f.try_write_range(0..4),Err(e)if e.kind()==ErrorKind::WouldBlock));
}
#[test]
fn snapshot_validation_and_no_overwrite() {
    let t = Temp::new();
    let p = t.path();
    assert!(build_snapshot(&p, 6, &[(0, b"ab"), (3, b"def")], 2).is_err());
    assert!(!p.exists());
    assert!(build_snapshot(&p, 6, &[(0, b"abcd"), (2, b"cdef")], 2).is_err());
    assert!(!p.exists());
    build_snapshot(&p, 6, &[(3, b"def"), (0, b"abc")], 2).unwrap();
    assert_eq!(fs::read(&p).unwrap(), b"abcdef");
    assert!(build_snapshot(&p, 6, &[(0, b"xxxxxx")], 1).is_err());
    assert_eq!(fs::read(&p).unwrap(), b"abcdef");
}
