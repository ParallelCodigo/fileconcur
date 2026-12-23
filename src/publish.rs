//! Two-phase publication under the whole-file path lock. Rename is the commit point.
use crate::{
    FileError, PathFile, PathLease,
    batch::{validate, write_validated},
    invalid,
    path_file::sibling,
    read_exact, write_all,
};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, ErrorKind},
    path::{Path, PathBuf},
};

/// Requested persistence of a successful publication. Filesystem and hardware
/// guarantees still apply. This policy never weakens cooperative exclusion.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Durability {
    /// Publish without issuing a storage flush.
    Buffered,
    /// Sync the staged file before replacement. This is the default.
    #[default]
    File,
    /// Also sync the parent directory after rename. Unsupported on Windows.
    FileAndDirectory,
}

/// Optional integrity and persistence checks before replacing a generation.
#[derive(Debug, Clone, Copy, Default)]
#[non_exhaustive]
pub struct PublishOptions {
    /// Sync policy applied to the new generation.
    pub durability: Durability,
    /// Compare CRC-32/ISO-HDLC of the complete staged file before rename.
    pub expected_crc32: Option<u32>,
}

impl PublishOptions {
    /// Sync the file before rename with no expected checksum.
    pub fn new() -> Self {
        Self::default()
    }
    /// Select how publication is synchronized.
    pub fn durability(mut self, mode: Durability) -> Self {
        self.durability = mode;
        self
    }
    /// Refuse publication if the candidate differs from the expected CRC-32.
    pub fn expected_crc32(mut self, crc: u32) -> Self {
        self.expected_crc32 = Some(crc);
        self
    }
}
/// Borrowed private working copy. No file descriptor escapes the update closure.
pub struct StagedFile<'a>(&'a File);
impl StagedFile<'_> {
    /// Current length of the working copy.
    pub fn len(&self) -> io::Result<u64> {
        Ok(self.0.metadata()?.len())
    }
    /// Return whether the working copy has zero length.
    pub fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }
    /// Resize the working copy, truncating or zero-extending.
    pub fn set_len(&mut self, len: u64) -> io::Result<()> {
        self.0.set_len(len)
    }
    /// Read the working copy, including modifications already made.
    pub fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        read_exact(self.0, offset, buf)
    }
    /// Write into the working copy without modifying the live generation.
    pub fn write_all_at(&mut self, offset: u64, data: &[u8]) -> io::Result<()> {
        write_all(self.0, offset, data)
    }
    /// Append to the working copy and return the starting offset.
    pub fn append(&mut self, data: &[u8]) -> io::Result<u64> {
        let offset = self.len()?;
        self.write_all_at(offset, data)?;
        Ok(offset)
    }
    /// Calculate the working copy's CRC-32/ISO-HDLC checksum.
    pub fn crc32(&self) -> io::Result<u32> {
        file_crc(self.0)
    }
}
const TABLE: [u32; 256] = {
    let mut table = [0; 256];
    let mut i = 0;
    while i < 256 {
        let mut x = i as u32;
        let mut bit = 0;
        while bit < 8 {
            x = if x & 1 != 0 {
                (x >> 1) ^ 0xedb88320
            } else {
                x >> 1
            };
            bit += 1;
        }
        table[i] = x;
        i += 1;
    }
    table
};
fn extend(mut state: u32, bytes: &[u8]) -> u32 {
    for &b in bytes {
        state = TABLE[((state as u8) ^ b) as usize] ^ (state >> 8)
    }
    state
}
/// Compute CRC-32/ISO-HDLC for accidental corruption detection.
pub fn crc32(bytes: &[u8]) -> u32 {
    !extend(!0, bytes)
}
pub(crate) fn file_crc(file: &File) -> io::Result<u32> {
    let mut off = 0;
    let len = file.metadata()?.len();
    let mut buf = [0; 32768];
    let mut state = !0;
    while off < len {
        let n = (len - off).min(buf.len() as u64) as usize;
        read_exact(file, off, &mut buf[..n])?;
        state = extend(state, &buf[..n]);
        off += n as u64;
    }
    Ok(!state)
}
impl PathLease {
    /// Checksum a whole-file lease. Refuse to read outside an allowed range.
    pub fn crc32(&self) -> io::Result<u32> {
        if !self.ranges.is_empty() {
            return Err(invalid("checksum requires a whole-file lease"));
        }
        file_crc(&self.file)
    }
}

const MARKER: &[u8] = b"fileconcur private staging v1\n";
struct Pending(PathBuf);
impl Drop for Pending {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}
fn private_new(path: &Path) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    opts.open(path)
}
// A persistent ownership marker distinguishes our staging slot from a
// pre-existing similarly named file. Never scan a directory or follow links.
fn regular(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(m) if m.is_file() => Ok(true),
        Ok(_) => Err(invalid(
            "expected regular file, found symlink or special path",
        )),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}
/// Changes performed under the exclusive publication lock.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct RecoveryReport {
    /// An unpublished working copy with a valid ownership marker was removed.
    pub discarded_candidate: bool,
    /// An incomplete staging marker was finished without touching user data.
    pub repaired_marker: bool,
}
fn clean(path: &Path, init: bool) -> io::Result<RecoveryReport> {
    use crate::coordination::{install, record};
    let marker = sibling(path, ".fileconcur-stage");
    let pending = sibling(path, ".fileconcur-stage.tmp");
    let exists = regular(&pending)?;
    let mut report = RecoveryReport::default();
    match record(&marker)? {
        Some(bytes) if bytes == MARKER => {}
        // A partial marker cannot establish ownership of a candidate. Preserve
        // both files if there is any ambiguity about the working copy.
        Some(bytes) if !exists && MARKER.starts_with(&bytes) => {
            install(&marker, MARKER)?;
            report.repaired_marker = true;
        }
        Some(_) => return Err(invalid("unrecognized or ambiguous staging marker")),
        None if exists => {
            return Err(io::Error::new(
                ErrorKind::AlreadyExists,
                "refusing to remove unowned staging file",
            ));
        }
        None if init => install(&marker, MARKER)?,
        None => {}
    }
    if exists {
        fs::remove_file(pending)?;
        report.discarded_candidate = true
    }
    Ok(report)
}

fn finish_rename(from: &Path, to: &Path, sync: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
    fs::rename(from, to)?;
    sync().map_err(|e| FileError::PublishedButUnsynced(e).into_io())
}

impl PathFile {
    /// Discard an abandoned, unpublished working copy under the exclusive
    /// path lock. Returns true if one was removed. Safe to repeat.
    /// Never promotes uncommitted data or removes the published generation.
    pub fn recover(&self) -> io::Result<bool> {
        Ok(self.recover_detailed()?.discarded_candidate)
    }
    /// Repair a truncated legacy marker when safe, and report any abandoned copy removed.
    /// Ambiguous or unknown candidates are preserved and reported as errors.
    pub fn recover_detailed(&self) -> io::Result<RecoveryReport> {
        self.with_lock(|p| clean(p, false))
    }

    /// Copy an existing file, apply edits, sync and publish with one rename.
    /// The closure runs under a whole-file write lock. Do not acquire another
    /// lease inside it. A returned error or panic before rename preserves the old bytes.
    ///
    /// ```no_run
    /// use fileconcur::{PathFile, LockProtocol};
    /// let file = PathFile::new("data.bin",LockProtocol::Native)?;
    /// file.atomic_update(|work| {
    ///     work.write_all_at(0,b"version 2")?;
    ///     work.append(b"!")?;
    ///     Ok(())
    /// })?;
    /// # Ok::<(),std::io::Error>(())
    /// ```
    pub fn atomic_update<T>(
        &self,
        edit: impl FnOnce(&mut StagedFile<'_>) -> io::Result<T>,
    ) -> io::Result<T> {
        self.atomic_update_with(PublishOptions::default(), edit)
    }
    /// Apply an update with explicit durability and optional checksum validation.
    /// If [`FileError::PublishedButUnsynced`] is returned the rename already succeeded.
    pub fn atomic_update_with<T>(
        &self,
        options: PublishOptions,
        edit: impl FnOnce(&mut StagedFile<'_>) -> io::Result<T>,
    ) -> io::Result<T> {
        self.publish(options, true, edit)
    }
    /// Create or replace a whole file from complete disjoint regions, syncing before rename.
    pub fn publish_snapshot(
        &self,
        len: u64,
        regions: &[(u64, &[u8])],
        workers: usize,
    ) -> io::Result<()> {
        self.publish_snapshot_with(len, regions, workers, PublishOptions::default())
    }
    /// Compute CRC-32 from the source regions in offset order. Verify the staged
    /// bytes against it before publishing. The data format remains unchanged.
    pub fn publish_verified(
        &self,
        len: u64,
        regions: &[(u64, &[u8])],
        workers: usize,
    ) -> io::Result<u32> {
        let mut sorted = regions.to_vec();
        sorted.sort_unstable_by_key(|r| r.0);
        validate(sorted.iter().map(|r| (r.0, r.1.len())), len, true)?;
        let expected = !sorted
            .iter()
            .fold(!0u32, |state, (_, bytes)| extend(state, bytes));
        self.publish_snapshot_with(
            len,
            &sorted,
            workers,
            PublishOptions {
                expected_crc32: Some(expected),
                ..Default::default()
            },
        )?;
        Ok(expected)
    }
    /// Publish a full snapshot with explicit durability and expected checksum.
    /// Reject incomplete coverage before creating any temporary file.
    pub fn publish_snapshot_with(
        &self,
        len: u64,
        regions: &[(u64, &[u8])],
        workers: usize,
        options: PublishOptions,
    ) -> io::Result<()> {
        if workers == 0 {
            return Err(invalid("workers must be positive"));
        }
        validate(regions.iter().map(|(a, b)| (*a, b.len())), len, true)?;
        self.publish(options, false, |work| {
            work.set_len(len)?;
            write_validated(work.0, regions, workers)
        })
    }
    fn publish<T>(
        &self,
        options: PublishOptions,
        copy: bool,
        edit: impl FnOnce(&mut StagedFile<'_>) -> io::Result<T>,
    ) -> io::Result<T> {
        self.with_lock(|p| {
            #[cfg(windows)]
            if options.durability == Durability::FileAndDirectory {
                return Err(io::Error::new(
                    ErrorKind::Unsupported,
                    "parent directory sync is unavailable on Windows",
                ));
            }
            #[cfg(unix)]
            let directory = if options.durability == Durability::FileAndDirectory {
                Some(File::open(
                    p.parent().ok_or_else(|| invalid("missing parent"))?,
                )?)
            } else {
                None
            };

            clean(p, true)?;
            let original = if regular(p)? {
                Some(OpenOptions::new().read(true).write(true).open(p)?)
            } else if copy {
                return Err(ErrorKind::NotFound.into());
            } else {
                None
            };
            let path = sibling(p, ".fileconcur-stage.tmp");
            let handle = private_new(&path)?;
            // Declare the cleanup guard before the handle so drop closes the file first.
            let pending = Pending(path);
            let mut file = handle;
            let permissions = if let Some(mut src) = original {
                if copy {
                    io::copy(&mut src, &mut file)?;
                }
                Some(src.metadata()?.permissions())
            } else {
                None
            };
            let result = edit(&mut StagedFile(&file))?;
            if let Some(expected) = options.expected_crc32 {
                let actual = file_crc(&file)?;
                if actual != expected {
                    return Err(FileError::ChecksumMismatch { expected, actual }.into_io());
                }
            }
            if let Some(perms) = permissions {
                // Never restore set-ID bits after editing a copy.
                #[cfg(unix)]
                let perms = {
                    use std::os::unix::fs::PermissionsExt;
                    fs::Permissions::from_mode(perms.mode() & 0o777)
                };
                file.set_permissions(perms)?;
            }
            if options.durability != Durability::Buffered {
                self.policy.retry.run(|| file.sync_all())?
            }
            drop(file);
            self.replacing(p, |p| {
                finish_rename(&pending.0, p, || {
                    #[cfg(unix)]
                    if let Some(dir) = directory {
                        dir.sync_all()?
                    }
                    Ok(())
                })
            })?;
            Ok(result)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn post_rename_sync_failure_reports_published_generation() {
        let dir =
            std::env::temp_dir().join(format!("fileconcur-sync-fault-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let (a, b) = (dir.join("staged"), dir.join("live"));
        fs::write(&a, b"new").unwrap();
        fs::write(&b, b"old").unwrap();
        let before = finish_rename(&dir.join("missing"), &b, || {
            panic!("sync after failed rename")
        })
        .unwrap_err();
        assert_eq!(before.kind(), ErrorKind::NotFound);
        assert_eq!(fs::read(&b).unwrap(), b"old");
        let e = finish_rename(&a, &b, || Err(io::Error::other("injected sync error"))).unwrap_err();
        assert!(matches!(
            FileError::get(&e),
            Some(FileError::PublishedButUnsynced(_))
        ));
        assert_eq!(fs::read(&b).unwrap(), b"new");
        fs::remove_file(b).unwrap();
        fs::remove_dir(dir).unwrap();
    }
}
