//! Construction of a private, unpublished snapshot.
use crate::{checked_end, invalid, write_regions};
use std::{
    fs::{self, OpenOptions},
    io,
    path::Path,
};

/// Create a new private snapshot with complete, non-overlapping coverage.
/// Writes and syncs the file, then closes it before returning. Never overwrites
/// an existing destination. The caller is responsible for checksums, validation,
/// atomic publication, directory syncing, and holding the database lock.
/// Use a unique temporary pathname in a trusted directory; other processes
/// must not open or rename the temporary file during construction.
pub fn build_snapshot(
    path: impl AsRef<Path>,
    len: u64,
    regions: &[(u64, &[u8])],
    workers: usize,
) -> io::Result<()> {
    if workers == 0 {
        return Err(invalid("workers must be positive"));
    }
    let mut spans = Vec::with_capacity(regions.len());
    for &(start, b) in regions {
        let end = checked_end(start, b.len())?;
        if end > len {
            return Err(invalid("snapshot range exceeds length"));
        }
        if !b.is_empty() {
            spans.push((start, end));
        }
    }
    spans.sort_unstable();
    let mut end = 0;
    for (a, b) in spans {
        if a != end {
            return Err(invalid(
                "snapshot requires complete non-overlapping coverage",
            ));
        }
        end = b;
    }
    if end != len {
        return Err(invalid("incomplete snapshot coverage"));
    }
    let path = path.as_ref();
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)?;
    let result = (|| {
        file.set_len(len)?;
        write_regions(&file, regions, workers)?;
        file.sync_all()
    })();
    drop(file);
    if result.is_err() {
        let _ = fs::remove_file(path);
    }
    result
}
