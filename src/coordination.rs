//! The protocol registration lock is short-lived. Never wait for a data
//! lease while holding it. Publication takes the data lease first.
use crate::{
    FileError, LockProtocol, invalid,
    locking::{Attempt, Guard},
    options::Layout,
    path_file::sibling,
};
use std::{
    fs::{self, OpenOptions},
    io::{self, ErrorKind, Write},
    path::Path,
};

pub(crate) fn domain(p: &Path, a: &mut Attempt<'_>) -> io::Result<Guard> {
    a.lock(&sibling(p, ".fileconcur-domain"), true)
}

// Called under the domain guard. A process can die before rename. Accept
// only a regular setup file containing a prefix of the expected record.
pub(crate) fn install(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let tmp = sibling(path, ".fc-init");
    match fs::symlink_metadata(&tmp) {
        Ok(m)
            if m.is_file()
                && m.len() <= bytes.len() as u64
                && bytes.starts_with(&fs::read(&tmp)?) =>
        {
            fs::remove_file(&tmp)?
        }
        Ok(_) => return Err(invalid("foreign setup file")),
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let mut file = OpenOptions::new().create_new(true).write(true).open(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(tmp, path)
}
pub(crate) fn record(path: &Path) -> io::Result<Option<Vec<u8>>> {
    match fs::symlink_metadata(path) {
        Ok(m) if m.is_file() && m.len() <= 128 => fs::read(path).map(Some),
        Ok(_) => Err(invalid("unexpected coordination file")),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}
pub(crate) fn register(p: &Path, protocol: LockProtocol, layout: &Layout) -> io::Result<()> {
    let key = sibling(p, ".fileconcur-protocol");
    let expected: &[u8] = match protocol {
        LockProtocol::Native => b"native-v1\n",
        LockProtocol::Striped => b"striped-v1\n",
        LockProtocol::Injekt => b"injekt-v1\n",
    };
    let existing = record(&key)?;
    if existing.as_deref().is_some_and(|x| x != expected) {
        return Err(FileError::ProtocolMismatch.into_io());
    }
    let marker = sibling(p, ".fileconcur-range-lock.layout");
    if protocol == LockProtocol::Striped {
        let spec = format!("fileconcur-v1 {} {}\n", layout.stripes, layout.block);
        match record(&marker)? {
            Some(bytes) if existing.is_none() && bytes.is_empty() => {
                install(&marker, spec.as_bytes())?
            }
            Some(bytes) if bytes != spec.as_bytes() => {
                return Err(FileError::LayoutMismatch.into_io());
            }
            None => install(&marker, spec.as_bytes())?,
            _ => {}
        }
    } else if existing.is_none() && marker.try_exists()? {
        return Err(FileError::ProtocolMismatch.into_io());
    }
    if existing.is_none() {
        install(&key, expected)?
    }
    Ok(())
}

pub(crate) fn generation(p: &Path) -> io::Result<u64> {
    match record(&sibling(p, ".fileconcur-generation"))? {
        None => Ok(0),
        Some(b) => Ok(u64::from_le_bytes(
            b.try_into()
                .map_err(|_| invalid("invalid file generation"))?,
        )),
    }
}
// The number changes before a possible replacement. A failed rename may
// conservatively require a reopen, but a successful one never leaves a
// cooperating stable handle pointing to an old destination unnoticed.
pub(crate) fn invalidate(p: &Path) -> io::Result<()> {
    let next = generation(p)?
        .checked_add(1)
        .ok_or_else(|| invalid("generation overflow"))?;
    install(&sibling(p, ".fileconcur-generation"), &next.to_le_bytes())
}
