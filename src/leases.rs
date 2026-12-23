//! Public lease capabilities. The internal lease retains dynamic checks as
//! defense in depth for operations shared by the different wrappers.
use crate::PathLease;
use std::io;

/// Read-only access to the entire current generation.
///
/// ```compile_fail,E0599
/// fn overwrite(mut lease:fileconcur::PathReadLease) {
///     lease.write_all_at(0,b"no").unwrap();
/// }
/// ```
pub struct PathReadLease(pub(crate) PathLease);
/// Exclusive access to an entire generation. Supports appends and resizing.
pub struct PathWriteLease(pub(crate) PathLease);
/// Shared access to one or more intervals with absolute byte offsets.
///
/// ```compile_fail,E0599
/// fn overwrite(mut lease:fileconcur::RangeReadLease) {
///     lease.write_all_at(0,b"no").unwrap();
/// }
/// ```
pub struct RangeReadLease(pub(crate) PathLease);
/// Exclusive access to one or more intervals, bounded by the leased union.
///
/// ```compile_fail,E0599
/// fn truncate(mut lease:fileconcur::RangeWriteLease) {
///     lease.set_len(0).unwrap();
/// }
/// ```
/// ```compile_fail,E0599
/// fn append(mut lease:fileconcur::RangeWriteLease) {
///     lease.append(b"no").unwrap();
/// }
/// ```
/// ```compile_fail,E0599
/// fn sync(mut lease:fileconcur::RangeWriteLease) {
///     lease.sync_all().unwrap();
/// }
/// ```
/// ```compile_fail,E0599
/// fn full_checksum(lease:fileconcur::RangeWriteLease) {
///     lease.crc32().unwrap();
/// }
/// ```
pub struct RangeWriteLease(pub(crate) PathLease);

macro_rules! reads {
    ($($name:ident),*)=>{$(
        impl $name {
            /// Full generation length, even for an interval lease.
            pub fn len(&self)->io::Result<u64>{self.0.len()}
            /// Whether this generation has no bytes.
            pub fn is_empty(&self)->io::Result<bool>{self.0.is_empty()}
            /// Fill the buffer within one contiguous leased interval.
            pub fn read_exact_at(&self,offset:u64,b:&mut [u8])->io::Result<()>{self.0.read_exact_at(offset,b)}
            /// Validate all intervals and fill disjoint buffers with bounded concurrency.
            pub fn read_disjoint(&self,regions:&mut [(u64,&mut [u8])],workers:usize)->io::Result<()>{
                self.0.read_disjoint(regions,workers)
            }
        }
    )*}
}
reads!(
    PathReadLease,
    PathWriteLease,
    RangeReadLease,
    RangeWriteLease
);

impl PathReadLease {
    /// Compute CRC-32 over the entire generation.
    pub fn crc32(&self) -> io::Result<u32> {
        self.0.crc32()
    }
}
impl RangeWriteLease {
    /// Write within the leased union. A write cannot span a gap or extend EOF.
    pub fn write_all_at(&mut self, offset: u64, b: &[u8]) -> io::Result<()> {
        self.0.write_all_at(offset, b)
    }
}
impl PathWriteLease {
    /// Compute CRC-32 over the entire generation, including current edits.
    pub fn crc32(&self) -> io::Result<u32> {
        self.0.crc32()
    }
    /// Write at an absolute byte offset, extending as necessary.
    pub fn write_all_at(&mut self, offset: u64, b: &[u8]) -> io::Result<()> {
        self.0.write_all_at(offset, b)
    }
    /// Truncate or extend the file.
    pub fn set_len(&mut self, len: u64) -> io::Result<()> {
        self.0.set_len(len)
    }
    /// Append and return the starting offset.
    pub fn append(&mut self, b: &[u8]) -> io::Result<u64> {
        self.0.append(b)
    }
    /// Synchronize data and metadata.
    pub fn sync_all(&mut self) -> io::Result<()> {
        self.0.sync_all()
    }
    /// Validate and write preallocated non-overlapping spans.
    pub fn write_disjoint(&mut self, regions: &[(u64, &[u8])], workers: usize) -> io::Result<()> {
        self.0.write_disjoint(regions, workers)
    }
}
