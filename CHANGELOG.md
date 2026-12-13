# Changelog

## 0.2.0 — 2026-12-13

- Added replacement-aware `PathFile` and owned `PathLease`, reopening the current pathname after acquiring a sidecar lock instead of keeping stale data descriptors between leases.
- Added `LockProtocol::Injekt`, using the existing .injekt-lock sidecar with whole-file locking semantics.
- Added read-only data access, with writable sidecar coordination still required.
- Added opt-in `LockProtocol::Striped` with cross-process shared/exclusive range leases, fixed 64 KiB blocks hashed to 32 stripes, range bounds validation and ordered lock acquisition.
- Added `build_snapshot` for parallel construction of private, synced snapshots with complete nonoverlapping coverage and create-new protection.
- Preserved the original SharedFile API and native lock protocol. Added seven regression-test entries, including a subprocess worker.

## 0.1.0

- Initial shared handles, independent cursors, whole-file reader/writer locks, coordinated appends and disjoint parallel writes.
