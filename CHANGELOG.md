# Changelog

## 1.0.0 — Release qualification

- Freeze the typed 0.9 public API and check compatibility on each pull request.
- Add model-based range and batch tests, a separate coverage-guided fuzz target, thread and process contention checks, sparse-file boundaries, randomized I/O, publication interruption tests and an active-time soak.
- See [qualification](QUALIFICATION.md) for release criteria and commands. A release candidate remains under test until the stable tag exists.

## 0.9.0 — API stabilization

- Replaced the untyped public path lease with PathReadLease, PathWriteLease, RangeReadLease and RangeWriteLease. Invalid operation classes are compile errors.
- Added forward-compatible option builders and non-exhaustive public configuration enums.
- Added migration guidance, a real configuration publication example, compile-fail tests and API compatibility checks.

## 0.8.0 — Integrity and recovery

- Install staging markers atomically and repair interrupted legacy initialization only when no candidate could be mistaken for owned data.
- Added detailed recovery reports, automatic snapshot verification, checked read-only access, and bounded transient I/O retries.
- Added ordered per-region results with retained buffers for rejected and partially completed pool batches.

## 0.7.0 — Bounded background I/O

- Bounded shared async workers with queue backpressure, cancellation of queued work and cooperative lock-wait cancellation.
- Reuse unlocked sidecar descriptors with a per-handle cap, share path allocations and adapt batching to request size.
- Added percentile latency measurements for deterministic small I/O.

## 0.6.1 — Comparison harness

- Synchronize the standalone benchmark lockfile with the local crate so locked comparison builds work after the version bump.

## 0.6.0 — Coordinated leases

- Detect stale stable handles on replacement and reject conflicting protocol registrations among upgraded clients.
- A missing read no longer reserves a stripe layout. Registration uses serialized same-directory record installation.
- Added a shared timeout budget for multi-file operations, path-wide local writer preference, and detection of blocking same-thread conflicts.

## 0.5.0 — 2026-12-23

This release combines the concurrency, performance and publication work planned after 0.2.0.

- Added timed leases, configurable backoff, clone-local writer preference and contention statistics. Typed failure details are available through `FileError::get`.
- Added ordered multi-file and multi-range acquisition, persistent striped layout checks and a `FileOptions` builder. The default mapping remains 32 stripes of 64 KiB each.
- Added parallel borrowed reads, batched reads and writes, buffered cursors, adaptive worker limits and `IoPool` for repeated owned batches. Ordered batches skip the span scratch allocation.
- Added `atomic_update`, `publish_snapshot`, CRC-32 validation, configurable durability and recovery of abandoned working copies. Directory sync is Unix-only. A post-rename sync failure is distinguishable from a rejected update.
- Added executor-neutral optional `async` methods without dependencies, cross-platform CI, workload benchmarks and a separate comparison crate.
- Explicitly release OS locks when guards drop. Test pre-publication errors, process interruption, post-rename failure, concurrent contention and layout mismatch.
- Reserve the staging marker and temporary file suffixes. Upgrade all striped clients before selecting a custom layout. Keep `SharedFile` handles away from replaced paths.

## 0.2.0 — 2026-12-13

- Added replacement-aware `PathFile` and owned `PathLease`, reopening the current pathname after acquiring a sidecar lock instead of keeping stale data descriptors between leases.
- Added `LockProtocol::Injekt`, using the existing .injekt-lock sidecar with whole-file locking semantics.
- Added read-only data access, with writable sidecar coordination still required.
- Added opt-in `LockProtocol::Striped` with cross-process shared/exclusive range leases, fixed 64 KiB blocks hashed to 32 stripes, range bounds validation and ordered lock acquisition.
- Added `build_snapshot` for parallel construction of private, synced snapshots with complete nonoverlapping coverage and create-new protection.
- Preserved the original SharedFile API and native lock protocol. Added seven regression-test entries, including a subprocess worker.

## 0.1.0

- Initial shared handles, independent cursors, whole-file reader/writer locks, coordinated appends and disjoint parallel writes.
