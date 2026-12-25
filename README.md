# fileconcur

Coordinate concurrent access to local files from Rust threads and processes. Use positioned I/O to avoid a shared seek cursor, lock several ranges together, or publish a replacement generation under a path lock.

Rust 1.89+ · Unix and Windows · MIT · no library dependencies · unsafe code forbidden

[API source](src/lib.rs) · [Qualification](QUALIFICATION.md) · [Changelog](CHANGELOG.md) · [Benchmarks](BENCHMARKS.md)

For the GitHub candidate, pin the tag below. Use `cargo doc --all-features --no-deps --open` in a checkout to read the matching API documentation.

```toml
[dependencies]
fileconcur = { git = "https://github.com/ParallelCodigo/fileconcur", tag = "v1.0.0-rc.1" }
```

See the [migration guide](MIGRATION.md) for breaking changes to path lease types and publication options. [Configuration example](examples/config.rs) demonstrates an atomic update and a verified reader.

## Choose a handle

| Handle | Best fit | Lifetime |
| --- | --- | --- |
| `SharedFile` | Stable local files, append logs, independent buffered cursors | Clones share an open data descriptor |
| `PathFile` | Replaceable files, snapshots, read-only data, byte ranges | Each lease opens the current generation after locking |
| `IoPool` | Frequent batches of owned buffers | Reuses a bounded group of threads with a `PathFile` |

Every participant must cooperate. Use the same canonical path, protocol and stripe layout in a trusted local directory. Never keep a `SharedFile` open across replacement. Never delete or rename lock files while any participant is active.

## Hold a lease across an operation

```rust,no_run
use fileconcur::SharedFile;
use std::{io, time::Duration};

fn main() -> io::Result<()> {
    let file = SharedFile::open("events.bin")?;
    let start = {
        let mut writer = file.write_timeout(Duration::from_secs(2))?;
        let start = writer.append(b"ready")?;
        writer.sync_all()?;
        start
    };
    let mut bytes = [0; 5];
    file.read()?.read_exact_at(start, &mut bytes)?;
    assert_eq!(&bytes, b"ready");
    Ok(())
}
```

Use `read` and `write` for blocking leases. A busy `try_read` or `try_write` returns `WouldBlock`. Timed calls return `TimedOut` after the lock wait budget expires. Zero duration permits one nonblocking attempt per lock. Deadlines apply to contention and cannot interrupt operating system I/O. Timed retries use exponential backoff. Set the initial and maximum delays with `Backoff::new`.

`FileOptions::prefer_writers(true)` asks readers on the same canonical path within this process to wait behind queued whole-file writers. Other processes follow OS scheduling. This reduces writer starvation without guaranteeing fairness. `stats()` reports local acquisitions, contended requests, retry sleeps, timeouts and waiting whole writers.

A lease releases its locks on drop. Never upgrade a read lease in place or nest leases. Drop the first lease and revalidate data. For multiple existing files use `PathFile::read_many` or `PathFile::write_many`. They acquire in canonical order, reject duplicate paths, and return leases in argument order. Each file has its own wait budget unless you use `read_many_timeout` or `write_many_timeout`, which share one budget. Changes across files are not transactional.

## Coordinate byte ranges

```rust,no_run
use fileconcur::FileOptions;
use std::{io, time::Duration};

fn main() -> io::Result<()> {
    let file = FileOptions::new()
        .stripes(128).block_size(4096)
        .workers(8).timeout(Duration::from_secs(3))
        .open("blocks.bin")?;
    file.create_or_write()?.set_len(8192)?;
    {
        let mut w = file.write_ranges(&[4096..4100, 0..4])?;
        w.write_all_at(0, b"head")?;
        w.write_all_at(4096, b"tail")?;
    }
    file.write()?.sync_all()
}
```

`FileOptions::open` resolves the path. The first lease checks the stripe layout and opens data. To create missing data, call `create_or_write`. For a stable read/write handle, use `open_shared`. A read-only `PathFile` still requires write access for sidecar coordination.

| Protocol | Coordination | Restrictions |
| --- | --- | --- |
| `Native` | Persistent `.fileconcur-lock` | Whole file. Matches the lock used by `SharedFile` |
| `Injekt` | Persistent `.injekt-lock` | Whole file. The database engine owns its format and recovery |
| `Striped` | Persistent `.fileconcur-range-lock`, layout record and numbered sidecars | All participants must agree on the layout |

Striped files default to 32 stripes and 64 KiB blocks. A block maps to its block number modulo the stripe count. Collisions may serialize unrelated ranges. Choose 1–256 stripes and a positive block size. A whole-file read opens every stripe, so allow enough file descriptors. A whole-file write locks only the gate exclusively.

Range sets accept nonempty, in-bounds, half-open intervals. Overlaps and adjacent intervals are merged. Gaps remain inaccessible even if their bytes happen to hash to a held lock. Unique stripes are acquired in ascending order with one wait budget for the entire set. Range leases cannot append, resize or sync the file. Use a whole-file write lease after dropping them.

### Upgrading from 0.2

The default stripe mapping is unchanged. Path lease types changed in 0.9, as explained in the [migration guide](MIGRATION.md). Version 0.5 records the stripe layout in a persistent `.layout` sidecar and rejects incompatible 0.5 clients at first use. Older clients do not check that marker. Upgrade every participant before using custom stripes. To change a registered layout, quiesce all participants and migrate data to a fresh path with the desired layout. From 0.6, new clients share a persistent protocol registration. Older clients still bypass it. Quiesce all old writers and check which protocol they used before upgrading. A missing read creates no registration. Never delete the domain, generation, protocol or stripe records. Blocking conflicting leases on the acquiring thread return `NestedLease`. Detection is best effort for leases moved to other threads. Timed and nonblocking operations retain their existing error behavior.

A cooperating native replacement advances the generation before publication. A prior `SharedFile` then returns `StaleHandle` and must be reopened. Explicit `with_exclusive_path` callbacks and failed rename attempts can also conservatively invalidate stable handles. Use `PathFile` for replaceable paths. Noncooperating replacement remains unsupported.

## Publish changes atomically

```rust,no_run
use fileconcur::{crc32, LockProtocol, PathFile, PublishOptions};
use std::io;

fn main() -> io::Result<()> {
    let file = PathFile::new("state.bin", LockProtocol::Native)?;
    let options = PublishOptions::new().expected_crc32(crc32(b"abcd"));
    file.publish_snapshot_with(4, &[(2, b"cd"), (0, b"ab")], 2, options)?;
    file.atomic_update(|copy| {
        copy.write_all_at(1, b"BC")?;
        copy.append(b"!")?;
        Ok(())
    })?;
    assert_eq!(file.read()?.crc32()?, crc32(b"aBCd!"));
    Ok(())
}
```

`atomic_update` copies an existing file before applying edits. Budget enough free space for another generation. `publish_snapshot` writes a new generation from complete, disjoint regions and can create the destination. Both hold the whole-file lock until completion. Never reacquire a lease inside the callback. `build_snapshot` remains available to create a private, unpublished file without overwriting another path.

Publication uses one same-directory rename. A failed edit, checksum mismatch or failed rename leaves the original data in place. An interrupted process may leave an uncommitted working copy. The next publication discards it automatically. Call `recover()` for explicit cleanup. Cleanup requires the recognized `.fileconcur-stage` ownership marker and only removes its reserved `.fileconcur-stage.tmp` file. Unknown markers and symlinks fail closed. Recovery never promotes an incomplete candidate.

| Durability | Behavior |
| --- | --- |
| `Buffered` | Rename without a data flush |
| `File` (default) | Sync the working copy before rename |
| `FileAndDirectory` | Also sync the parent directory on Unix. Windows returns `Unsupported` before editing |

Use `FileError::get(&error)` for structured details. **`PublishedButUnsynced` means the rename succeeded.** Check the live generation before retrying a non-idempotent update. CRC-32 detects accidental corruption. It provides no authentication. The caller supplies the expected value and stores any checksum needed later.

Atomic visibility depends on filesystem replacement support. Power-loss durability depends on the OS, storage and sync policy. A replacement creates a new file identity. Unix access mode bits are copied without set-ID bits. Ownership, custom ACLs, extended attributes, links and alternate streams may change. Use a directory with appropriate access controls.

Up to 16 unlocked coordination handles are kept per open handle and shared across clones. An in-use descriptor is never returned to another lease. Keep sidecars stable even when a lease is idle.

### Integrity and failure handling

Use `publish_verified` to derive a CRC-32 from the input and verify the entire candidate before rename. Retain the returned value externally. `FileOptions::verify_on_read(crc)` checks a full generation under its shared lease and disables mutation and range-only reads. `recover_detailed` reports repairs and discarded working copies. An incomplete known marker is repairable only without a pending candidate.

`FileOptions::retry(RetryPolicy::new(retries, delay))` retries transient errors for replay-safe exact lease reads, positioned writes, pool transfers, path lease opens and file syncs. It never reruns edit callbacks, appends as a whole, or rename. Full disks and denied access fail immediately. Free space or correct permissions before retrying. For in-place batches, inspect `IoPool::write_batch_report` or `read_batch_report`. A rejected batch transfers nothing. Failed regions may have transferred a prefix. Skipped regions were never attempted, while independent chunks can finish. An outer error means a pool failure.

## Batches and buffering

`read_batch` and `write_batch` use a single lease and automatically select up to 64 workers based on logical CPUs, region count, total bytes and the configured cap. Lease-level `read_disjoint` and `write_disjoint` accept an explicit worker count. Regions must be preallocated and nonoverlapping. Validation precedes I/O. An I/O error can leave part of an in-place write applied.

```rust,no_run
use fileconcur::{IoPool, LockProtocol, PathFile};
use std::io;

fn main() -> io::Result<()> {
    let file = PathFile::new("parts.bin", LockProtocol::Native)?;
    file.create_or_write()?.set_len(8)?;
    let pool = IoPool::new(2)?;
    let buffers = pool.write_batch(&file, vec![(4, b"tail".to_vec()), (0, b"head".to_vec())])?;
    let filled = pool.read_batch(&file, buffers)?;
    assert_eq!(filled[0].1, b"tail");
    Ok(())
}
```

A `SharedFile` lease also exposes independent `cursor()` objects implementing `Read` and `Seek`, with `Write` on exclusive leases. Use `buffered_reader(capacity)` or `buffered_writer(capacity)` to coalesce small operations. Explicitly flush a buffered writer, drop it, then use `sync_all` if durability matters.

## Optional async API

```toml
fileconcur = { git = "https://github.com/ParallelCodigo/fileconcur", tag = "v1.0.0-rc.1", features = ["async"] }
```

`PathFile::read_async`, `write_async`, `atomic_update_async` and `run_async` run on a shared pool of 2–8 workers. Use `AsyncPool::new(workers, capacity)` for isolation. Submission to a full queue returns `WouldBlock`. Dropping the future skips queued jobs and requests cancellation at lock waits. A callback or write already underway may still commit. Never block a worker waiting for a job in the same pool.

## Operating limits

Ordinary writes and batches have no crash rollback. The library does not bypass exclusive OS handles or permissions. Network filesystems, noncooperating writers, hard-link aliases, changing symlinks, hostile directory changes and external replacement are outside the protocol. Keep persistent sidecars and the canonical data path stable.

## Development

```sh
cargo test --locked
cargo test --locked --all-features
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo doc --locked --all-features --no-deps
cargo bench --locked --bench workloads
```

The CI matrix covers Linux, Windows and macOS, plus Rust 1.89 on Linux. Tests use temporary files and include subprocess contention, interrupted publication, injected failures and reverse-order lock requests.
