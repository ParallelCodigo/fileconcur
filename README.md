# fileconcur

A dependency-free Rust library for cooperative concurrent access to ordinary local files. Requires Rust 1.89 or newer. Supports Windows and Unix APIs; this initial build has been tested on Windows.

## What it solves

Clone a `SharedFile` to share one open data handle across threads. Explicit-offset operations and logical cursors avoid races on the operating system's shared seek position. Multiple readers can proceed simultaneously, conflicting writers wait for exclusive access, and a write lease can dispatch disjoint writes to a bounded set of worker threads. Separately opened instances and cooperating processes synchronize through an OS-locked sidecar file.

This is not a mechanism for bypassing operating-system permissions or third-party exclusive handles.

## Example

```rust
use fileconcur::SharedFile;

fn main() -> std::io::Result<()> {
    let f = SharedFile::open("example.bin")?;
    {
        let mut w = f.write()?;
        w.set_len(8)?;
        w.write_disjoint(&[(0, b"ABCD"), (4, b"EFGH")], 2)?;
        w.sync_all()?;
    }

    let a = f.clone();
    let b = f.clone();
    std::thread::scope(|s| -> std::io::Result<()> {
        let left = s.spawn(move || {
            let mut buf = [0; 4];
            a.read_exact_at(0, &mut buf)?;
            Ok::<_, std::io::Error>(buf)
        });
        let right = s.spawn(move || {
            let mut buf = [0; 4];
            b.read_exact_at(4, &mut buf)?;
            Ok::<_, std::io::Error>(buf)
        });
        assert_eq!(&left.join().unwrap()?, b"ABCD");
        assert_eq!(&right.join().unwrap()?, b"EFGH");
        Ok(())
    })
}
```

Use `read()` or `write()` to hold a lease across multiple operations; `try_read()` and `try_write()` return `WouldBlock` on contention. The lease exposes `cursor()` implementing standard Read/Seek (and Write for exclusive leases). `append()` calculates EOF and writes under one exclusive lease. Call `sync_all()` explicitly when durability is required; cursor `flush()` is a no-op because this library has no user-space buffering.

## Guarantees and limits

- Every cooperating caller must use this protocol and the same canonical file path. Separate independent opens are supported, but hard-link aliases, path replacement, renames, and sidecar deletion while in use are not. Keep the data and its persistent `.fileconcur-lock` sidecar in a trusted writable local directory. Do not mix with other locking protocols, including Injekt2's existing lock protocol.
- A read lease is shared; a write lease is exclusive across cooperating threads and processes. The OS chooses lock scheduling; starvation freedom is not guaranteed. Never acquire a second lease for the same file while holding an exclusive lease; do not attempt to upgrade a read lease in place. Drop it first and revalidate data after acquiring the write lease.
- Disjoint batches require preallocated ranges and reject overlap, overflow and out-of-bounds ranges before writing. All cooperating readers wait until the batch's exclusive lease ends. Worker concurrency is bounded by the requested count and a maximum of 64; the OS or disk may serialize physical I/O.
- In-place writes and batches do not provide crash atomicity, rollback, journaling, or recovery. An I/O failure can leave a partial write. `sync_all` requests OS durability, not transactional semantics.
- OS-enforced share-mode denial, permissions, noncooperating programs, network filesystem semantics, and hostile directory modifications are outside this library's guarantees. The current API requires read/write access even for readers.
- There are no external dependencies or unsafe blocks. This is a synchronous API; use a blocking worker for async runtimes or GUI threads.

## Development

```sh
cargo test
cargo clippy --all-targets -- -D warnings
```

Tests exercise concurrent readers, blocked writers, independent cursors, overlapping range rejection, concurrent disjoint writes, read-modify-write, appends across independent processes and EOF/overflow handling. No actual user data is used.

## License

MIT.
