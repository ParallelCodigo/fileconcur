# Migrating to the stable API

## Upgrade cooperating applications together

1. Stop all users of the data file and back up the live generation. Record the canonical path, protocol and any custom stripe count and block size. No data-format conversion is needed.
2. Use the original settings on first open. Native, Injekt and Striped use separate OS locks. The new protocol record rejects conflicting choices made by upgraded clients. Earlier clients cannot see that safeguard. Do not mix protocols, aliases or layouts.
3. Preserve the persistent sidecars next to the data, including the domain lock, protocol, generation, stripe layout, individual stripe locks and staging marker. Suffixes used by fileconcur are reserved, including temporary setup files ending in `.fc-init`. To change protocols, migrate while offline to a fresh pathname.
4. Use `PathFile` everywhere the live file may be replaced. Handle `FileError::StaleHandle` by reopening and revalidating, never by blindly replaying a write. For `PublishedButUnsynced`, the new generation is already visible.

## Port 0.5–0.8 code

Remove explicit `PathLease` annotations or choose the capability returned by the method.

| Methods, including timed and nonblocking variants | New lease | Permitted operations |
| --- | --- | --- |
| read, read_many | PathReadLease | Read bytes and calculate CRC-32 |
| write, create_or_write, write_many | PathWriteLease | Whole-file reads, writes, append, resize and sync |
| read_range, read_ranges | RangeReadLease | Reads within the interval union |
| write_range, write_ranges | RangeWriteLease | Reads and writes within the interval union |

For code that previously combined both lease kinds in an if expression, move the common work into separate branches or use a local enum. A read-only handle still rejects a request for a write lease at runtime. Once issued, lease capabilities are enforced by Rust. Range boundaries and overlap remain runtime checks.

Construct options through builders so future releases can extend the configuration.

```rust
use fileconcur::{Durability, PublishOptions};
let options = PublishOptions::new()
    .durability(Durability::File)
    .expected_crc32(0x12345678);
```

Add a wildcard arm when matching the public non-exhaustive enums. Prefer `io::Error::kind()` for standard errors and `FileError::get(&error)` for typed protocol, integrity, timeout and recovery information. Disk-full and permission failures need an operator action. In-place mutations can be partial, including during batch errors. Use a verified snapshot or an atomic update for all-or-nothing visibility.

The async feature has a bounded queue. Handle `WouldBlock` on saturation. Cancellation skips queued jobs and signals cooperative lock waits. A running callback can still complete. For safety use bounded lock timeouts and keep asynchronous jobs independent.

## Compatibility policy

The 1.x line preserves the documented public API, default features and on-disk coordination formats across minor releases. Breaking API and protocol changes require a new major version. The supported compiler floor is Rust 1.89. Public API checks run in CI against the most recent stable 1.x tag, using 0.9.0 as the initial baseline. Behavioral tests also cover cancellation, crash boundaries, contention and path replacement.
