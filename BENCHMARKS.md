# Running the benchmarks

The dependency-free harness prints CSV with operation counts and throughput. Run it on the storage you intend to use. Use a private temporary directory with enough space for the test files.

```sh
cargo bench --locked --bench workloads
FILECONCUR_FULL=1 cargo bench --locked --bench workloads
cargo run --locked --release --manifest-path comparisons/Cargo.toml
```

For PowerShell, set `$env:FILECONCUR_FULL = "1"` before the second command and remove that environment variable afterward. The full matrix creates two files up to 10 GiB **each** using `set_len`. Space consumption depends on sparse file support. Choose a volume with sufficient room.

## Workloads

- The short run uses 1 and 16 MiB files at one and four threads. The full run covers 1 MiB, 64 MiB, 1 GiB and 10 GiB at 1, 2, 4, 8, 16, 32 and 64 threads.
- Random requests operate on deterministic 64-byte offsets. Mixed workloads write every fifth operation. `std-read` has no synchronization. Shared operations obtain one whole-file lease per request. Striped operations obtain one range lease per request.
- Batch tests read 16 buffers of 64 KiB under one lease. They compare scoped workers to repeated calls through a persistent pool. One batch is one operation.
- The separate comparison crate reads 64 bytes from a 1 MiB file with 1, 4 and 16 threads. The fs2 and fs4 cases open and lock a fresh sidecar handle for each read. The parking_lot case coordinates only within the process. The memmap2 case copies from preloaded anonymous mapped RAM, a memory-only reference. It does not benchmark an unsafe live file mapping.

The comparison crate has its own dependency lockfile and is excluded from the published library. Use multiple runs and report the CPU, filesystem, cache state, file sizes and spread alongside the median. These tests include scheduling and synchronization overhead and do not measure sustained physical disk bandwidth, power-loss survival or tail latency.

## Latency

Run `cargo bench --locked --bench latency` for 64 warm-up operations followed by 4,096 measured requests per mode. The harness reports nearest-rank p50, p95 and p99 in nanoseconds. Timings include lease acquisition and release without a storage flush. These are single-caller measurements. Use the workload matrix to evaluate contention separately.
