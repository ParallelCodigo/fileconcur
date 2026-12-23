# Release qualification

Only promote the exact candidate commit after all CI jobs pass and the 24-hour soak completes. Keep the commit ID, CI link, executable checksum and final log with the release evidence. Any lost write, unreported conflict, unexpected recovery, timeout, failed job or incomplete run blocks promotion.

## CI

- Native Linux, macOS and Windows runners exercise the default and optional async APIs, compile-fail examples, configuration and quick stress scenarios. Linux also checks the minimum compiler, Rust 1.89.
- Check formatting, Clippy, rustdoc, the comparison build and a packaged clean build. Compare the public API against the latest stable 1.x release or the 0.9.0 baseline.
- Property tests generate interval unions, reverse the request order and compare valid access with a 64-byte mask. Generated valid and invalid batches are checked against a byte-for-byte reference image.
- On Linux, run the full matrix and the separate fuzz target below. Only the fuzz harness uses libFuzzer. The library has no dependencies and forbids unsafe code.

## Reproduce a run

Use an isolated, writable temporary directory on a local filesystem. Each test creates its own directory there. Run the full suite on a Linux volume supporting sparse files. The 100 GiB case checks logical addressing and file length at the first, middle and last offsets. It does not measure physical capacity or throughput.

```sh
cargo test --locked
cargo test --locked --all-features
cargo run --release --locked --example qualify -- quick
cargo run --release --locked --example qualify -- full
cargo run --release --locked --example qualify -- soak-smoke
cargo run --release --locked --example qualify -- soak
```

| Full-run workload | Acceptance check |
| --- | --- |
| 1 KiB, 1 MiB, 1 GiB, 10 GiB and 100 GiB | All sentinel offsets and lengths agree |
| 1 to 256 threads, powers of two | Eight serialized counter updates per thread with a synchronized start |
| 1 to 64 child processes, powers of two | Each rejects both conflicting lock requests before the barrier opens, then completes 16 updates |
| 10 million deterministic positioned operations | Each read and the final 1 MiB image match the reference model |
| 10,000 process exits inside atomic updates | Four interruption points before commit, every abandoned copy recovered and the live data unchanged |

The child processes exit without running Rust destructors. These tests exercise recovery from process interruption. Storage power loss, hostile directory changes and noncooperating writers remain outside this claim.

The soak runs one process for 86,400 active seconds. It checks the counter, disjoint range updates, contention and the entire 1 KiB file on every tick, plus a verified atomic replacement every 300 ticks. Gaps over five seconds do not count. A restart requires a fresh run. The three-second smoke mode checks the harness only. Preserve stdout and stderr separately and require a final `PASS` with at least 86,400 active seconds.

## Fuzzing

```sh
rustup toolchain install nightly --profile minimal
cargo install --locked cargo-fuzz --version 0.13.2
cargo +nightly fetch --locked --manifest-path fuzz/Cargo.toml
cargo +nightly fuzz run ranges -- -runs=100000 -max_len=34 -timeout=20 -seed=12345
```

The target interprets up to 16 intervals, including invalid endpoints and integer overflow. It checks access decisions, readback and the entire resulting image against a byte-mask model. The fuzz process retains its small temporary fixture until the runner is discarded. Use a disposable temporary directory locally. Keep a reproducer for any failure and add a regression test before promotion.
