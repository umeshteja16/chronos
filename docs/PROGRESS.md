# Chronos v1 progress

The foundation includes a private Cargo workspace, pipeline configuration validation, smoke tests and the Linux verification script.

`bash scripts/check.sh` passed on Ubuntu WSL2 with Rust 1.100.1. It checked formatting, built the workspace, ran Clippy with warnings treated as errors, and passed all three integration tests in both debug and release profiles.

## Core market data

Implemented typed instrument identifiers, timestamps, source and recording sequences, fixed-point prices and quantities, and validated trade and L2 update payloads. Exact decimal conversions round-trip signed 64-bit values at every supported scale.

`bash scripts/check.sh` passed on Ubuntu WSL2 with Rust 1.100.1, including all eight integration tests in debug and release profiles.

## v0.1.0 binary protocol

Implemented allocation-free encoding and decoding for the versioned trade and level-update frames. The [wire format](binary-format.md) specifies byte order, field offsets and validation rules.

`bash scripts/check.sh` passed on Ubuntu WSL2 with Rust 1.100.1. All 15 integration tests passed in debug and release, including golden vectors for both frame kinds and rejection of malformed inputs.

## Reference L2 order book

Implemented bounded bid and ask depth, snapshot replacement, and source sequence tracking. The [book contract](order-book.md) describes stale state and the feed normalization assumptions.

`bash scripts/check.sh` passed on Ubuntu WSL2 with Rust 1.100.1. All 21 integration tests passed in debug and release, including six reference book scenarios.

## Order book differential and property tests

Generated streams compare the reference book with a vector model after each snapshot and update. They check both sides' depth, ordering, best quotes, price lookups and capacity handling. A separate property checks old updates, sequence gaps, missing sequences and recovery from a new snapshot.

`bash scripts/check.sh` passed on Ubuntu WSL2 with Rust 1.100.1. All 23 integration tests passed in debug and release. The two properties also passed 4,096 cases each with `PROPTEST_CASES=4096 PROPTEST_RNG_SEED=20261227 cargo test --locked -p chronos-book --test properties`.

## v0.2.0 order book engine

Added a contiguous price ladder with bounded depth, constant-time best quotes and reusable snapshot buffers. The [book contract](order-book.md) describes the layout and update costs. The ladder and the reference book matched across generated streams.

`bash scripts/check.sh` passed on Ubuntu WSL2 with Rust 1.100.1. All 25 integration tests passed in debug and release. The release properties also passed 4,096 cases each with seed `20261227`.

## Bounded SPSC ring buffer

Added a preallocated FIFO ring with backpressure, shutdown and ownership transfer for reusable batches. The [queue contract](queue.md) describes the endpoint behavior and atomic handoffs.

`bash scripts/check.sh` passed on Ubuntu WSL2 with Rust 1.100.1. All 31 tests passed in debug and release, including queue capacity, counter wraparound, cross-thread transfer, shutdown, item cleanup and batch reuse.

## v0.3.0 concurrency and memory management

Verified the bounded ring with four Loom models covering slot reuse, producer shutdown, consumer shutdown and counter wraparound. In temporary builds, the models caught relaxed cursor publication on either side and a consumer that checked for data before observing producer shutdown.

`bash scripts/check.sh` passed on Ubuntu WSL2 with Rust 1.100.1. All 34 tests passed in debug and release, including the Loom models and reusable-batch round trip.

## Batched UDP reception

Added a Linux UDP receiver using `recvmmsg`, reusable payload buffers and one canonical event frame per datagram. The [UDP contract](udp-transport.md) describes socket order, malformed and oversized packets, and receiver backpressure.

`bash scripts/check.sh` passed on Ubuntu WSL2 with Rust 1.100.1. All 37 tests passed in debug and release, including three UDP loopback tests covering batch limits, frame order, buffer reuse and per-datagram errors.

## v0.4.0 networking and feed simulation

Added a [seeded L2 feed simulator](feed-simulation.md) with configurable bursts, virtual timestamps and packet loss. Added bounded per-source sequence tracking for gaps, duplicates and late arrivals.

`bash scripts/check.sh` passed on Ubuntu WSL2 with Rust 1.100.1. All 43 tests passed in debug and release. The UDP loopback test delivered all 10 surviving events from 18 seeded attempts across three bursts. The sequence tracker detected six missing sequences across four gaps, and the golden simulation test accounted for the two trailing drops.

## v0.5.0 persistent journal

Added [segmented append-only storage](journal.md) with CRC-32 validation, synchronized rotation, explicit durable acknowledgment and a sequential reader. On reopen, the writer validates the recording and trims a partial slot in the final unsealed segment.

`bash scripts/check.sh` passed on Ubuntu WSL2 with Rust 1.100.1. All 50 tests passed in debug and release. The seven journal tests also passed 30 consecutive release runs after fixing a lock-release race exposed by the crash-test subprocess. The process-crash test killed a writer with an injected partial write, verified that recovery preserved the synced event, and appended the next event successfully.

## v0.6.0 deterministic replay

Added [sparse journal indexes](journal.md) with streaming recording-key queries and [virtual-time replay](replay.md) with exact rational playback rates. The index is rebuilt from verified segments. Book replay starts from a caller-supplied snapshot.

`bash scripts/check.sh` passed on Ubuntu WSL2 with Rust 1.100.1. All 55 tests passed in debug and release. Indexed queries matched sequential filtering across timestamps and segment boundaries. Replay at 1×, 1.5× and one-third speed produced identical canonical frames and the expected final depth and source sequence in both book implementations.

## v0.7.0 real exchange integration

Added the [Binance Spot public depth adapter](binance-depth.md) with bounded snapshot synchronization, atomic application of sequenced depth batches and automatic reconnects. The adapter preserves exchange IDs and recording order across sessions.

The loopback test uses captured message excerpts to verify snapshot retries, duplicate suppression, gap detection, a fresh snapshot after reconnect, and WebSocket control frames. The live BTCUSDT sample accepted 300 depth messages in 29.114 seconds with one snapshot and zero reconnects.

`bash scripts/check.sh` passed on Ubuntu WSL2 with Rust 1.100.1. All 58 tests passed in both debug and release.

## v0.8.0 performance optimization

Added a [reproducible sustained pipeline benchmark](pipeline-bench.md) and recorded a baseline before adding buffer reuse and batched journal writes. Median saturated append throughput increased from 1.24 million to 5.45 million events per second. Median per-run p99 fell from 22.9 ms to 4.9 ms, with zero measured steady-state allocations and zero lost events. The benchmark reports the final durability sync separately.

`bash scripts/check.sh` passed on Ubuntu WSL2 with Rust 1.100.1. All 59 tests passed in debug and release. A journal test verified byte-for-byte parity with single-record appends across write chunks, segment rotation, and reopen.

## v0.9.0 reliability and stress testing

The [reliability tests](reliability.md) verified queue saturation, ordered drain and indexed replay through two 4,194,304-event runs with zero lost events. Both final books matched the reference implementation. A Linux file-size limit forced a real short batch write before a process kill. Recovery preserved the acknowledged events and the complete unacknowledged event, then removed the partial tail. Corruption tests exercised every byte position in the two-segment fixture and every short-record length.

`bash scripts/check.sh` passed on Ubuntu WSL2 with Rust 1.100.1. All 61 regular tests passed in debug and release. `bash scripts/stress.sh` passed on local ext4 storage.

## v1.0.0 release

The seven Cargo crates use version `1.0.0`. The [case study](portfolio.md) describes the architecture, design trade-offs, benchmark evidence, and a reproducible acceptance run.

`bash scripts/demo.sh` passed on Ubuntu WSL2 with Rust 1.100.1. The seeded demonstration captured and replayed all 131,072 events across 17 segments, matched both final books, and verified crash recovery, corruption handling, UDP reception, and exchange reconnects with fixtures.
