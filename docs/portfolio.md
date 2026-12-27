# Chronos v1 case study

Chronos is a Rust engine for capturing market data, maintaining a live L2 book, and reconstructing that book from a recording. The project pairs a reference implementation with an optimized path and uses deterministic fixtures to check that both produce the same result.

```text
Seeded feed → canonical frames → bounded SPSC queue → price ladder → journal
                                                                      ↓
Reference book ← virtual-time replay ← sparse query ← verified segments
```

The acceptance path above starts from a known empty snapshot. Linux batched UDP reads canonical frames from a socket. The Binance adapter follows public depth updates using a REST snapshot and a WebSocket stream, and rebuilds from a fresh snapshot after a gap. [UDP reception](udp-transport.md) · [Binance depth integration](binance-depth.md)

## Run the acceptance demo

Use Ubuntu WSL2 with Rustup from a checkout of `v1.0.0`.

```bash
bash scripts/demo.sh
```

The command uses synthetic data and loopback fixtures. Cargo may download locked dependencies on the first run. Build output and temporary recordings go under `$HOME/.cache/chronos` by default. Each successful run removes its temporary journals.

| Check | Expected result |
| --- | --- |
| Bounded capture and drain | Seed `20261227` produces 131,072 events across 17 segments. At least one batch retries after `Full`, and no event is lost. The exact retry count depends on scheduling. |
| Indexed replay | At 1.5×, replay matches every event and virtual timestamp. Both final books have 100 bid levels and 99 ask levels at source sequence 131,072. An indexed query returns recording sequences 65,527 through 65,530 across a segment boundary. |
| Replay at different speeds | A separate fixture compares canonical frame bytes and final book depth at 1×, 1.5×, and one-third speed. |
| Journal failure | A short batch write followed by `SIGKILL` leaves a recoverable prefix. Complete-record corruption is rejected, and a partial slot is trimmed only at the end of the final unsealed segment. |
| Transport | UDP batch order and per-datagram errors verify on loopback. The exchange fixture covers snapshot retry, duplicates, a sequence gap, and recovery on reconnect. |

## Engineering decisions

| Decision | Trade-off and verification |
| --- | --- |
| Scaled integers and versioned frames | Exact decimal conversion and fixed-width encoding make recordings reproducible. Each instrument supplies its own scales. Golden vectors and malformed-input tests cover both frame kinds. [Binary format](binary-format.md) |
| Reference map and contiguous price ladder | The map provides an independent oracle. The ladder preallocates depth and provides constant-time best quotes. Inserts and deletes can shift levels. Differential tests cover updates, deletes, and stale state. [Order book contract](order-book.md) |
| Bounded SPSC ownership transfer | Each full push returns the original batch to the producer for retry. A second ring recycles buffers. Loom checks publication, slot reuse, cursor wraparound, and shutdown. [Queue contract](queue.md) |
| Segmented journal and sparse index | The writer batches checksum-protected records and acknowledges durability at `sync`. Rotation seals files. Reopen scans the recording, and the index trades checkpoint memory for a shorter scan when seeking. [Journal contract](journal.md) |
| Rational virtual time | Playback rate scales elapsed time using integer arithmetic. The journal preserves recording order through timestamp ties, and the caller supplies the initial snapshot. [Replay contract](replay.md) |

## Measured results

Across three saturated benchmark trials per build, reusing buffers and batching writes raised median append throughput from 1.24 million to 5.45 million events/s. Median per-run p99 append latency fell from 22.9 ms to 4.9 ms, and measured steady-state Rust allocations fell to zero. Median final sync time rose from 119 ms to 390 ms. These trials used a seeded in-process source and one warmed segment on WSL2 ext4, with final sync timed separately. [Benchmark workloads and reproduction commands](pipeline-bench.md)

The extended reliability suite processed 8,388,608 events across two seeds with forced queue saturation, segment rotation, and zero observed loss. Both replays matched every input event and the final reference book. Recovery tests cover process termination on local ext4. A UDP sender can continue while a receiver is paused, so the synthetic backpressure result does not establish lossless network delivery. Binance book reconstruction across reconnects requires retaining snapshots and batch boundaries alongside the canonical level events. [Reliability tests and operating limits](reliability.md) · [Binance recording details](binance-depth.md)

The local Git tags trace the implementation from fixed-point types through reference and optimized books, concurrency modeling, transport, journaling, replay, benchmarking, and fault testing. The `v1.0.0` release aligns the seven private Cargo crate versions with the project tag. [Milestone plan](IMPLEMENTATION_PLAN.md) · [Verification history](PROGRESS.md)
