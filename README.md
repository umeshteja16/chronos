# Chronos V2

Chronos is a Rust workspace for a low-latency market data engine. The core library provides exact fixed-point market data types, trade and L2 update validation, and pipeline configuration. The protocol crate encodes and decodes [versioned binary event frames](docs/binary-format.md) using caller-owned buffers.

The book crate provides a reference L2 order book and a cache-aware price ladder. Both support bounded depth, snapshot replacement and source sequence tracking. See the [order book contract](docs/order-book.md).

The queue crate provides a [bounded single-producer, single-consumer ring](docs/queue.md) for passing events and reusable batches between threads.

The transport crate provides [batched UDP reception](docs/udp-transport.md) for canonical event frames on Linux, [deterministic feed simulation and source sequence tracking](docs/feed-simulation.md), and a [Binance Spot public L2 adapter](docs/binance-depth.md).

The journal crate provides [segmented event storage and indexed reads](docs/journal.md) with explicit durable acknowledgments and recovery of partial writes. The replay crate streams [events on a virtual clock](docs/replay.md) for repeatable playback.

The [sustained pipeline benchmark](docs/pipeline-bench.md) measures the codec, bounded queue, order book and journal together on Linux.

The [reliability tests](docs/reliability.md) cover queue saturation, segmented replay, process-crash recovery and corruption detection.

Use Ubuntu WSL2 from the repository root. Rustup selects the pinned toolchain.

```bash
bash scripts/check.sh
```

The [implementation plan](docs/IMPLEMENTATION_PLAN.md) specifies the architecture, release milestones and acceptance criteria. The [progress log](docs/PROGRESS.md) tracks completed work.
