# Chronos v1

Chronos is a Rust market data engine that normalizes events, maintains L2 order books, and records input for deterministic replay. The workspace uses exact fixed-point prices and quantities, bounded queues, and explicit durability acknowledgments.

From the repository root in Ubuntu WSL2, run the `v1.0.0` acceptance demo with the pinned Rust toolchain.

```bash
bash scripts/demo.sh
```

The demo runs a seeded capture through queue saturation, journal rotation, and indexed replay. It also runs crash recovery, corruption, UDP, and exchange loopback checks. The case study includes expected output, benchmark results, and operating limits. [Chronos v1 case study](docs/portfolio.md)

## Components

The core crate provides exact fixed-point types and market event validation. The protocol crate encodes and decodes [versioned binary event frames](docs/binary-format.md) using caller-owned buffers.

The book crate provides a reference L2 order book and a cache-aware price ladder. Both support bounded depth, snapshot replacement and source sequence tracking. See the [order book contract](docs/order-book.md).

The queue crate provides a [bounded single-producer, single-consumer ring](docs/queue.md) for passing events and reusable batches between threads.

The transport crate provides [batched UDP reception](docs/udp-transport.md) for canonical event frames on Linux, [deterministic feed simulation and source sequence tracking](docs/feed-simulation.md), and a [Binance Spot public L2 adapter](docs/binance-depth.md).

The journal crate provides [segmented event storage and indexed reads](docs/journal.md) with explicit durable acknowledgments and recovery of partial writes. The replay crate streams [events on a virtual clock](docs/replay.md) for repeatable playback.

The [sustained pipeline benchmark](docs/pipeline-bench.md) measures the codec, bounded queue, order book and journal together on Linux.

The [reliability tests](docs/reliability.md) cover queue saturation, segmented replay, process-crash recovery and corruption detection.

## Verification

Rustup selects the pinned toolchain. Run the full workspace checks and extended stress suite from the repository root.

```bash
bash scripts/check.sh
bash scripts/stress.sh
```

The [implementation plan](docs/IMPLEMENTATION_PLAN.md) specifies the architecture, release milestones and acceptance criteria. The [progress log](docs/PROGRESS.md) tracks completed work.
