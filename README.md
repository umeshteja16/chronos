# Chronos V2

Chronos is a Rust workspace for a low-latency market data engine. The core library provides exact fixed-point market data types, trade and L2 update validation, and pipeline configuration. The protocol crate encodes and decodes [versioned binary event frames](docs/binary-format.md) using caller-owned buffers.

The book crate provides the [reference L2 order book](docs/order-book.md) with bounded depth, snapshot replacement and source sequence tracking.

Use Ubuntu WSL2 from the repository root. Rustup selects the pinned toolchain.

```bash
bash scripts/check.sh
```

The [implementation plan](docs/IMPLEMENTATION_PLAN.md) specifies the architecture, release milestones and acceptance criteria. The [progress log](docs/PROGRESS.md) tracks completed work.
