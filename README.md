# Chronos V2

Chronos is a Rust workspace for a low-latency market data engine. The initial workspace contains validated pipeline configuration and a repeatable verification command.

Use Ubuntu WSL2 from the repository root. Rustup selects the pinned toolchain.

```bash
bash scripts/check.sh
```

The [implementation plan](docs/IMPLEMENTATION_PLAN.md) specifies the architecture, release milestones and acceptance criteria. The [progress log](docs/PROGRESS.md) tracks completed work.
