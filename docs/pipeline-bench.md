# Sustained pipeline benchmark

The benchmark runs a seeded synthetic L2 feed through the canonical codec, a bounded SPSC queue, the price ladder and the segmented journal. Two threads transfer bursts of 128 frames through a 128-slot queue. At capacity the producer retries, preserving every event. The benchmark verifies the whole recording against the original stream and compares the final ladder to the reference book after the timed interval.

The paced load offers 128 updates every 2 ms for 2,048 measured bursts. The saturated load submits 16,384 bursts as fast as the producer and queue allow. Both runs warm the book and journal with one untimed burst. The feed uses seed 20261227 and visits up to 101 prices per side, including deletes. Journal writes use one warmed segment on the WSL ext4 filesystem. There is one explicit sync after the queue drains. The benchmark reports append throughput separately from the final sync, and treats all events in a burst as completed when that burst is fully appended.

Use Ubuntu WSL2 from the repository root.

```bash
export CARGO_TARGET_DIR="$HOME/.cache/chronos-v2/target"
mkdir -p "$HOME/.cache/chronos-v2"
cargo build --release --locked -p chronos-journal --example pipeline_bench
for trial in 1 2 3; do
  "$CARGO_TARGET_DIR/release/examples/pipeline_bench" "$HOME/.cache/chronos-v2" paced 2048
  "$CARGO_TARGET_DIR/release/examples/pipeline_bench" "$HOME/.cache/chronos-v2" saturated 16384
done
```

The first-stage timestamp is the scheduled burst time for paced runs and the timestamp before burst generation for saturated runs. Thus paced latency includes missed send deadlines and saturated latency includes queue backpressure. Latencies use 1 µs histogram buckets with an overflow bucket at 100 ms. Queue occupancy is sampled after a successful send. A full count means a burst encountered capacity at least once. Rust allocation counts include successful allocations and reallocations during the timed interval. CPU time includes both worker threads and the final sync. Peak RSS is the Linux process high-water mark at the end of the measured interval. Page cache and kernel memory are outside this measure.

## Baseline

Measured on 2026-12-27 on Ubuntu WSL2, Linux 6.18.33.2, Rust 1.100.1, Intel Core i7-1255U with 12 logical CPUs. The process used ordinary WSL scheduling. Each value is the median of three release runs. Latency columns are medians of the per-run percentiles. The baseline allocates one frame vector per burst and calls `append` per event.

| Workload | Events per run | Events/s | Append p50/p95/p99 (µs) | Mean/peak queue batches | Bursts blocked | Allocation calls / bytes | CPU s | Peak RSS KiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Paced | 262,144 | 64,029 | 180 / 355 / 748 | 1.00 / 4 | 0 | 2,048 / 16,777,216 | 4.156 | 2,804 |
| Saturated | 2,097,152 | 1,244,444 | 12,988 / 17,713 / 22,912 | 127.44 / 128 | 16,130 | 16,384 / 134,217,728 | 3.381 | 4,144 |

All baseline runs recorded every event and matched the reference book. This benchmark covers an in-process pipeline with a synthetic feed and warmed local storage. It excludes network transport, live exchange parsing, periodic sync and segment rotation.
