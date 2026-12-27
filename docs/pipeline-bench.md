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

## Optimized pipeline

The producer and consumer return cleared frame buffers through a second bounded SPSC queue. The pool has 130 buffers, one for each forward slot and one per worker. The consumer reuses its decode buffer and calls `JournalWriter::append_batch`, which groups up to 128 records into a single write within a segment. The baseline is available at commit `6e98f30`.

| Workload | Events per run | Events/s | Append p50/p95/p99 (µs) | Mean/peak queue batches | Bursts blocked | Allocation calls / bytes | CPU s | Peak RSS KiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Paced | 262,144 | 64,029 | 124 / 277 / 466 | 1.00 / 2 | 0 | 0 / 0 | 4.177 | 3,652 |
| Saturated | 2,097,152 | 5,447,888 | 2,754 / 4,343 / 4,924 | 127.16 / 128 | 15,617 | 0 / 0 | 0.798 | 3,892 |

Median saturated append throughput rose 4.38×, and median per-run p99 fell from 22.9 ms to 4.9 ms. Saturated throughput varied from 1.17–1.27 million events/s at baseline and 5.42–5.84 million events/s after both changes. The paced workload kept up in every run. Its p99 varied from 0.60–0.95 ms at baseline and 0.44–0.92 ms on the final build. Median final sync time was 23.4 ms paced and 118.7 ms saturated at baseline, then 96.4 ms and 389.6 ms respectively. Every run recorded all events and matched the reference book. The throughput gain measures the two changes together.

One extended saturated trial per version used 65,536 bursts and 8,388,608 events. Append throughput rose from 1.13 million to 5.21 million events/s, p99 fell from 29.8 ms to 5.5 ms, and measured allocation calls fell from 65,536 to zero. Both recordings and final books verified. Re-run this trial by passing `saturated 65536` to the same executable.
