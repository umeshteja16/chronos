# Reliability tests and operating limits

Run from the repository root in Ubuntu WSL2.

```bash
bash scripts/check.sh
bash scripts/stress.sh
```

The regular checks include a 131,072-event pipeline test and the journal fault tests. The stress script reruns the journal tests and runs the extended pipeline test in release mode. It defaults to Linux storage under `$HOME/.cache/chronos-v2`. Set `CHRONOS_STRESS_DIR` to use another local Linux filesystem. Allow roughly 321 MiB of free space for one test journal in addition to Cargo build storage. The two seeds run in sequence and use separate temporary journals.

## Backpressure and replay

The producer sends seeded L2 updates for one instrument in batches of 128. The consumer waits until the two-slot queue reports `Full`. The producer retries with the returned batch and reuses storage through a four-buffer pool. The consumer decodes, applies each event to the price ladder, and appends to segments capped at 8,191 events. After the producer closes, the consumer drains the queue and syncs the journal.

Replay at 1.5× compares every event and virtual timestamp with the seeded stream. The final source sequence and both sides of the price ladder must agree with a reference book rebuilt from the feed. A bounded indexed query verifies continuity across a middle segment boundary.

The extended tests ran on Ubuntu WSL2 (Linux 6.18.33.2, x86-64), using Rust 1.100.1 and ext4 storage on an Intel Core i7-1255U host. The two pipeline runs took 16.05 seconds combined, including indexed replay and verification. The count of batches that encounter a full queue depends on thread scheduling.

| Seed | Events | Segments | Batches retried after `Full` | Lost events |
| ---: | ---: | ---: | ---: | ---: |
| 20261227 | 4,194,304 | 513 | 32,323 | 0 |
| 20261228 | 4,194,304 | 513 | 32,229 | 0 |

## Crash recovery and corruption

The crash test syncs five events across two segments. A subprocess file-size limit then lets an actual `append_batch` write complete one more event and the first 17 bytes of the following record. The writer returns `EFBIG`, and subsequent appends and syncs fail until reopen. The parent sends `SIGKILL` while the writer still holds its lock. Reopen must preserve the five acknowledged events and the complete sixth event, remove exactly 17 bytes, and allow the remaining events to be appended and verified.

The corruption test flips one bit at each of 288 byte positions across two segment headers, two event records, and one seal. Sequential reads, index construction, and writer reopen must reject each case, and the modified segment bytes must remain intact. A separate test exercises each partial length from 1 through 79 bytes. A partial slot in the final unsealed segment is recoverable on writer reopen. The same number of bytes after a seal must be rejected.

## Operating limits

| Area | Limit or behavior |
| --- | --- |
| Queue | The tested pipeline holds up to two queued batches or 256 events. Its producer can retry because it controls the synthetic source. UDP senders can continue transmitting while a receiver pauses, so packets can be lost when the socket receive buffer fills. |
| L2 book | The tested capacity is 128 levels per side. A sequence gap or a depth overflow marks the book stale and requires a fresh snapshot. |
| Journal | Each run uses one writer, with readers opening after it closes. `sync` is the durable acknowledgment point. Reopening verifies every record, so recovery work grows with journal size. |
| Integrity | A complete corrupt record stops verification. Detecting the disappearance of whole trailing records or trailing segment files requires external metadata. |
| Stress scope | The extended run covers two finite, unpaced synthetic workloads on one local filesystem. Process termination leaves the kernel and filesystem running. Power-loss behavior, multi-instrument load, and live-network delivery are outside this test's scope. |
