# Chronos V2 implementation plan

Chronos normalizes market data, maintains L2 state and records input for deterministic replay. Correctness, durability and determinism govern performance changes. Keep the core independent of transports, storage, and user interfaces. Use bounded memory and explicit backpressure between stages.

## Architecture

1. Normalize exchange, historical and synthetic inputs into typed events. Store prices and quantities as scaled integers and timestamps as UTC epoch nanoseconds. Preserve source timestamps and exchange sequence IDs alongside the recording order.
2. Encode events in a documented, versioned, little-endian format. Validate lengths, schema versions and event fields before publishing a decoded event. Reuse buffers on the hot path.
3. Apply snapshots and updates to an L2 book. Keep a straightforward reference implementation for differential testing. A faster price ladder must preserve semantics for deletion, best prices and sequence gaps.
4. Pass batches through bounded single-producer, single-consumer queues. Define what happens at capacity and during shutdown. Model memory ordering with Loom and keep any unsafe code narrowly scoped.
5. Receive UDP in batches and provide seeded feed simulation. Track duplicates, gaps and out-of-order messages. Validate live exchange adapters against recorded fixtures and measure observed feed behavior separately.
6. Append canonical events to versioned, checksummed segments. Define the durable acknowledgment point, recover incomplete tails and reject corruption. Add sparse indexes and streaming queries for historical reads.
7. Replay the same recording order across runs using a virtual or monotonic clock. Verify the canonical stream and final book independently of playback speed.

Keep live capture and replay separate from order execution. Expose working features through Rust first and add CLI and downstream interfaces as their contracts stabilize.

### Market data contract

Prices and quantities are signed 64-bit integer atoms. Instrument metadata supplies independent scales of 0 through 18 decimal places. Compare amounts only within the same instrument and scale. The decimal parser accepts ASCII digits, an optional sign and an optional fractional part. It rejects values with excess precision, including extra trailing zeros, and out-of-range values. Formatting emits exactly the configured number of decimal places.

Trades require positive prices and quantities. L2 updates replace the aggregate quantity for a side and price. Their prices must be positive and a zero quantity deletes the level. The typed event header keeps the exchange timestamp and optional source sequence separate from receive time and recording sequence. Within a recording, the engine orders events by receive time and uses recording sequence to break ties.

## Release milestones

| Tag | Deliverable and acceptance |
| --- | --- |
| `v0.1.0` | Fixed-point types and binary protocol with exact conversions, golden vectors and malformed input tests. |
| `v0.2.0` | Reference L2 book, property and differential tests, then a cache-aware price ladder. |
| `v0.3.0` | Bounded SPSC queue, Loom verification and reusable buffers. |
| `v0.4.0` | Batched UDP reception and a deterministic feed simulator with loss and burst tests. |
| `v0.5.0` | Segmented append-only journal, rotation, integrity verification and process-crash recovery. |
| `v0.6.0` | Deterministic replay with virtual time, indexed reads and repeatable stream and book verification. |
| `v0.7.0` | Real exchange integration with snapshot synchronization, continuity checks and reconnect behavior. |
| `v0.8.0` | Sustained-load benchmark baseline followed by measured optimization of the pipeline and steady-state allocations. |
| `v0.9.0` | Stress, crash, corruption and backpressure testing with documented operating limits. |
| `v1.0.0` | Verified release, reproducible acceptance demonstration and portfolio documentation. |

## Development and evidence

Commit each tested engineering change independently. Commit order within a subsystem should preserve the reference implementation, tests and subsequent optimizations. Tag a milestone only after its applicable checks pass.

```text
feat(core): implement fixed-point market data types
feat(protocol): implement binary event encoding and decoding
feat(book): implement reference L2 order book
test(book): add differential and property-based tests
perf(book): introduce cache-aware price ladder
feat(queue): implement bounded SPSC ring buffer
test(queue): verify memory ordering with Loom
feat(transport): implement batched UDP reception
feat(journal): implement segmented append-only storage
feat(replay): implement deterministic market state replay
bench(engine): measure end-to-end latency under sustained load
perf(engine): eliminate steady-state heap allocations
```

Preserve the learning goals across fixed-point arithmetic, binary formats, order book algorithms, cache locality, atomic memory ordering, Linux batch I/O, filesystem durability and reproducible performance measurement. Record trade-offs alongside the corresponding implementation.

Measure throughput, latency percentiles, queue occupancy, event loss, steady-state allocations, CPU and memory use under realistic bursts and sustained load. Record host, toolchain, workload, commands, sample sizes and limitations. Keep data and build products out of Git. Commit benchmark evidence after completing the measurements.
