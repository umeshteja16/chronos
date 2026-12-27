# Bounded SPSC ring buffer

`chronos_queue::channel` creates one producer and one consumer from a validated `PipelineConfig`. Each handle requires mutable access for its queue operation. All slots in the configured power-of-two capacity are usable, including a capacity of one. Both operations are nonblocking and use preallocated storage.

| Operation | Result |
| --- | --- |
| Push into a full ring | `PushError::Full(value)` returns the item for the caller to retry or handle as backpressure. |
| Pop from an empty ring with an active producer | `PopError::Empty` allows the caller to retry later. |
| Drop the producer | The consumer can drain pending items in order. Once drained, it sees `PopError::Closed`. |
| Drop the consumer | A push that observes shutdown returns `PushError::Closed(value)`. A push racing shutdown can succeed. Pending items are dropped when both endpoints are gone. |

Each queue item can be a batch. For example, two rings can move preallocated vectors to the consumer and return cleared vectors to the producer for reuse. The pipeline owns the batch size limit and its retry policy.

The producer writes a slot and publishes the write position with release ordering. The consumer acquires that position before taking a value, then releases the read position so the producer can acquire it before reusing the slot. An acquire of the producer's shutdown flag precedes the final write-position read so a consumer can identify a closed, drained queue. Positions wrap with machine-word arithmetic, and the power-of-two capacity lets each position map to a slot by masking. The read and write cursors are aligned to separate 64-byte regions.

## Memory-ordering tests

The queue's unit tests run the implementation with Loom atomics, reference counts and tracked slot access. The models cover slot reuse at capacity one, final publication during producer shutdown, pending-item cleanup during consumer shutdown and cursor wraparound. Integration tests run the standard-library implementation, including the reusable batch round trip.

`bash scripts/check.sh` includes both suites. To run just the Loom models, use `cargo test --locked -p chronos-queue --lib`.
