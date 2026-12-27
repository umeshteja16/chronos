# Deterministic replay

Pass a `JournalReader` or a range query from `IndexedJournal` to `chronos_replay::Replay::new` with a positive `PlaybackRate`. The replay iterator yields each unchanged event with its elapsed virtual time in integer nanoseconds. Each run starts at zero on its first event, including when it starts inside a recording.

The rate is a ratio of recording time to virtual time. At 2/1, an event 10 ns after the first is due at 5 ns. At 1/2, it is due at 20 ns. The clock scales each timestamp's offset from the first event and rounds down to a whole nanosecond. Equal virtual times preserve recording order, including when a faster rate rounds distinct times to the same value. The iterator performs no sleeps, and the calculation is independent of wall-clock time and caller processing speed.

Replay verifies that recording keys strictly increase and stops at the first order or input error. It keeps only the previous key and clock origin. To reconstruct a book, first install a snapshot for the instrument from before the replay window, then apply the replayed events. Snapshots are supplied by the caller under the current [event format](binary-format.md).

The integration test compares canonical frame bytes with the original fixture and checks final depth and source sequence against expected values in both order book implementations. The same fixture is replayed at 1×, 1.5× and one-third speed, across segment boundaries and timestamp ties.
