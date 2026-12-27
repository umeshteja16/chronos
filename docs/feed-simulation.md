# Feed simulation and sequence tracking

`chronos_transport::FeedSimulator` generates one instrument's L2 updates from a `FeedConfig`. Each burst schedules a fixed number of attempts at one virtual UTC timestamp. Consecutive bursts are spaced by the configured interval, with the first at the configured start time. Callers can iterate at any speed or send each timestamp group as a UDP burst. The simulator uses constant memory.

One SplitMix64 sample per attempt determines loss and the synthetic level values. The same configuration produces the same events, timestamps and loss pattern. Loss is configured in basis points from zero through 10,000, with exact no-loss and complete-loss endpoints. The realized loss count depends on the seed and number of attempts. A fully dropped burst yields no events.

The source sequence starts at one and advances on every attempt. The recording sequence starts at one and advances only for emitted events. Exchange and receive times both equal the virtual burst time. Recording sequences preserve the order of events within a burst. For UDP integration, encode each emitted event into one [canonical frame](binary-format.md) and pass received events to the tracker in socket order.

Use one `SequenceTracker` per logical source stream. The tracker establishes a high-water mark on the first sequenced message and classifies later forward arrivals as in order or as gaps with a missing-count estimate. It remembers arrivals within 64 sequence values of history, including the high-water mark. A late first arrival inside that window is out of order, and a repeated arrival is a duplicate. An arrival older than the window has insufficient history for duplicate classification. Unsequenced messages leave the history intact. Start a fresh tracker when the source resets its sequence.

A reported gap describes the jump at the time of observation. Later arrivals can fill it. The first observed sequence provides no evidence about preceding messages, and trailing drops are visible only if another sequence later advances the high-water mark. The simulator's configured attempt count gives tests a separate measure of total loss.
