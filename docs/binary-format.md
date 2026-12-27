# Chronos event wire format

Version 1 defines a 72-byte trade frame and a 64-byte L2 level update frame. All integers are little-endian. Signed fields use two's complement. Offsets are relative to the first byte of the frame.

| Offset | Bytes | Field | Meaning |
| ---: | ---: | --- | --- |
| 0 | 1 | Version | `1` |
| 1 | 1 | Kind | `1` for a trade, `2` for a level update |
| 2 | 1 | Side | `0` for unknown trade aggressor, `1` for buy, `2` for sell |
| 3 | 1 | Flags | Bit 0 marks a present source sequence. Bits 1 through 7 are zero. |
| 4 | 2 | Exchange ID | Unsigned |
| 6 | 2 | Frame length | Unsigned total frame size in bytes, including the prefix |
| 8 | 4 | Instrument ID | Unsigned and scoped to the exchange |
| 12 | 4 | Reserved | All zero |
| 16 | 8 | Exchange time | Unsigned UTC Unix epoch nanoseconds |
| 24 | 8 | Receive time | Unsigned UTC Unix epoch nanoseconds |
| 32 | 8 | Recording sequence | Unsigned |
| 40 | 8 | Source sequence | Unsigned. All zero if absent. A present sequence can be zero. |
| 48 | 8 | Price atoms | Signed and positive |
| 56 | 8 | Quantity atoms | Signed and positive for trades. Zero on a level update deletes the level. Negative values are invalid. |
| 64 | 8 | Trade ID | Unsigned. Present only in trade frames. |

Instrument metadata supplies the scales for price and quantity. A level update carries the side of the book and the replacement aggregate quantity at that price. A trade carries the aggressor side when the source provides one.

`chronos_protocol::encode` writes to a caller-owned buffer and returns the number of bytes written. `chronos_protocol::decode` accepts exactly one complete frame and rejects unsupported versions, inconsistent lengths, unknown tags, noncanonical metadata and invalid market values. Stream readers can inspect the first eight bytes for the version, kind and declared length before splitting the input into frames.

Find full byte vectors for a trade and a level deletion in [the wire format tests](../crates/chronos-protocol/tests/frames.rs). Those vectors are also decoded independently of the encoder.
