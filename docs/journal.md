# Segmented journal

## Writing and reading

Use `chronos_journal::JournalWriter::open` with an existing dedicated directory on a Linux filesystem and a positive event limit per segment. Use a directory with a durable parent entry before recording. The writer uses an exclusive advisory lock for its lifetime. `JournalReader::open` uses a shared lock, so multiple readers can stream a stable recording after the writer closes. Cooperating users leave the lock file in place and use the journal API for writes.

`append` accepts events in strictly increasing order by `(receive_time, recording_sequence)`. `append_batch` validates ordering for the whole slice before writing and groups up to 128 records per write within each segment. Both methods rotate before appending past the configured event limit. An I/O failure can leave a recoverable prefix of a batch, including complete records that were never acknowledged. Call `sync` to durably acknowledge preceding successful appends. Closing the writer alone provides no durable acknowledgment.

Rotation appends and synchronizes a seal before publishing the next segment. It writes the new header to `.chronos.pending`, synchronizes the file, renames it to its final name, and synchronizes the directory. A writer that encounters an append or synchronization I/O error must be reopened before resuming. [Linux file and directory synchronization](https://man7.org/linux/man-pages/man2/fsync.2.html).

The reader yields decoded events in recording order and stops at the first validation or I/O error. Read to exhaustion to verify the whole journal. The writer validates existing segments on open. Both paths check contiguous segment IDs, header and record checksums, canonical frames, ordering, and segment seals. They use bounded memory independent of journal size. Opening the writer scans every record.

## Indexed historical reads

`IndexedJournal::open` verifies the journal in one pass and builds a sparse in-memory index. Its stride records how many events separate checkpoints. The first event always has a checkpoint. Set a maximum number of entries and choose a larger stride if the index would exceed that limit. The index is rebuilt on open and uses the existing segment format.

`query` accepts standard Rust range bounds over `(Timestamp, RecordingSequence)` and streams matching events in recording order. The reader seeks to a checkpoint at or before the lower bound, then decodes forward until the upper bound. Use the recording sequence to include or exclude individual events that share a timestamp. The index and query iterators hold a shared journal lock, so every query uses the recording that was verified during index construction.

## Recovery

After a process interruption, the writer keeps valid complete records, including records that reached the filesystem before acknowledgment. It truncates and synchronizes a short final record in the last unsealed segment. `recovered_tail_bytes` reports the number of bytes removed. Recovery rejects corruption in a complete record or published header, an unsealed historical segment, or bytes after a valid seal. A new segment creation replaces any stale temporary segment, and readers ignore that temporary name.

Record checksums detect accidental corruption. Whole-record loss at the end of an unsealed segment and deletion of a contiguous suffix of segment files require external metadata to detect. The [reliability tests](reliability.md) cover a short batch write followed by process termination, with a synchronized prefix spanning two segments.

## Version 1 layout

Segment filenames use 20 zero-padded decimal digits followed by `.seg`, starting at zero. All integers in the file are little-endian. Each segment begins with a 24-byte header.

| Offset | Bytes | Field |
| ---: | ---: | --- |
| 0 | 8 | ASCII magic `CHRONOSJ` |
| 8 | 4 | Unsigned version, currently 1 |
| 12 | 8 | Unsigned segment ID matching the filename |
| 20 | 4 | CRC-32 (IEEE) of bytes 0–19 |

Every slot after the header is 80 bytes. Fixed widths allow the reader to distinguish a partial slot from a corrupt frame length.

| Offset | Bytes | Field |
| ---: | ---: | --- |
| 0 | 1 | Record type, 1 for an event and 2 for a seal |
| 1 | 3 | Zero reserved bytes |
| 4 | 72 | Event or seal payload |
| 76 | 4 | CRC-32 (IEEE) of bytes 0–75 |

An event payload contains one [canonical event frame](binary-format.md), followed by zero padding when the frame is shorter than 72 bytes. A seal payload starts with the unsigned 64-bit event count and fills the rest with zeros. A seal must be the final slot of a sealed segment. Every segment with a published successor must have a seal.
