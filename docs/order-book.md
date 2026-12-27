# Reference L2 order book

`chronos_book::ReferenceBook` tracks aggregate bid and ask quantities for one exchange and instrument. It uses one ordered map per side with an explicit maximum depth. Bids are read highest first and asks lowest first. A zero update quantity deletes its price level. A positive quantity replaces the previous value.

Install a full snapshot at an inclusive source sequence before applying updates. Each side and price can occur once in the snapshot, and quantities must be positive. Invalid or oversized snapshots leave existing state intact. A valid snapshot at or after the last applied sequence replaces both sides and makes the book live.

Apply normalized level updates with one consecutive source sequence per update. Trades for the instrument leave depth and its source sequence unchanged. Updates at or below the last applied sequence are ignored. A gap, a missing sequence, or an update that would exceed capacity makes the book stale. Reads still return the last applied depth, so consumers must check `status()` before publishing live quotes. A new snapshot is required to resume.

The source adapter will need to normalize feeds that publish ranges, multiple price changes under one sequence, or sequence numbers shared across instruments. The reference book applies individual updates and exposes the received depth even when it temporarily crosses.
