# L2 order book

`chronos_book::ReferenceBook` tracks aggregate bid and ask quantities for one exchange and instrument. It uses one ordered map per side with an explicit maximum depth. Bids are read highest first and asks lowest first. A zero update quantity deletes its price level. A positive quantity replaces the previous value.

Install a full snapshot at an inclusive source sequence before applying updates. Each side and price can occur once in the snapshot, and quantities must be positive. Invalid or oversized snapshots leave existing state intact. A valid snapshot at or after the last applied sequence replaces both sides and makes the book live.

Apply normalized level updates with one consecutive source sequence per update. Trades for the instrument leave depth and its source sequence unchanged. Updates at or below the last applied sequence are ignored. A gap, a missing sequence, or an update that would exceed capacity makes the book stale. Reads still return the last applied depth, so consumers must check `status()` before publishing live quotes. A new snapshot is required to resume.

Both books apply individual updates and expose the received depth even when it temporarily crosses. The reference book also accepts a range of exchange IDs and a batch of absolute level replacements via `apply_range`. A range that ends at or below the last applied ID is ignored. A newer range must cover the next expected ID. The last replacement at each price wins. Capacity is checked on both sides before publishing any change. A reversed range, a gap or a capacity failure makes the book stale and preserves the last applied depth.

## Cache-aware price ladder

`chronos_book::PriceLadder` uses a contiguous, price-sorted buffer per side. Best bid and ask read an endpoint in constant time, and price lookup and quantity replacement use binary search. Inserting or deleting a level can shift up to the full side, so its cost grows with depth and depends on where the price falls.

The constructor reserves two buffers for live depth and two for snapshot validation, each with the configured depth limit. It returns a reservation error if it cannot prepare that storage. Updates and snapshots reuse the buffers. A successful snapshot swaps both sides into place. Snapshot loading inserts levels in input order to preserve validation error order, so unsorted snapshots can take quadratic time in the number of levels.

The ladder accepts the same price domain, snapshot format and events as the reference book. Differential tests compare their results, states and depth across generated streams. The layout is designed for locality in bounded books. Its latency and throughput are pending measurement.
