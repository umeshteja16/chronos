use std::num::NonZeroUsize;

use chronos_book::{BookError, BookStatus, ReferenceBook, Snapshot, UpdateOutcome};
use chronos_core::{
    Event, EventHeader, EventKind, ExchangeId, InstrumentId, LevelUpdate, Price, Quantity,
    RecordingSequence, Side, SourceSequence, Timestamp, Trade, TradeId,
};

const EXCHANGE: ExchangeId = ExchangeId(1);
const INSTRUMENT: InstrumentId = InstrumentId(2);

fn book(capacity: usize) -> ReferenceBook {
    ReferenceBook::new(EXCHANGE, INSTRUMENT, NonZeroUsize::new(capacity).unwrap())
}

fn level(side: Side, price: i64, quantity: i64) -> LevelUpdate {
    LevelUpdate::new(
        side,
        Price::from_atoms(price),
        Quantity::from_atoms(quantity),
    )
    .unwrap()
}

fn snapshot(sequence: u64, levels: &[LevelUpdate]) -> Snapshot<'_> {
    Snapshot {
        exchange: EXCHANGE,
        instrument: INSTRUMENT,
        sequence: SourceSequence(sequence),
        levels,
    }
}

fn update(sequence: u64, level: LevelUpdate) -> Event {
    Event {
        header: EventHeader {
            exchange: EXCHANGE,
            instrument: INSTRUMENT,
            exchange_time: Timestamp(100),
            receive_time: Timestamp(110),
            source_sequence: Some(SourceSequence(sequence)),
            recording_sequence: RecordingSequence(1),
        },
        kind: EventKind::LevelUpdate(level),
    }
}

fn quote(price: i64, quantity: i64) -> (Price, Quantity) {
    (Price::from_atoms(price), Quantity::from_atoms(quantity))
}

#[test]
fn snapshots_replace_depth_and_levels_are_sorted_best_first() {
    let mut book = book(3);
    let levels = [
        level(Side::Buy, 98, 5),
        level(Side::Sell, 103, 7),
        level(Side::Buy, 99, 6),
        level(Side::Sell, 102, 8),
    ];
    book.install_snapshot(snapshot(10, &levels)).unwrap();
    assert_eq!(book.best_bid(), Some(quote(99, 6)));
    assert_eq!(book.best_ask(), Some(quote(102, 8)));
    assert!(book.levels(Side::Buy).eq([quote(99, 6), quote(98, 5)]));
    assert!(book.levels(Side::Sell).eq([quote(102, 8), quote(103, 7)]));

    book.install_snapshot(snapshot(11, &[])).unwrap();
    assert_eq!(book.best_bid(), None);
    assert_eq!(book.best_ask(), None);
}

#[test]
fn updates_replace_and_delete_levels_and_ignore_old_sequences() {
    let mut book = book(2);
    assert_eq!(book.status(), BookStatus::AwaitingSnapshot);
    let bid = level(Side::Buy, 99, 5);
    assert_eq!(
        book.apply(&update(11, bid)),
        Err(BookError::SnapshotRequired)
    );
    book.install_snapshot(snapshot(10, &[level(Side::Buy, 98, 3), bid]))
        .unwrap();
    assert_eq!(
        book.apply(&update(11, level(Side::Buy, 99, 6))),
        Ok(UpdateOutcome::Applied)
    );
    assert_eq!(
        book.quantity_at(Side::Buy, Price::from_atoms(99)),
        Some(Quantity::from_atoms(6))
    );
    assert_eq!(
        book.apply(&update(11, bid)),
        Ok(UpdateOutcome::IgnoredOldSequence)
    );
    assert_eq!(
        book.apply(&update(12, level(Side::Buy, 99, 0))),
        Ok(UpdateOutcome::Applied)
    );
    assert_eq!(book.best_bid(), Some(quote(98, 3)));
    assert_eq!(
        book.apply(&update(13, level(Side::Buy, 99, 0))),
        Ok(UpdateOutcome::Applied)
    );
    assert_eq!(
        book.status(),
        BookStatus::Live {
            last_applied: SourceSequence(13)
        }
    );
}

#[test]
fn gaps_and_missing_sequences_require_a_new_snapshot() {
    let mut book = book(2);
    book.install_snapshot(snapshot(10, &[level(Side::Buy, 99, 5)]))
        .unwrap();
    let change = level(Side::Buy, 100, 6);
    assert_eq!(
        book.apply(&update(12, change)),
        Err(BookError::SequenceGap {
            expected: SourceSequence(11),
            received: SourceSequence(12)
        })
    );
    assert_eq!(
        book.status(),
        BookStatus::Stale {
            last_applied: SourceSequence(10)
        }
    );
    assert_eq!(book.best_bid(), Some(quote(99, 5)));
    assert_eq!(
        book.apply(&update(11, change)),
        Err(BookError::SnapshotRequired)
    );
    book.install_snapshot(snapshot(12, &[change])).unwrap();
    let mut missing = update(13, change);
    missing.header.source_sequence = None;
    assert_eq!(book.apply(&missing), Err(BookError::MissingSequence));
    assert_eq!(
        book.status(),
        BookStatus::Stale {
            last_applied: SourceSequence(12)
        }
    );
    assert_eq!(book.best_bid(), Some(quote(100, 6)));
}

#[test]
fn invalid_snapshots_and_capacity_errors_preserve_last_applied_depth() {
    let mut book = book(1);
    let bid = level(Side::Buy, 99, 5);
    let ask = level(Side::Sell, 102, 7);
    book.install_snapshot(snapshot(10, &[bid, ask])).unwrap();
    assert_eq!(
        book.install_snapshot(snapshot(11, &[bid, bid])),
        Err(BookError::DuplicateSnapshotLevel {
            side: Side::Buy,
            price: bid.price()
        })
    );
    assert_eq!(
        book.install_snapshot(snapshot(11, &[level(Side::Sell, 102, 0)])),
        Err(BookError::ZeroSnapshotQuantity {
            side: Side::Sell,
            price: ask.price()
        })
    );
    assert_eq!(
        book.install_snapshot(snapshot(9, &[])),
        Err(BookError::OldSnapshot {
            last_applied: SourceSequence(10),
            received: SourceSequence(9)
        })
    );
    let extra = level(Side::Buy, 100, 6);
    assert_eq!(
        book.install_snapshot(snapshot(11, &[bid, extra])),
        Err(BookError::CapacityExceeded(Side::Buy))
    );
    assert_eq!(
        book.status(),
        BookStatus::Live {
            last_applied: SourceSequence(10)
        }
    );
    assert_eq!(
        book.apply(&update(11, extra)),
        Err(BookError::CapacityExceeded(Side::Buy))
    );
    assert_eq!(
        book.status(),
        BookStatus::Stale {
            last_applied: SourceSequence(10)
        }
    );
    assert_eq!(book.best_bid(), Some(quote(99, 5)));
    assert_eq!(book.best_ask(), Some(quote(102, 7)));
}

#[test]
fn instrument_mismatches_and_trades_do_not_advance_the_book() {
    let mut book = book(1);
    let bid = level(Side::Buy, 99, 5);
    assert_eq!(
        book.install_snapshot(Snapshot {
            exchange: ExchangeId(3),
            ..snapshot(10, &[bid])
        }),
        Err(BookError::WrongInstrument)
    );
    book.install_snapshot(snapshot(10, &[bid])).unwrap();
    let mut event = update(11, bid);
    event.header.instrument = InstrumentId(3);
    assert_eq!(book.apply(&event), Err(BookError::WrongInstrument));
    event.header.instrument = INSTRUMENT;
    event.kind =
        EventKind::Trade(Trade::new(TradeId(1), None, bid.price(), bid.quantity()).unwrap());
    assert_eq!(book.apply(&event), Ok(UpdateOutcome::IgnoredTrade));
    assert_eq!(
        book.status(),
        BookStatus::Live {
            last_applied: SourceSequence(10)
        }
    );
}

#[test]
fn maximum_sequence_does_not_wrap() {
    let mut book = book(1);
    let bid = level(Side::Buy, 99, 5);
    book.install_snapshot(snapshot(u64::MAX - 1, &[])).unwrap();
    assert_eq!(
        book.apply(&update(u64::MAX, bid)),
        Ok(UpdateOutcome::Applied)
    );
    assert_eq!(
        book.apply(&update(0, bid)),
        Ok(UpdateOutcome::IgnoredOldSequence)
    );
    assert_eq!(
        book.status(),
        BookStatus::Live {
            last_applied: SourceSequence(u64::MAX)
        }
    );
}

#[test]
fn ranged_updates_are_atomic_and_accept_overlap() {
    let mut book = book(1);
    let bid = level(Side::Buy, 99, 5);
    let ask = level(Side::Sell, 102, 7);
    book.install_snapshot(snapshot(10, &[bid, ask])).unwrap();
    let updates = [
        level(Side::Buy, 100, 6),
        level(Side::Buy, 100, 8),
        level(Side::Buy, 99, 0),
    ];
    assert_eq!(
        book.apply_range(
            EXCHANGE,
            INSTRUMENT,
            SourceSequence(9),
            SourceSequence(12),
            &updates
        ),
        Ok(UpdateOutcome::Applied)
    );
    assert_eq!(book.best_bid(), Some(quote(100, 8)));
    assert_eq!(
        book.apply_range(
            EXCHANGE,
            INSTRUMENT,
            SourceSequence(12),
            SourceSequence(12),
            &[bid]
        ),
        Ok(UpdateOutcome::IgnoredOldSequence)
    );
    assert_eq!(
        book.apply_range(
            EXCHANGE,
            INSTRUMENT,
            SourceSequence(13),
            SourceSequence(15),
            &[level(Side::Buy, 100, 0), level(Side::Sell, 103, 2)]
        ),
        Err(BookError::CapacityExceeded(Side::Sell))
    );
    assert_eq!(book.best_bid(), Some(quote(100, 8)));
    assert_eq!(book.best_ask(), Some(quote(102, 7)));
    assert_eq!(
        book.status(),
        BookStatus::Stale {
            last_applied: SourceSequence(12)
        }
    );
    assert_eq!(
        book.apply_range(
            EXCHANGE,
            INSTRUMENT,
            SourceSequence(13),
            SourceSequence(13),
            &[]
        ),
        Err(BookError::SnapshotRequired)
    );
}
