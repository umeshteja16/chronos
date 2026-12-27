use std::{cmp::Reverse, num::NonZeroUsize};

use chronos_book::{BookError, BookStatus, ReferenceBook, Snapshot, UpdateOutcome};
use chronos_core::{
    Event, EventHeader, EventKind, ExchangeId, InstrumentId, LevelUpdate, Price, Quantity,
    RecordingSequence, Side, SourceSequence, Timestamp,
};
use proptest::{prelude::*, test_runner::TestCaseResult};

const EXCHANGE: ExchangeId = ExchangeId(1);
const INSTRUMENT: InstrumentId = InstrumentId(2);
const PRICES: [i64; 6] = [1, 98, 99, 100, 101, i64::MAX];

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

fn update(sequence: Option<u64>, level: LevelUpdate) -> Event {
    Event {
        header: EventHeader {
            exchange: EXCHANGE,
            instrument: INSTRUMENT,
            exchange_time: Timestamp(100),
            receive_time: Timestamp(110),
            source_sequence: sequence.map(SourceSequence),
            recording_sequence: RecordingSequence(1),
        },
        kind: EventKind::LevelUpdate(level),
    }
}

fn changes() -> impl Strategy<Value = LevelUpdate> {
    (
        prop_oneof![Just(Side::Buy), Just(Side::Sell)],
        proptest::sample::select(PRICES.to_vec()),
        prop_oneof![3 => Just(0), 5 => 1..100_i64, 1 => Just(i64::MAX)],
    )
        .prop_map(|(side, price, quantity)| level(side, price, quantity))
}

fn snapshot_levels(capacity: usize, sizes: [[i64; PRICES.len()]; 2]) -> Vec<LevelUpdate> {
    [Side::Buy, Side::Sell]
        .into_iter()
        .zip(sizes)
        .flat_map(|(side, quantities)| {
            PRICES
                .into_iter()
                .zip(quantities)
                .filter(|&(_, quantity)| quantity > 0)
                .take(capacity)
                .map(move |(price, quantity)| level(side, price, quantity))
        })
        .collect()
}

// Keep the oracle in arrival order and sort only when comparing observable depth.
fn compare_depth(book: &ReferenceBook, expected: &[LevelUpdate]) -> TestCaseResult {
    for side in [Side::Buy, Side::Sell] {
        let mut levels: Vec<_> = expected
            .iter()
            .filter(|level| level.side == side)
            .map(|level| (level.price(), level.quantity()))
            .collect();
        match side {
            Side::Buy => levels.sort_unstable_by_key(|&(price, _)| Reverse(price)),
            Side::Sell => levels.sort_unstable_by_key(|&(price, _)| price),
        }
        let actual = book.levels(side).collect::<Vec<_>>();
        prop_assert_eq!(&actual, &levels);
        let best = match side {
            Side::Buy => book.best_bid(),
            Side::Sell => book.best_ask(),
        };
        prop_assert_eq!(best, levels.first().copied());
        for price in PRICES.map(Price::from_atoms) {
            let quantity = levels
                .iter()
                .find(|&&(key, _)| key == price)
                .map(|&(_, size)| size);
            prop_assert_eq!(book.quantity_at(side, price), quantity);
        }
    }
    Ok(())
}

proptest! {
    #[test]
    fn generated_updates_match_vector_model(
        capacity in 1..=PRICES.len(),
        batches in prop::collection::vec(
            (
                prop::array::uniform2(prop::array::uniform6(0..4_i64)),
                prop::collection::vec(changes(), 1..64),
            ),
            1..6,
        ),
    ) {
        let mut book = ReferenceBook::new(EXCHANGE, INSTRUMENT, NonZeroUsize::new(capacity).unwrap());
        let mut sequence = 0;
        for (sizes, updates) in batches {
            sequence += 1;
            let mut expected = snapshot_levels(capacity, sizes);
            prop_assert_eq!(book.install_snapshot(snapshot(sequence, &expected)), Ok(()));
            prop_assert_eq!(book.status(), BookStatus::Live { last_applied: SourceSequence(sequence) });
            compare_depth(&book, &expected)?;

            let mut last_applied = sequence;
            let mut stale = false;
            for change in updates {
                sequence += 1;
                let present = expected
                    .iter()
                    .any(|level| level.side == change.side && level.price() == change.price());
                let side_depth = expected.iter().filter(|level| level.side == change.side).count();
                let adds_level = change.quantity().atoms() > 0 && !present;
                let outcome = if stale {
                    Err(BookError::SnapshotRequired)
                } else if adds_level && side_depth == capacity {
                    stale = true;
                    Err(BookError::CapacityExceeded(change.side))
                } else {
                    expected.retain(|level| level.side != change.side || level.price() != change.price());
                    if change.quantity().atoms() > 0 {
                        expected.push(change);
                    }
                    last_applied = sequence;
                    Ok(UpdateOutcome::Applied)
                };
                let last_applied_sequence = SourceSequence(last_applied);
                let status = if stale {
                    BookStatus::Stale { last_applied: last_applied_sequence }
                } else {
                    BookStatus::Live { last_applied: last_applied_sequence }
                };
                prop_assert_eq!(book.apply(&update(Some(sequence), change)), outcome);
                prop_assert_eq!(book.status(), status);
                compare_depth(&book, &expected)?;
            }
        }
    }

    #[test]
    fn sequence_faults_preserve_depth_until_snapshot_recovery(
        start in 1..u64::MAX - 2,
        capacity in 1..=PRICES.len(),
        sizes in prop::array::uniform2(prop::array::uniform6(0..4_i64)),
        change in changes(),
        gap in any::<bool>(),
    ) {
        let mut book = ReferenceBook::new(EXCHANGE, INSTRUMENT, NonZeroUsize::new(capacity).unwrap());
        let original = snapshot_levels(capacity, sizes);
        prop_assert_eq!(book.install_snapshot(snapshot(start, &original)), Ok(()));

        for old in [start - 1, start] {
            prop_assert_eq!(book.apply(&update(Some(old), change)), Ok(UpdateOutcome::IgnoredOldSequence));
            prop_assert_eq!(book.status(), BookStatus::Live { last_applied: SourceSequence(start) });
            compare_depth(&book, &original)?;
        }

        let (received, fault) = if gap {
            (Some(start + 2), BookError::SequenceGap {
                expected: SourceSequence(start + 1),
                received: SourceSequence(start + 2),
            })
        } else {
            (None, BookError::MissingSequence)
        };
        prop_assert_eq!(book.apply(&update(received, change)), Err(fault));
        let stale = BookStatus::Stale { last_applied: SourceSequence(start) };
        prop_assert_eq!(book.status(), stale);
        compare_depth(&book, &original)?;

        let rollback = book.install_snapshot(snapshot(start - 1, &[]));
        prop_assert_eq!(rollback, Err(BookError::OldSnapshot {
            last_applied: SourceSequence(start),
            received: SourceSequence(start - 1),
        }));
        prop_assert_eq!(book.apply(&update(Some(start + 1), change)), Err(BookError::SnapshotRequired));
        prop_assert_eq!(book.status(), stale);
        compare_depth(&book, &original)?;

        let recovery = received.unwrap_or(start);
        prop_assert_eq!(book.install_snapshot(snapshot(recovery, &[])), Ok(()));
        compare_depth(&book, &[])?;
        prop_assert_eq!(book.apply(&update(Some(recovery + 1), change)), Ok(UpdateOutcome::Applied));
        prop_assert_eq!(book.status(), BookStatus::Live { last_applied: SourceSequence(recovery + 1) });
        let recovered = if change.quantity().atoms() == 0 { &[][..] } else { std::slice::from_ref(&change) };
        compare_depth(&book, recovered)?;
    }
}
