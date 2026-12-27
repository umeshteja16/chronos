#![cfg(target_os = "linux")]

use std::{
    io,
    num::{NonZeroU64, NonZeroUsize},
};

use chronos_book::{BookStatus, PriceLadder, ReferenceBook, Snapshot, UpdateOutcome};
use chronos_core::{
    Event, EventHeader, EventKind, ExchangeId, InstrumentId, LevelUpdate, Price, Quantity,
    RecordingSequence, Side, SourceSequence, Timestamp, Trade, TradeId,
};
use chronos_journal::{IndexedJournal, JournalReader, JournalWriter};
use chronos_protocol::{MAX_FRAME_LEN, encode};
use chronos_replay::{PlaybackRate, Replay, ReplayError};

const EXCHANGE: ExchangeId = ExchangeId(7);
const INSTRUMENT: InstrumentId = InstrumentId(42);

fn level(side: Side, price: i64, quantity: i64) -> LevelUpdate {
    LevelUpdate::new(
        side,
        Price::from_atoms(price),
        Quantity::from_atoms(quantity),
    )
    .unwrap()
}

fn update(time: u64, sequence: u64, source: u64, level: LevelUpdate) -> Event {
    Event {
        header: EventHeader {
            exchange: EXCHANGE,
            instrument: INSTRUMENT,
            exchange_time: Timestamp(time / 2),
            receive_time: Timestamp(time),
            recording_sequence: RecordingSequence(sequence),
            source_sequence: Some(SourceSequence(source)),
        },
        kind: EventKind::LevelUpdate(level),
    }
}

fn rate(numerator: u64, denominator: u64) -> PlaybackRate {
    PlaybackRate::new(
        NonZeroU64::new(numerator).unwrap(),
        NonZeroU64::new(denominator).unwrap(),
    )
}

fn canonical(events: impl IntoIterator<Item = Event>) -> Vec<u8> {
    let mut output = Vec::new();
    let mut buffer = [0; MAX_FRAME_LEN];
    for event in events {
        let length = encode(&event, &mut buffer).unwrap();
        output.extend_from_slice(&buffer[..length]);
    }
    output
}

#[test]
fn replay_speeds_preserve_the_canonical_stream_and_final_book() {
    use Side::{Buy, Sell};
    let retained = level(Buy, 100, 5);
    let initial = [retained, level(Sell, 105, 7)];
    let snapshot = Snapshot {
        exchange: EXCHANGE,
        instrument: INSTRUMENT,
        sequence: SourceSequence(40),
        levels: &initial,
    };
    let trade = Trade::new(
        TradeId(21),
        Some(Buy),
        Price::from_atoms(105),
        Quantity::from_atoms(2),
    )
    .unwrap();
    let events = [
        update(100, 1, 41, level(Buy, 101, 3)),
        Event {
            kind: EventKind::Trade(trade),
            ..update(100, 2, 41, retained)
        },
        update(101, 3, 42, level(Sell, 105, 0)),
        update(102, 4, 43, level(Sell, 104, 8)),
        update(105, 5, 44, level(Buy, 100, 2)),
        update(105, 6, 44, level(Buy, 102, 99)),
        update(109, 7, 45, level(Buy, 99, 4)),
    ];

    let directory = tempfile::tempdir().unwrap();
    let mut journal = JournalWriter::open(directory.path(), NonZeroU64::new(2).unwrap()).unwrap();
    for event in &events {
        journal.append(event).unwrap();
    }
    journal.sync().unwrap();
    drop(journal);
    let index = IndexedJournal::open(
        directory.path(),
        NonZeroU64::new(3).unwrap(),
        NonZeroUsize::new(3).unwrap(),
    )
    .unwrap();

    let expected_bytes = canonical(events);
    let sequential = Replay::new(
        JournalReader::open(directory.path()).unwrap(),
        PlaybackRate::NORMAL,
    );
    assert_eq!(
        canonical(sequential.map(|item| item.unwrap().event)),
        expected_bytes
    );
    let capacity = NonZeroUsize::new(8).unwrap();
    for (rate, elapsed) in [
        (PlaybackRate::NORMAL, [0, 0, 1, 2, 5, 5, 9]),
        (rate(3, 2), [0, 0, 0, 1, 3, 3, 6]),
        (rate(1, 3), [0, 0, 3, 6, 15, 15, 27]),
    ] {
        let query = index.query(events[0].header.recording_key()..).unwrap();
        let replay = Replay::new(query, rate);
        let replayed = replay.collect::<Result<Vec<_>, _>>().unwrap();
        assert!(replayed.iter().map(|item| item.elapsed_ns).eq(elapsed));
        assert_eq!(
            canonical(replayed.iter().map(|item| item.event)),
            expected_bytes
        );

        let mut reference = ReferenceBook::new(EXCHANGE, INSTRUMENT, capacity);
        let mut ladder = PriceLadder::new(EXCHANGE, INSTRUMENT, capacity).unwrap();
        reference.install_snapshot(snapshot).unwrap();
        ladder.install_snapshot(snapshot).unwrap();
        let mut outcomes = Vec::new();
        for item in replayed {
            let outcome = reference.apply(&item.event).unwrap();
            assert_eq!(ladder.apply(&item.event).unwrap(), outcome);
            outcomes.push(outcome);
        }
        use UpdateOutcome::{Applied, IgnoredOldSequence, IgnoredTrade};
        assert_eq!(
            outcomes,
            [
                Applied,
                IgnoredTrade,
                Applied,
                Applied,
                Applied,
                IgnoredOldSequence,
                Applied
            ]
        );
        let status = BookStatus::Live {
            last_applied: SourceSequence(45),
        };
        assert_eq!(reference.status(), status);
        assert_eq!(ladder.status(), status);
        for (side, levels) in [
            (Buy, &[(101, 3), (100, 2), (99, 4)][..]),
            (Sell, &[(104, 8)]),
        ] {
            let atoms = |(price, quantity): (Price, Quantity)| (price.atoms(), quantity.atoms());
            assert!(reference.levels(side).map(atoms).eq(levels.iter().copied()));
            assert!(ladder.levels(side).map(atoms).eq(levels.iter().copied()));
        }
    }

    let query = index
        .query(events[3].header.recording_key()..=events[5].header.recording_key())
        .unwrap();
    let replay = Replay::new(query, PlaybackRate::NORMAL);
    assert!(replay.map(|item| item.unwrap().elapsed_ns).eq([0, 3, 3]));
}

#[test]
fn replay_handles_empty_input_and_full_width_virtual_time() {
    assert!(
        Replay::new(std::iter::empty(), PlaybackRate::NORMAL)
            .next()
            .is_none()
    );
    let bid = level(Side::Buy, 100, 5);
    let events = [Ok(update(0, 1, 1, bid)), Ok(update(u64::MAX, 2, 2, bid))];
    let replay = Replay::new(events.into_iter(), rate(1, u64::MAX));
    assert!(
        replay
            .map(|item| item.unwrap().elapsed_ns)
            .eq([0, u128::from(u64::MAX).pow(2)])
    );
}

#[test]
fn replay_stops_on_read_errors_and_nonincreasing_recording_keys() {
    let bid = level(Side::Buy, 100, 5);
    let first = update(5, 3, 1, bid);
    let later = update(6, 4, 2, bid);
    let mut unreadable = Replay::new(
        [
            Ok(first),
            Err(io::Error::new(io::ErrorKind::InvalidData, "bad frame")),
            Ok(later),
        ]
        .into_iter(),
        PlaybackRate::NORMAL,
    );
    assert!(unreadable.next().unwrap().is_ok());
    assert!(
        matches!(unreadable.next(), Some(Err(ReplayError::Read(error))) if error.kind() == io::ErrorKind::InvalidData)
    );
    assert!(unreadable.next().is_none());

    for old in [first, update(5, 2, 2, bid), update(4, 4, 2, bid)] {
        let mut replay = Replay::new(
            [Ok(first), Ok(old), Ok(later)].into_iter(),
            PlaybackRate::NORMAL,
        );
        assert!(replay.next().unwrap().is_ok());
        assert!(matches!(
            replay.next(),
            Some(Err(ReplayError::RecordingOrder { .. }))
        ));
        assert!(replay.next().is_none());
    }
}
