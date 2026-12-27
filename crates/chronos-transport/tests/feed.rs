use std::num::{NonZeroU32, NonZeroU64};

use chronos_core::{EventKind, ExchangeId, InstrumentId, Side, SourceSequence, Timestamp};
use chronos_transport::{
    FeedConfig, FeedConfigError, FeedSimulator, SequenceStatus, SequenceTracker,
};

fn config() -> FeedConfig {
    FeedConfig {
        seed: 42,
        exchange: ExchangeId(7),
        instrument: InstrumentId(42),
        start_time: Timestamp(100),
        burst_count: 3,
        events_per_burst: NonZeroU32::new(6).unwrap(),
        burst_interval_ns: NonZeroU64::new(50).unwrap(),
        loss_basis_points: 4_000,
    }
}

#[test]
fn seed_reproduces_event_values_loss_and_burst_schedule() {
    let events: Vec<_> = FeedSimulator::new(config()).unwrap().collect();
    assert!(
        FeedSimulator::new(config())
            .unwrap()
            .eq(events.iter().copied())
    );
    let other_seed = FeedConfig {
        seed: 43,
        ..config()
    };
    assert!(
        !FeedSimulator::new(other_seed)
            .unwrap()
            .eq(events.iter().copied())
    );

    let expected = [
        (1, 100, Side::Sell, 10016, 80),
        (4, 100, Side::Buy, 10076, 58),
        (6, 100, Side::Sell, 10051, 92),
        (7, 150, Side::Buy, 10041, 8),
        (8, 150, Side::Sell, 10037, 13),
        (10, 150, Side::Sell, 10049, 52),
        (11, 150, Side::Buy, 10028, 33),
        (12, 150, Side::Buy, 10006, 47),
        (15, 200, Side::Sell, 10039, 93),
        (16, 200, Side::Buy, 10010, 80),
    ];
    assert_eq!(events.len(), expected.len());
    for (index, (event, (sequence, time, side, price, quantity))) in
        events.into_iter().zip(expected).enumerate()
    {
        assert_eq!(event.header.exchange, config().exchange);
        assert_eq!(event.header.instrument, config().instrument);
        assert_eq!(event.header.source_sequence, Some(SourceSequence(sequence)));
        assert_eq!(event.header.recording_sequence.0, index as u64 + 1);
        assert_eq!(event.header.receive_time, Timestamp(time));
        assert_eq!(event.header.exchange_time, Timestamp(time));
        let EventKind::LevelUpdate(level) = event.kind else {
            panic!("expected a synthetic level update");
        };
        assert_eq!(
            (level.side, level.price().atoms(), level.quantity().atoms()),
            (side, price, quantity)
        );
    }
}

#[test]
fn zero_loss_keeps_every_event_and_complete_loss_yields_none() {
    let no_loss = FeedConfig {
        loss_basis_points: 0,
        ..config()
    };
    let sequences = FeedSimulator::new(no_loss)
        .unwrap()
        .map(|event| event.header.source_sequence.unwrap().0);
    assert!(sequences.eq(1..=18));

    for empty in [
        FeedConfig {
            loss_basis_points: 10_000,
            ..config()
        },
        FeedConfig {
            burst_count: 0,
            ..config()
        },
    ] {
        assert_eq!(FeedSimulator::new(empty).unwrap().next(), None);
    }
}

#[test]
fn validates_loss_and_timestamp_range() {
    let invalid_loss = FeedConfig {
        loss_basis_points: 10_001,
        ..config()
    };
    assert_eq!(
        FeedSimulator::new(invalid_loss).unwrap_err(),
        FeedConfigError::InvalidLossRate
    );

    let last_timestamp = FeedConfig {
        start_time: Timestamp(u64::MAX - 100),
        ..config()
    };
    assert_eq!(
        FeedSimulator::new(last_timestamp)
            .unwrap()
            .last()
            .unwrap()
            .header
            .receive_time,
        Timestamp(u64::MAX)
    );
    for overflow in [
        FeedConfig {
            start_time: Timestamp(u64::MAX - 99),
            ..config()
        },
        FeedConfig {
            burst_interval_ns: NonZeroU64::new(u64::MAX).unwrap(),
            ..config()
        },
    ] {
        assert_eq!(
            FeedSimulator::new(overflow).unwrap_err(),
            FeedConfigError::TimestampOverflow
        );
    }
}

#[test]
fn tracks_duplicates_gaps_and_late_arrivals_without_advancing_on_old_messages() {
    use SequenceStatus::*;

    let mut tracker = SequenceTracker::default();
    assert_eq!(tracker.observe(None), Unsequenced);
    for (sequence, status) in [
        (10, First),
        (10, Duplicate),
        (11, InOrder),
        (14, Gap { missing: 2 }),
        (12, OutOfOrder),
        (12, Duplicate),
        (11, Duplicate),
        (15, InOrder),
    ] {
        assert_eq!(tracker.observe(Some(SourceSequence(sequence))), status);
    }
}

#[test]
fn bounds_history_and_handles_full_width_sequence_jumps() {
    use SequenceStatus::*;

    let mut tracker = SequenceTracker::default();
    for (sequence, status) in [
        (0, First),
        (63, Gap { missing: 62 }),
        (0, Duplicate),
        (64, InOrder),
        (0, OutsideWindow),
        (1, OutOfOrder),
        (1, Duplicate),
        (
            u64::MAX,
            Gap {
                missing: u64::MAX - 65,
            },
        ),
        (64, OutsideWindow),
        (u64::MAX - 63, OutOfOrder),
        (u64::MAX, Duplicate),
    ] {
        assert_eq!(tracker.observe(Some(SourceSequence(sequence))), status);
    }
}

#[cfg(target_os = "linux")]
#[test]
fn seeded_bursts_cross_udp_and_report_source_gaps_across_batches() {
    use std::net::UdpSocket;

    use chronos_protocol::{MAX_FRAME_LEN, encode};
    use chronos_transport::UdpReceiver;

    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
    sender.connect(socket.local_addr().unwrap()).unwrap();
    let mut receiver = UdpReceiver::new(socket, 2).unwrap();
    let mut tracker = SequenceTracker::default();
    let mut statuses = Vec::new();
    let mut events = FeedSimulator::new(config()).unwrap().peekable();
    let mut frame = [0; MAX_FRAME_LEN];

    for (timestamp, batch_lengths) in [(100, &[2, 1][..]), (150, &[2, 2, 1]), (200, &[2])] {
        let mut sent = Vec::new();
        while events
            .peek()
            .is_some_and(|event| event.header.receive_time == Timestamp(timestamp))
        {
            let event = events.next().unwrap();
            let length = encode(&event, &mut frame).unwrap();
            assert_eq!(sender.send(&frame[..length]).unwrap(), length);
            sent.push(event);
        }

        let mut received = Vec::new();
        for &batch_length in batch_lengths {
            let batch = receiver.receive().unwrap();
            assert_eq!(batch.len(), batch_length);
            for event in batch {
                let event = event.unwrap();
                statuses.push(tracker.observe(event.header.source_sequence));
                received.push(event);
            }
        }
        assert_eq!(received, sent);
        assert_eq!(receiver.receive().unwrap().len(), 0);
    }
    assert_eq!(events.next(), None);
    use SequenceStatus::{First, Gap, InOrder};
    assert_eq!(
        statuses,
        [
            First,
            Gap { missing: 2 },
            Gap { missing: 1 },
            InOrder,
            InOrder,
            Gap { missing: 1 },
            InOrder,
            InOrder,
            Gap { missing: 2 },
            InOrder,
        ]
    );
}
