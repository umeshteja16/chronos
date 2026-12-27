#![cfg(target_os = "linux")]

use std::{
    fs,
    num::{NonZeroU32, NonZeroU64, NonZeroUsize},
    sync::mpsc,
    thread,
};

use chronos_book::{BookStatus, PriceLadder, ReferenceBook, Snapshot, UpdateOutcome};
use chronos_core::{ExchangeId, InstrumentId, PipelineConfig, Side, SourceSequence, Timestamp};
use chronos_journal::{IndexedJournal, JournalWriter};
use chronos_protocol::{LEVEL_FRAME_LEN, decode, encode};
use chronos_queue::{PopError, PushError, channel};
use chronos_replay::{PlaybackRate, Replay};
use chronos_transport::{FeedConfig, FeedSimulator};

const EVENTS_PER_BATCH: usize = 128;
const QUEUE_SLOTS: usize = 2;
const POOL_SIZE: usize = QUEUE_SLOTS + 2;
const SEGMENT_EVENTS: u64 = 8_191;
const SEED: u64 = 20261227;

#[test]
fn backpressured_pipeline_drains_and_replays_in_order() {
    exercise_pipeline(SEED, 1_024);
}

#[test]
#[ignore = "extended segmented-journal stress run"]
fn sustained_backpressure_across_many_rotations() {
    for seed in [SEED, SEED + 1] {
        exercise_pipeline(seed, 32_768);
    }
}

fn exercise_pipeline(seed: u64, bursts: u32) {
    let feed_config = FeedConfig {
        seed,
        exchange: ExchangeId(1),
        instrument: InstrumentId(1),
        start_time: Timestamp(1),
        burst_count: bursts,
        events_per_burst: NonZeroU32::new(EVENTS_PER_BATCH as u32).unwrap(),
        burst_interval_ns: NonZeroU64::new(2_000_000).unwrap(),
        loss_basis_points: 0,
    };
    let snapshot = Snapshot {
        exchange: feed_config.exchange,
        instrument: feed_config.instrument,
        sequence: SourceSequence(0),
        levels: &[],
    };
    let depth = NonZeroUsize::new(128).unwrap();
    let mut ladder = PriceLadder::new(snapshot.exchange, snapshot.instrument, depth).unwrap();
    ladder.install_snapshot(snapshot).unwrap();

    let directory = tempfile::tempdir().unwrap();
    let mut journal =
        JournalWriter::open(directory.path(), NonZeroU64::new(SEGMENT_EVENTS).unwrap()).unwrap();
    let (mut producer, consumer) = channel(PipelineConfig::new(QUEUE_SLOTS, 1).unwrap()).unwrap();
    let (mut release, mut reuse) = channel(PipelineConfig::new(POOL_SIZE, 1).unwrap()).unwrap();
    for _ in 0..POOL_SIZE {
        release
            .try_push(Vec::with_capacity(EVENTS_PER_BATCH))
            .unwrap();
    }
    let (full, wait_for_full) = mpsc::channel();
    let (received, blocked) = thread::scope(|scope| {
        let mut consumer = consumer;
        let mut release = release;
        let sender = scope.spawn(move || {
            let mut feed = FeedSimulator::new(feed_config).unwrap();
            let mut first_full = Some(full);
            let mut blocked = 0;
            for _ in 0..bursts {
                let mut frames = loop {
                    match reuse.try_pop() {
                        Ok(frames) => break frames,
                        Err(PopError::Empty) => thread::yield_now(),
                        Err(PopError::Closed) => panic!("buffer pool closed early"),
                    }
                };
                for event in feed.by_ref().take(EVENTS_PER_BATCH) {
                    let mut frame = [0; LEVEL_FRAME_LEN];
                    encode(&event, &mut frame).unwrap();
                    frames.push(frame);
                }
                assert_eq!(frames.len(), EVENTS_PER_BATCH);
                let mut delayed = false;
                loop {
                    match producer.try_push(frames) {
                        Ok(()) => break,
                        Err(PushError::Full(retry)) => {
                            if let Some(full) = first_full.take() {
                                assert_eq!(producer.queued_len(), QUEUE_SLOTS);
                                full.send(()).unwrap();
                            }
                            delayed = true;
                            frames = retry;
                            thread::yield_now();
                        }
                        Err(PushError::Closed(_)) => panic!("consumer closed early"),
                    }
                }
                blocked += u64::from(delayed);
                assert!(producer.queued_len() <= QUEUE_SLOTS);
            }
            assert!(feed.next().is_none());
            blocked
        });

        // Hold the consumer until the producer gets a real Full result.
        wait_for_full.recv().unwrap();
        let mut decoded = Vec::with_capacity(EVENTS_PER_BATCH);
        let mut received = 0;
        loop {
            match consumer.try_pop() {
                Ok(mut frames) => {
                    for frame in &frames {
                        let event = decode(frame).unwrap();
                        assert_eq!(ladder.apply(&event).unwrap(), UpdateOutcome::Applied);
                        decoded.push(event);
                    }
                    journal.append_batch(&decoded).unwrap();
                    received += decoded.len() as u64;
                    decoded.clear();
                    frames.clear();
                    if let Err(PushError::Full(_)) = release.try_push(frames) {
                        panic!("buffer pool exceeded its capacity");
                    }
                }
                Err(PopError::Empty) => thread::yield_now(),
                Err(PopError::Closed) => break,
            }
        }
        (received, sender.join().unwrap())
    });
    assert!(blocked > 0);
    assert_eq!(received, u64::from(bursts) * EVENTS_PER_BATCH as u64);
    journal.sync().unwrap();
    drop(journal);

    let segments = fs::read_dir(directory.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "seg"))
        .count();
    assert_eq!(segments as u64, received.div_ceil(SEGMENT_EVENTS));

    let index = IndexedJournal::open(
        directory.path(),
        NonZeroU64::new(4_093).unwrap(),
        NonZeroUsize::new(2_048).unwrap(),
    )
    .unwrap();
    let rate = PlaybackRate::new(NonZeroU64::new(3).unwrap(), NonZeroU64::new(2).unwrap());
    let mut replay = Replay::new(index.query(..).unwrap(), rate);
    let mut reference = ReferenceBook::new(snapshot.exchange, snapshot.instrument, depth);
    reference.install_snapshot(snapshot).unwrap();
    for expected in FeedSimulator::new(feed_config).unwrap() {
        let item = replay.next().expect("missing replay event").unwrap();
        assert_eq!(item.event, expected);
        assert_eq!(
            item.elapsed_ns,
            u128::from(expected.header.receive_time.0 - feed_config.start_time.0) * 2 / 3
        );
        assert_eq!(
            reference.apply(&item.event).unwrap(),
            UpdateOutcome::Applied
        );
    }
    assert!(replay.next().is_none());
    assert_eq!(
        ladder.status(),
        BookStatus::Live {
            last_applied: SourceSequence(received)
        }
    );
    assert_eq!(ladder.status(), reference.status());
    for side in [Side::Buy, Side::Sell] {
        assert!(ladder.levels(side).eq(reference.levels(side)));
    }

    // Seek near a sparse checkpoint and stream across the middle rotation.
    let boundary = (segments / 2) * SEGMENT_EVENTS as usize;
    let expected: Vec<_> = FeedSimulator::new(feed_config)
        .unwrap()
        .skip(boundary - 2)
        .take(4)
        .collect();
    let query = index
        .query(expected[0].header.recording_key()..=expected[3].header.recording_key())
        .unwrap();
    let first = expected[0].header.recording_sequence.0;
    let last = expected[3].header.recording_sequence.0;
    assert!(query.map(Result::unwrap).eq(expected));
    println!("seed={seed} events={received} segments={segments} full_batches={blocked} lost=0");
    println!(
        "replay_rate=3/2 final_source_sequence={received} bid_levels={} ask_levels={} indexed_recording_sequences={first}..={last}",
        ladder.levels(Side::Buy).count(),
        ladder.levels(Side::Sell).count(),
    );
}
