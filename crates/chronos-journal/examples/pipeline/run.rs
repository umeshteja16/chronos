use std::{
    num::{NonZeroU32, NonZeroU64, NonZeroUsize},
    path::PathBuf,
    sync::{Barrier, OnceLock, atomic::Ordering::Relaxed},
    thread,
    time::{Duration, Instant},
};

use chronos_book::{PriceLadder, ReferenceBook, Snapshot, UpdateOutcome};
use chronos_core::{ExchangeId, InstrumentId, PipelineConfig, Side, SourceSequence, Timestamp};
use chronos_journal::{JournalReader, JournalWriter};
use chronos_protocol::{LEVEL_FRAME_LEN, decode, encode};
use chronos_queue::{PopError, PushError, channel};
use chronos_transport::{FeedConfig, FeedSimulator};

#[path = "metrics.rs"]
mod metrics;
use metrics::{ALLOCATED_BYTES, ALLOCATIONS, COUNTING, Latency, resources};

const EVENTS_PER_BURST: usize = 128;
const QUEUE_BATCHES: usize = 128;
const EXCHANGE: ExchangeId = ExchangeId(1);
const INSTRUMENT: InstrumentId = InstrumentId(1);
const SEED: u64 = 20261227;
const PACED_INTERVAL: Duration = Duration::from_millis(2);

struct Batch {
    scheduled: Instant,
    frames: Vec<[u8; LEVEL_FRAME_LEN]>,
}

pub fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let directory = PathBuf::from(
        args.next()
            .ok_or("usage: pipeline_bench DIRECTORY paced|saturated BURSTS")?,
    );
    let interval = match args.next().as_deref().and_then(|arg| arg.to_str()) {
        Some("paced") => PACED_INTERVAL,
        Some("saturated") => Duration::ZERO,
        _ => return Err("expected paced or saturated".into()),
    };
    let bursts: u32 = args
        .next()
        .and_then(|arg| arg.into_string().ok())
        .ok_or("missing burst count")?
        .parse()?;
    if bursts == 0 || bursts == u32::MAX || args.next().is_some() {
        return Err("expected a positive burst count below u32::MAX".into());
    }
    let feed_config = FeedConfig {
        seed: SEED,
        exchange: EXCHANGE,
        instrument: INSTRUMENT,
        start_time: Timestamp(1),
        burst_count: bursts + 1,
        events_per_burst: NonZeroU32::new(EVENTS_PER_BURST as u32).unwrap(),
        burst_interval_ns: NonZeroU64::new(PACED_INTERVAL.as_nanos() as u64).unwrap(),
        loss_basis_points: 0,
    };
    let capacity = NonZeroUsize::new(128).unwrap();
    let snapshot = Snapshot {
        exchange: EXCHANGE,
        instrument: INSTRUMENT,
        sequence: SourceSequence(0),
        levels: &[],
    };
    let directory = tempfile::tempdir_in(directory)?;
    let mut writer = JournalWriter::open(directory.path(), NonZeroU64::MAX)?;
    let mut book = PriceLadder::new(EXCHANGE, INSTRUMENT, capacity)?;
    book.install_snapshot(snapshot)?;
    let mut feed = FeedSimulator::new(feed_config)?;
    for event in feed.by_ref().take(EVENTS_PER_BURST) {
        assert_eq!(book.apply(&event)?, UpdateOutcome::Applied);
        writer.append(&event)?;
    }
    writer.sync()?;

    let config = PipelineConfig::new(QUEUE_BATCHES, EVENTS_PER_BURST)?;
    let (mut producer, consumer) = channel::<Batch>(config)?;
    // One buffer for each forward slot and one held by each worker.
    let pool_size = QUEUE_BATCHES + 2;
    let pool_config = PipelineConfig::new(pool_size.next_power_of_two(), EVENTS_PER_BURST)?;
    let (mut release, mut reuse) = channel(pool_config)?;
    for _ in 0..pool_size {
        release.try_push(Vec::with_capacity(EVENTS_PER_BURST))?;
    }
    let ready = Barrier::new(2);
    let clock = OnceLock::new();
    let mut service = Latency::new();
    let mut residence = Latency::new();
    let mut decoded = Vec::with_capacity(EVENTS_PER_BURST);
    let mut received = 0;
    let result = thread::scope(|scope| {
        let mut consumer = consumer;
        let mut release = release;
        let sender = scope.spawn(|| {
            ready.wait();
            let start: Instant = *clock.wait();
            let mut depth_sum = 0;
            let mut depth_max = 0;
            let mut blocked = 0;
            for burst in 0..bursts {
                let scheduled = if interval.is_zero() {
                    Instant::now()
                } else {
                    start + interval * burst
                };
                wait_until(scheduled);
                let frames = loop {
                    match reuse.try_pop() {
                        Ok(frames) => break frames,
                        Err(PopError::Empty) => thread::yield_now(),
                        Err(PopError::Closed) => panic!("buffer return queue closed early"),
                    }
                };
                let mut batch = Batch { scheduled, frames };
                for event in feed.by_ref().take(EVENTS_PER_BURST) {
                    let mut frame = [0; LEVEL_FRAME_LEN];
                    encode(&event, &mut frame).unwrap();
                    batch.frames.push(frame);
                }
                assert_eq!(batch.frames.len(), EVENTS_PER_BURST);
                let mut delayed = false;
                loop {
                    match producer.try_push(batch) {
                        Ok(()) => break,
                        Err(PushError::Full(retry)) => {
                            delayed = true;
                            batch = retry;
                            thread::yield_now();
                        }
                        Err(PushError::Closed(_)) => {
                            panic!("consumer closed before the workload completed")
                        }
                    }
                }
                blocked += u64::from(delayed);
                let depth = producer.queued_len();
                depth_sum += depth as u64;
                depth_max = depth_max.max(depth);
            }
            drop(producer);
            (depth_sum, depth_max, blocked)
        });
        ready.wait();
        let before = resources().unwrap();
        COUNTING.store(true, Relaxed);
        let start = Instant::now();
        clock.set(start).unwrap();
        loop {
            match consumer.try_pop() {
                Ok(mut batch) => {
                    let dequeued = Instant::now();
                    let count = batch.frames.len();
                    for frame in &batch.frames {
                        let event = decode(frame).unwrap();
                        assert_eq!(book.apply(&event).unwrap(), UpdateOutcome::Applied);
                        decoded.push(event);
                    }
                    writer.append_batch(&decoded).unwrap();
                    let done = Instant::now();
                    decoded.clear();
                    batch.frames.clear();
                    if let Err(PushError::Full(_)) = release.try_push(batch.frames) {
                        panic!("buffer return queue cannot exceed the pool size");
                    }
                    residence.record(dequeued - batch.scheduled, count);
                    service.record(done - batch.scheduled, count);
                    received += count as u64;
                }
                Err(PopError::Empty) => thread::yield_now(),
                Err(PopError::Closed) => break,
            }
        }
        let append_elapsed = start.elapsed();
        let sync_start = Instant::now();
        writer.sync().unwrap();
        let sync_elapsed = sync_start.elapsed();
        COUNTING.store(false, Relaxed);
        let after = resources().unwrap();
        let (depth_sum, depth_max, blocked) = sender.join().unwrap();
        (
            append_elapsed,
            sync_elapsed,
            after.cpu_seconds - before.cpu_seconds,
            after.peak_rss_kib,
            depth_sum,
            depth_max,
            blocked,
        )
    });
    drop(writer);
    let (elapsed, sync, cpu, rss, depth_sum, depth_max, blocked) = result;
    let expected = u64::from(bursts) * EVENTS_PER_BURST as u64;
    assert_eq!(received, expected);
    let mut reference = ReferenceBook::new(EXCHANGE, INSTRUMENT, capacity);
    reference.install_snapshot(snapshot)?;
    let mut reader = JournalReader::open(directory.path())?;
    for expected_event in FeedSimulator::new(feed_config)? {
        let event = reader.next().expect("missing recorded event")?;
        assert_eq!(expected_event, event);
        assert_eq!(reference.apply(&event)?, UpdateOutcome::Applied);
    }
    assert!(reader.next().is_none());
    for side in [Side::Buy, Side::Sell] {
        assert!(book.levels(side).eq(reference.levels(side)));
    }
    println!(
        "events={received} lost={} elapsed_s={:.6} events_per_s={:.0} final_sync_ms={:.3}",
        expected - received,
        elapsed.as_secs_f64(),
        received as f64 / elapsed.as_secs_f64(),
        sync.as_secs_f64() * 1_000.0
    );
    println!(
        "scheduled_to_append_us_p50={} p95={} p99={} max={}",
        service.percentile(received, 50),
        service.percentile(received, 95),
        service.percentile(received, 99),
        service.max.as_micros()
    );
    println!(
        "scheduled_to_dequeue_us_p50={} p95={} p99={}",
        residence.percentile(received, 50),
        residence.percentile(received, 95),
        residence.percentile(received, 99)
    );
    println!(
        "queue_mean_batches={:.2} queue_max_batches={depth_max} full_batches={blocked}",
        depth_sum as f64 / f64::from(bursts)
    );
    println!(
        "allocations={} allocated_bytes={} cpu_s={cpu:.3} peak_rss_kib={rss}",
        ALLOCATIONS.load(Relaxed),
        ALLOCATED_BYTES.load(Relaxed)
    );
    Ok(())
}

fn wait_until(deadline: Instant) {
    let spin_window = Duration::from_micros(100);
    while let Some(remaining) = deadline.checked_duration_since(Instant::now()) {
        if remaining > spin_window {
            thread::sleep(remaining - spin_window);
        } else {
            std::hint::spin_loop();
        }
    }
}
