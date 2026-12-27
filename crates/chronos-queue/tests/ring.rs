use std::{
    cell::Cell,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    thread,
    time::{Duration, Instant},
};

use chronos_core::PipelineConfig;
use chronos_queue::{PopError, PushError, channel};

#[test]
fn capacity_one_returns_the_item_and_accepts_a_retry() {
    let (mut producer, mut consumer) = channel(PipelineConfig::new(1, 1).unwrap()).unwrap();
    assert_eq!(consumer.try_pop(), Err(PopError::Empty));
    assert_eq!(producer.queued_len(), 0);

    producer.try_push(String::from("first")).unwrap();
    assert_eq!(producer.queued_len(), 1);
    let Err(PushError::Full(retry)) = producer.try_push(String::from("second")) else {
        panic!("expected a full queue");
    };
    assert_eq!(consumer.try_pop().unwrap(), "first");
    assert_eq!(producer.queued_len(), 0);
    producer.try_push(retry).unwrap();

    drop(producer);
    assert_eq!(consumer.try_pop().unwrap(), "second");
    assert_eq!(consumer.try_pop(), Err(PopError::Closed));
}

#[test]
fn consumer_shutdown_returns_the_unsent_value() {
    let (mut producer, consumer) = channel(PipelineConfig::new(2, 1).unwrap()).unwrap();
    producer.try_push(1).unwrap();
    producer.try_push(2).unwrap();
    drop(consumer);
    assert_eq!(producer.try_push(3), Err(PushError::Closed(3)));
}

#[test]
fn wrapped_pending_items_are_dropped_once() {
    #[derive(Debug)]
    struct CountDrop(Arc<AtomicUsize>);

    impl Drop for CountDrop {
        fn drop(&mut self) {
            self.0.fetch_add(1, Relaxed);
        }
    }

    let drops = Arc::new(AtomicUsize::new(0));
    let (mut producer, mut consumer) = channel(PipelineConfig::new(2, 2).unwrap()).unwrap();
    producer.try_push(CountDrop(Arc::clone(&drops))).unwrap();
    producer.try_push(CountDrop(Arc::clone(&drops))).unwrap();
    let received = consumer.try_pop().unwrap();
    producer.try_push(CountDrop(Arc::clone(&drops))).unwrap();
    assert_eq!(drops.load(Relaxed), 0);
    drop(received);
    assert_eq!(drops.load(Relaxed), 1);
    drop(consumer);
    drop(producer);
    assert_eq!(drops.load(Relaxed), 3);
}

#[test]
fn separate_threads_transfer_send_only_values_in_order() {
    const COUNT: u32 = 50_000;
    let (mut producer, mut consumer) = channel(PipelineConfig::new(8, 4).unwrap()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let sender = thread::spawn(move || {
        for number in 0..COUNT {
            let mut value = Cell::new(number);
            loop {
                match producer.try_push(value) {
                    Ok(()) => break,
                    Err(PushError::Full(retry)) => {
                        assert!(Instant::now() < deadline, "producer did not make progress");
                        value = retry;
                        thread::yield_now();
                    }
                    Err(PushError::Closed(_)) => panic!("consumer closed early"),
                }
            }
        }
    });

    let mut received = 0;
    loop {
        match consumer.try_pop() {
            Ok(value) => {
                assert_eq!(value.into_inner(), received);
                received += 1;
            }
            Err(PopError::Empty) => {
                assert!(Instant::now() < deadline, "consumer did not make progress");
                thread::yield_now();
            }
            Err(PopError::Closed) => break,
        }
    }
    sender.join().unwrap();
    assert_eq!(received, COUNT);
}

#[test]
fn batch_storage_can_be_recycled_through_a_return_channel() {
    let config = PipelineConfig::new(2, 2).unwrap();
    let (mut send, mut receive) = channel(config).unwrap();
    let (mut release, mut reuse) = channel(config).unwrap();
    let mut batch = Vec::with_capacity(config.batch_size());
    let storage = batch.as_ptr();
    batch.extend([1, 2]);
    send.try_push(batch).unwrap();

    let mut batch = receive.try_pop().unwrap();
    assert_eq!(&batch, &[1, 2]);
    batch.clear();
    release.try_push(batch).unwrap();

    let batch = reuse.try_pop().unwrap();
    assert!(batch.is_empty());
    assert_eq!(batch.as_ptr(), storage);
}
