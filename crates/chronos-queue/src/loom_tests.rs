use loom::{model, thread};

use super::*;

#[test]
fn capacity_one_slot_can_be_reused_across_threads() {
    model(|| {
        let (mut producer, mut consumer) = channel(PipelineConfig::new(1, 1).unwrap()).unwrap();
        let sending = thread::spawn(move || {
            producer.try_push(1).unwrap();
            producer.try_push(2)
        });

        // Only this attempt can free the slot before the second publish.
        let first = consumer.try_pop();
        let second = sending.join().unwrap();
        match (first, second) {
            (Ok(1), Ok(())) => assert_eq!(consumer.try_pop(), Ok(2)),
            (Ok(1), Err(PushError::Full(2))) => {}
            (Err(PopError::Empty), Err(PushError::Full(2))) => {
                assert_eq!(consumer.try_pop(), Ok(1));
            }
            results => panic!("unexpected results: {results:?}"),
        }
        assert_eq!(consumer.try_pop(), Err(PopError::Closed));
    });
}

#[test]
fn shutdown_cannot_hide_the_final_publication() {
    model(|| {
        let (mut producer, mut consumer) = channel(PipelineConfig::new(2, 2).unwrap()).unwrap();
        let sending = thread::spawn(move || {
            producer.try_push(1).unwrap();
            producer.try_push(2).unwrap();
        });

        let mut received = 0;
        // Check shutdown before joining so the join cannot order the final publication.
        for _ in 0..3 {
            match consumer.try_pop() {
                Ok(value) => {
                    received += 1;
                    assert_eq!(value, received);
                }
                Err(PopError::Empty) => break,
                Err(PopError::Closed) => {
                    assert_eq!(received, 2);
                    break;
                }
            }
        }
        sending.join().unwrap();
        for value in received + 1..=2 {
            assert_eq!(consumer.try_pop(), Ok(value));
        }
        assert_eq!(consumer.try_pop(), Err(PopError::Closed));
    });
}

#[test]
fn consumer_shutdown_drops_each_value_once() {
    #[derive(Debug)]
    struct CountDrop(Arc<AtomicUsize>);

    impl Drop for CountDrop {
        fn drop(&mut self) {
            self.0.fetch_add(1, Relaxed);
        }
    }

    model(|| {
        let dropped = Arc::new(AtomicUsize::new(0));
        let (mut producer, mut consumer) = channel(PipelineConfig::new(2, 1).unwrap()).unwrap();
        producer.try_push(CountDrop(Arc::clone(&dropped))).unwrap();
        let receiving = thread::spawn(move || {
            drop(consumer.try_pop().unwrap());
            drop(consumer);
        });

        // The racing send either publishes a value for cleanup or returns ownership.
        match producer.try_push(CountDrop(Arc::clone(&dropped))) {
            Ok(()) => {}
            Err(PushError::Closed(value)) => drop(value),
            Err(PushError::Full(_)) => panic!("a second slot should be available"),
        }
        drop(producer);
        receiving.join().unwrap();
        assert_eq!(dropped.load(Relaxed), 2);
    });
}

#[test]
fn counters_wrap_with_pending_values() {
    model(|| {
        let (mut producer, mut consumer) = channel(PipelineConfig::new(2, 1).unwrap()).unwrap();
        producer.ring.write.position.store(usize::MAX, Relaxed);
        producer.ring.read.position.store(usize::MAX, Relaxed);

        producer.try_push(1).unwrap();
        producer.try_push(2).unwrap();
        assert_eq!(producer.try_push(3), Err(PushError::Full(3)));
        assert_eq!(consumer.try_pop(), Ok(1));
        producer.try_push(3).unwrap();
        drop(producer);
        assert_eq!(consumer.try_pop(), Ok(2));
        assert_eq!(consumer.try_pop(), Ok(3));
        assert_eq!(consumer.try_pop(), Err(PopError::Closed));
    });
}
