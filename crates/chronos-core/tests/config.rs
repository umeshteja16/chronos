use chronos_core::{ConfigError, PipelineConfig};

#[test]
fn accepts_a_batch_that_fills_the_queue() {
    let config = PipelineConfig::new(64, 64).unwrap();
    assert_eq!(config.queue_capacity(), 64);
    assert_eq!(config.batch_size(), 64);
}

#[test]
fn rejects_invalid_queue_capacities() {
    for capacity in [0, 3, 63] {
        assert_eq!(
            PipelineConfig::new(capacity, 1),
            Err(ConfigError::InvalidQueueCapacity)
        );
    }
}

#[test]
fn rejects_invalid_batch_sizes() {
    for batch in [0, 65] {
        assert_eq!(
            PipelineConfig::new(64, batch),
            Err(ConfigError::InvalidBatchSize)
        );
    }
}
