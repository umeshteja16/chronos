use std::{error::Error, fmt, num::NonZeroUsize};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PipelineConfig {
    queue_capacity: NonZeroUsize,
    batch_size: NonZeroUsize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConfigError {
    InvalidQueueCapacity,
    InvalidBatchSize,
}

impl PipelineConfig {
    /// Validate the capacity of the planned ring buffer and its maximum drain batch.
    pub fn new(queue_capacity: usize, batch_size: usize) -> Result<Self, ConfigError> {
        let queue_capacity = NonZeroUsize::new(queue_capacity)
            .filter(|capacity| capacity.is_power_of_two())
            .ok_or(ConfigError::InvalidQueueCapacity)?;
        let batch_size = NonZeroUsize::new(batch_size)
            .filter(|size| *size <= queue_capacity)
            .ok_or(ConfigError::InvalidBatchSize)?;
        Ok(Self {
            queue_capacity,
            batch_size,
        })
    }

    pub fn queue_capacity(self) -> usize {
        self.queue_capacity.get()
    }

    pub fn batch_size(self) -> usize {
        self.batch_size.get()
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidQueueCapacity => "queue capacity must be a positive power of two",
            Self::InvalidBatchSize => "batch size must be between one and the queue capacity",
        })
    }
}

impl Error for ConfigError {}
