use std::{
    error::Error,
    fmt,
    iter::FusedIterator,
    num::{NonZeroU32, NonZeroU64},
};

use chronos_core::{
    Event, EventHeader, EventKind, ExchangeId, InstrumentId, LevelUpdate, Price, Quantity,
    RecordingSequence, Side, SourceSequence, Timestamp,
};

const BASIS_POINTS: u16 = 10_000;

/// Schedule of synthetic L2 updates for one instrument.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FeedConfig {
    pub seed: u64,
    pub exchange: ExchangeId,
    pub instrument: InstrumentId,
    pub start_time: Timestamp,
    pub burst_count: u32,
    pub events_per_burst: NonZeroU32,
    pub burst_interval_ns: NonZeroU64,
    pub loss_basis_points: u16,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FeedConfigError {
    InvalidLossRate,
    TimestampOverflow,
}

impl fmt::Display for FeedConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidLossRate => "loss must be between zero and 10000 basis points",
            Self::TimestampOverflow => "the last burst timestamp exceeds the timestamp range",
        })
    }
}

impl Error for FeedConfigError {}

/// Lazily emit the surviving events in a seeded burst schedule.
#[derive(Debug)]
pub struct FeedSimulator {
    config: FeedConfig,
    random_state: u64,
    attempted: u64,
    emitted: u64,
    total_attempts: u64,
}

impl FeedSimulator {
    pub fn new(config: FeedConfig) -> Result<Self, FeedConfigError> {
        if config.loss_basis_points > BASIS_POINTS {
            return Err(FeedConfigError::InvalidLossRate);
        }
        let last_burst = u64::from(config.burst_count.saturating_sub(1));
        last_burst
            .checked_mul(config.burst_interval_ns.get())
            .and_then(|offset| config.start_time.0.checked_add(offset))
            .ok_or(FeedConfigError::TimestampOverflow)?;

        let total_attempts =
            u64::from(config.burst_count) * u64::from(config.events_per_burst.get());
        Ok(Self {
            config,
            random_state: config.seed,
            attempted: 0,
            emitted: 0,
            total_attempts,
        })
    }
}

impl Iterator for FeedSimulator {
    type Item = Event;

    fn next(&mut self) -> Option<Self::Item> {
        let config = self.config;
        if config.loss_basis_points == BASIS_POINTS {
            return None;
        }
        while self.attempted < self.total_attempts {
            let burst = self.attempted / u64::from(config.events_per_burst.get());
            self.attempted += 1;
            let sample = splitmix64(&mut self.random_state);
            if sample % u64::from(BASIS_POINTS) < u64::from(config.loss_basis_points) {
                continue;
            }

            let time = Timestamp(config.start_time.0 + burst * config.burst_interval_ns.get());
            let side = if sample >> 63 == 0 {
                Side::Buy
            } else {
                Side::Sell
            };
            let price = Price::from_atoms(10_000 + ((sample >> 16) % 101) as i64);
            let quantity = Quantity::from_atoms(((sample >> 32) % 101) as i64);
            let level = LevelUpdate::new(side, price, quantity).expect("generated level is valid");
            self.emitted += 1;
            return Some(Event {
                header: EventHeader {
                    exchange: config.exchange,
                    instrument: config.instrument,
                    exchange_time: time,
                    receive_time: time,
                    source_sequence: Some(SourceSequence(self.attempted)),
                    recording_sequence: RecordingSequence(self.emitted),
                },
                kind: EventKind::LevelUpdate(level),
            });
        }
        None
    }
}

impl FusedIterator for FeedSimulator {}

// SplitMix64 with wrapping arithmetic keeps the generated stream stable across platforms.
fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut value = *state;
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}
