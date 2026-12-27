//! Market data feed simulation, sequence tracking and batched Linux UDP reception.

pub mod binance;

mod sequence;
mod simulation;

#[cfg(target_os = "linux")]
mod udp;

pub use sequence::{SequenceStatus, SequenceTracker};
pub use simulation::{FeedConfig, FeedConfigError, FeedSimulator};

#[cfg(target_os = "linux")]
pub use udp::{DatagramError, MAX_BATCH_SIZE, UdpReceiver};
