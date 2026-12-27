//! Batched reception of canonical Chronos events over Linux UDP sockets.

#[cfg(target_os = "linux")]
mod udp;

#[cfg(target_os = "linux")]
pub use udp::{DatagramError, MAX_BATCH_SIZE, UdpReceiver};
