use std::{error::Error, fmt, io, net::UdpSocket};

use chronos_core::Event;
use chronos_protocol::{DecodeError, MAX_FRAME_LEN, decode};

mod linux;

/// Maximum number of datagrams read by a single receive call.
pub const MAX_BATCH_SIZE: usize = 128;

pub struct UdpReceiver {
    socket: UdpSocket,
    slots: Vec<ReceiveSlot>,
}

struct ReceiveSlot {
    payload: [u8; MAX_FRAME_LEN],
    length: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DatagramError {
    Truncated { length: usize },
    Decode(DecodeError),
}

impl UdpReceiver {
    /// Own a bound UDP socket and allocate space for at most `batch_size` datagrams.
    /// The batch size must be between one and [`MAX_BATCH_SIZE`].
    pub fn new(socket: UdpSocket, batch_size: usize) -> io::Result<Self> {
        if !(1..=MAX_BATCH_SIZE).contains(&batch_size) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("UDP batch size must be between one and {MAX_BATCH_SIZE}"),
            ));
        }
        let mut slots = Vec::with_capacity(batch_size);
        slots.resize_with(batch_size, || ReceiveSlot {
            payload: [0; MAX_FRAME_LEN],
            length: 0,
        });
        Ok(Self { socket, slots })
    }

    /// Read up to the configured batch size without blocking.
    ///
    /// An idle socket yields an empty iterator. Results are decoded as the iterator
    /// is consumed, in receive order, with one result per datagram. Dropping the
    /// iterator discards any pending results from that batch.
    pub fn receive(
        &mut self,
    ) -> io::Result<impl ExactSizeIterator<Item = Result<Event, DatagramError>> + '_> {
        let count = linux::receive(&self.socket, &mut self.slots)?;
        Ok(self.slots[..count].iter().map(|slot| {
            let payload = slot
                .payload
                .get(..slot.length)
                .ok_or(DatagramError::Truncated {
                    length: slot.length,
                })?;
            decode(payload).map_err(DatagramError::Decode)
        }))
    }
}

impl fmt::Display for DatagramError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated { length } => {
                write!(
                    formatter,
                    "UDP datagram of {length} bytes exceeds {MAX_FRAME_LEN} bytes"
                )
            }
            Self::Decode(error) => error.fmt(formatter),
        }
    }
}

impl Error for DatagramError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Truncated { .. } => None,
            Self::Decode(error) => Some(error),
        }
    }
}
