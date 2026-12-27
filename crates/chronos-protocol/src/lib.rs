//! Canonical little-endian frames for Chronos market events.

use std::{error::Error, fmt};

use chronos_core::{
    Event, EventHeader, EventKind, ExchangeId, InstrumentId, LevelUpdate, MarketValueError, Price,
    Quantity, RecordingSequence, Side, SourceSequence, Timestamp, Trade, TradeId,
};

pub const VERSION: u8 = 1;
pub const LEVEL_FRAME_LEN: usize = 64;
pub const TRADE_FRAME_LEN: usize = 72;
pub const MAX_FRAME_LEN: usize = TRADE_FRAME_LEN;

const PREFIX_LEN: usize = 8;
const TRADE_KIND: u8 = 1;
const LEVEL_KIND: u8 = 2;
const SOURCE_SEQUENCE_PRESENT: u8 = 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BufferTooSmall {
    pub required: usize,
    pub available: usize,
}

impl fmt::Display for BufferTooSmall {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "output requires {} bytes but has {}",
            self.required, self.available
        )
    }
}

impl Error for BufferTooSmall {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DecodeError {
    TruncatedPrefix { actual: usize },
    UnsupportedVersion(u8),
    UnknownKind(u8),
    InvalidDeclaredLength { expected: usize, declared: usize },
    InvalidFrameLength { expected: usize, actual: usize },
    InvalidSide(u8),
    UnknownFlags(u8),
    NonzeroReservedBytes,
    UnexpectedSourceSequence,
    InvalidMarketValue(MarketValueError),
}

impl fmt::Display for DecodeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TruncatedPrefix { actual } => {
                write!(
                    formatter,
                    "frame prefix requires {PREFIX_LEN} bytes but has {actual}"
                )
            }
            Self::UnsupportedVersion(version) => write!(formatter, "unsupported version {version}"),
            Self::UnknownKind(kind) => write!(formatter, "unknown event kind {kind}"),
            Self::InvalidDeclaredLength { expected, declared } => {
                write!(
                    formatter,
                    "declared frame length {declared} must be {expected}"
                )
            }
            Self::InvalidFrameLength { expected, actual } => {
                write!(formatter, "frame length {actual} must be {expected}")
            }
            Self::InvalidSide(side) => write!(formatter, "invalid side code {side}"),
            Self::UnknownFlags(flags) => write!(formatter, "unknown frame flags in {flags:#04x}"),
            Self::NonzeroReservedBytes => formatter.write_str("reserved bytes must be zero"),
            Self::UnexpectedSourceSequence => {
                formatter.write_str("source sequence must be zero when the presence flag is clear")
            }
            Self::InvalidMarketValue(error) => error.fmt(formatter),
        }
    }
}

impl Error for DecodeError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::InvalidMarketValue(error) => Some(error),
            _ => None,
        }
    }
}

/// Encode one event into a caller-owned buffer and return the bytes written.
/// A short buffer is left untouched. Bytes beyond the frame are left untouched.
pub fn encode(event: &Event, output: &mut [u8]) -> Result<usize, BufferTooSmall> {
    let (kind, side, length, price, quantity) = match event.kind {
        EventKind::Trade(trade) => (
            TRADE_KIND,
            trade.aggressor,
            TRADE_FRAME_LEN,
            trade.price(),
            trade.quantity(),
        ),
        EventKind::LevelUpdate(level) => (
            LEVEL_KIND,
            Some(level.side),
            LEVEL_FRAME_LEN,
            level.price(),
            level.quantity(),
        ),
    };
    let available = output.len();
    let frame = output.get_mut(..length).ok_or(BufferTooSmall {
        required: length,
        available,
    })?;
    let header = event.header;
    let (flags, source_sequence) = match header.source_sequence {
        Some(sequence) => (SOURCE_SEQUENCE_PRESENT, sequence.0),
        None => (0, 0),
    };
    frame[..4].copy_from_slice(&[VERSION, kind, encode_side(side), flags]);
    frame[4..6].copy_from_slice(&header.exchange.0.to_le_bytes());
    frame[6..8].copy_from_slice(&(length as u16).to_le_bytes());
    frame[8..12].copy_from_slice(&header.instrument.0.to_le_bytes());
    frame[12..16].fill(0);
    frame[16..24].copy_from_slice(&header.exchange_time.0.to_le_bytes());
    frame[24..32].copy_from_slice(&header.receive_time.0.to_le_bytes());
    frame[32..40].copy_from_slice(&header.recording_sequence.0.to_le_bytes());
    frame[40..48].copy_from_slice(&source_sequence.to_le_bytes());
    frame[48..56].copy_from_slice(&price.atoms().to_le_bytes());
    frame[56..64].copy_from_slice(&quantity.atoms().to_le_bytes());
    if let EventKind::Trade(trade) = event.kind {
        frame[64..72].copy_from_slice(&trade.id.0.to_le_bytes());
    }
    Ok(length)
}

/// Decode exactly one frame, validating canonical field representations and market values.
pub fn decode(frame: &[u8]) -> Result<Event, DecodeError> {
    let [
        version,
        kind,
        side,
        flags,
        exchange_lo,
        exchange_hi,
        length_lo,
        length_hi,
    ] = *frame
        .first_chunk::<PREFIX_LEN>()
        .ok_or(DecodeError::TruncatedPrefix {
            actual: frame.len(),
        })?;
    if version != VERSION {
        return Err(DecodeError::UnsupportedVersion(version));
    }
    let expected = match kind {
        TRADE_KIND => TRADE_FRAME_LEN,
        LEVEL_KIND => LEVEL_FRAME_LEN,
        _ => return Err(DecodeError::UnknownKind(kind)),
    };
    let declared = usize::from(u16::from_le_bytes([length_lo, length_hi]));
    if declared != expected {
        return Err(DecodeError::InvalidDeclaredLength { expected, declared });
    }
    if frame.len() != expected {
        return Err(DecodeError::InvalidFrameLength {
            expected,
            actual: frame.len(),
        });
    }
    if flags & !SOURCE_SEQUENCE_PRESENT != 0 {
        return Err(DecodeError::UnknownFlags(flags));
    }
    if bytes_at::<4>(frame, 12) != [0; 4] {
        return Err(DecodeError::NonzeroReservedBytes);
    }
    let source = u64::from_le_bytes(bytes_at(frame, 40));
    let source_sequence = if flags & SOURCE_SEQUENCE_PRESENT != 0 {
        Some(SourceSequence(source))
    } else {
        if source != 0 {
            return Err(DecodeError::UnexpectedSourceSequence);
        }
        None
    };
    let header = EventHeader {
        exchange: ExchangeId(u16::from_le_bytes([exchange_lo, exchange_hi])),
        instrument: InstrumentId(u32::from_le_bytes(bytes_at(frame, 8))),
        exchange_time: Timestamp(u64::from_le_bytes(bytes_at(frame, 16))),
        receive_time: Timestamp(u64::from_le_bytes(bytes_at(frame, 24))),
        recording_sequence: RecordingSequence(u64::from_le_bytes(bytes_at(frame, 32))),
        source_sequence,
    };
    let price = Price::from_atoms(i64::from_le_bytes(bytes_at(frame, 48)));
    let quantity = Quantity::from_atoms(i64::from_le_bytes(bytes_at(frame, 56)));
    let side_code = side;
    let side = decode_side(side_code)?;
    let kind = if kind == TRADE_KIND {
        let id = TradeId(u64::from_le_bytes(bytes_at(frame, 64)));
        Trade::new(id, side, price, quantity).map(EventKind::Trade)
    } else {
        let side = side.ok_or(DecodeError::InvalidSide(side_code))?;
        LevelUpdate::new(side, price, quantity).map(EventKind::LevelUpdate)
    }
    .map_err(DecodeError::InvalidMarketValue)?;
    Ok(Event { header, kind })
}

// Every caller reads fields only after validating the frame length for its kind.
fn bytes_at<const N: usize>(frame: &[u8], offset: usize) -> [u8; N] {
    *frame[offset..].first_chunk().expect("validated frame size")
}

fn encode_side(side: Option<Side>) -> u8 {
    match side {
        None => 0,
        Some(Side::Buy) => 1,
        Some(Side::Sell) => 2,
    }
}

fn decode_side(code: u8) -> Result<Option<Side>, DecodeError> {
    match code {
        0 => Ok(None),
        1 => Ok(Some(Side::Buy)),
        2 => Ok(Some(Side::Sell)),
        _ => Err(DecodeError::InvalidSide(code)),
    }
}
