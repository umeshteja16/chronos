use std::{error::Error, fmt};

use crate::{DecimalScale, Price, Quantity};

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ExchangeId(pub u16);

/// An instrument identifier within one exchange.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct InstrumentId(pub u32);

/// UTC nanoseconds since the Unix epoch.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Timestamp(pub u64);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SourceSequence(pub u64);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RecordingSequence(pub u64);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct TradeId(pub u64);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Instrument {
    pub exchange: ExchangeId,
    pub instrument: InstrumentId,
    pub price_scale: DecimalScale,
    pub quantity_scale: DecimalScale,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Side {
    Buy,
    Sell,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EventHeader {
    pub exchange: ExchangeId,
    pub instrument: InstrumentId,
    pub exchange_time: Timestamp,
    pub receive_time: Timestamp,
    pub source_sequence: Option<SourceSequence>,
    pub recording_sequence: RecordingSequence,
}

impl EventHeader {
    /// Recorded order within one recording. The recorder must enforce monotonicity.
    pub const fn recording_key(self) -> (Timestamp, RecordingSequence) {
        (self.receive_time, self.recording_sequence)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Event {
    pub header: EventHeader,
    pub kind: EventKind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EventKind {
    Trade(Trade),
    LevelUpdate(LevelUpdate),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Trade {
    pub id: TradeId,
    pub aggressor: Option<Side>,
    price: Price,
    quantity: Quantity,
}

impl Trade {
    pub const fn new(
        id: TradeId,
        aggressor: Option<Side>,
        price: Price,
        quantity: Quantity,
    ) -> Result<Self, MarketValueError> {
        if price.atoms() <= 0 {
            return Err(MarketValueError::NonPositivePrice);
        }
        if quantity.atoms() <= 0 {
            return Err(MarketValueError::NonPositiveTradeQuantity);
        }
        Ok(Self {
            id,
            aggressor,
            price,
            quantity,
        })
    }

    pub const fn price(self) -> Price {
        self.price
    }

    pub const fn quantity(self) -> Quantity {
        self.quantity
    }
}

/// Replaces the aggregate quantity at a price. A zero quantity deletes the level.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LevelUpdate {
    pub side: Side,
    price: Price,
    quantity: Quantity,
}

impl LevelUpdate {
    pub const fn new(
        side: Side,
        price: Price,
        quantity: Quantity,
    ) -> Result<Self, MarketValueError> {
        if price.atoms() <= 0 {
            return Err(MarketValueError::NonPositivePrice);
        }
        if quantity.atoms() < 0 {
            return Err(MarketValueError::NegativeLevelQuantity);
        }
        Ok(Self {
            side,
            price,
            quantity,
        })
    }

    pub const fn price(self) -> Price {
        self.price
    }

    pub const fn quantity(self) -> Quantity {
        self.quantity
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MarketValueError {
    NonPositivePrice,
    NonPositiveTradeQuantity,
    NegativeLevelQuantity,
}

impl fmt::Display for MarketValueError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::NonPositivePrice => "price must be positive",
            Self::NonPositiveTradeQuantity => "trade quantity must be positive",
            Self::NegativeLevelQuantity => "level quantity must be nonnegative",
        })
    }
}

impl Error for MarketValueError {}
