//! Reference implementation of a single-instrument L2 order book.

use std::{collections::BTreeMap, error::Error, fmt, num::NonZeroUsize};

use chronos_core::{
    Event, EventKind, ExchangeId, InstrumentId, LevelUpdate, Price, Quantity, Side, SourceSequence,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BookStatus {
    AwaitingSnapshot,
    Live { last_applied: SourceSequence },
    Stale { last_applied: SourceSequence },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UpdateOutcome {
    Applied,
    IgnoredTrade,
    IgnoredOldSequence,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BookError {
    WrongInstrument,
    SnapshotRequired,
    OldSnapshot {
        last_applied: SourceSequence,
        received: SourceSequence,
    },
    MissingSequence,
    SequenceGap {
        expected: SourceSequence,
        received: SourceSequence,
    },
    CapacityExceeded(Side),
    DuplicateSnapshotLevel {
        side: Side,
        price: Price,
    },
    ZeroSnapshotQuantity {
        side: Side,
        price: Price,
    },
}

impl fmt::Display for BookError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WrongInstrument => formatter.write_str("input belongs to a different instrument"),
            Self::SnapshotRequired => {
                formatter.write_str("install a snapshot before applying updates")
            }
            Self::OldSnapshot {
                last_applied,
                received,
            } => write!(
                formatter,
                "snapshot sequence {} predates last applied sequence {}",
                received.0, last_applied.0
            ),
            Self::MissingSequence => formatter.write_str("level update has no source sequence"),
            Self::SequenceGap { expected, received } => write!(
                formatter,
                "expected source sequence {} but received {}",
                expected.0, received.0
            ),
            Self::CapacityExceeded(side) => {
                write!(formatter, "{side:?} side reached its depth limit")
            }
            Self::DuplicateSnapshotLevel { side, price } => {
                write!(
                    formatter,
                    "duplicate {side:?} snapshot level at {} atoms",
                    price.atoms()
                )
            }
            Self::ZeroSnapshotQuantity { side, price } => {
                write!(
                    formatter,
                    "zero {side:?} snapshot quantity at {} atoms",
                    price.atoms()
                )
            }
        }
    }
}

impl Error for BookError {}

/// Full depth image for one instrument at an inclusive source sequence.
#[derive(Clone, Copy, Debug)]
pub struct Snapshot<'a> {
    pub exchange: ExchangeId,
    pub instrument: InstrumentId,
    pub sequence: SourceSequence,
    pub levels: &'a [LevelUpdate],
}

/// An ordered-map baseline with a fixed maximum number of levels per side.
#[derive(Debug)]
pub struct ReferenceBook {
    exchange: ExchangeId,
    instrument: InstrumentId,
    max_levels_per_side: NonZeroUsize,
    status: BookStatus,
    bids: BTreeMap<Price, Quantity>,
    asks: BTreeMap<Price, Quantity>,
}

impl ReferenceBook {
    pub fn new(
        exchange: ExchangeId,
        instrument: InstrumentId,
        max_levels_per_side: NonZeroUsize,
    ) -> Self {
        Self {
            exchange,
            instrument,
            max_levels_per_side,
            status: BookStatus::AwaitingSnapshot,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
        }
    }

    pub const fn status(&self) -> BookStatus {
        self.status
    }

    /// Validate a complete snapshot before replacing either side of the book.
    pub fn install_snapshot(&mut self, snapshot: Snapshot<'_>) -> Result<(), BookError> {
        self.check_instrument(snapshot.exchange, snapshot.instrument)?;
        match self.status {
            BookStatus::Live { last_applied } | BookStatus::Stale { last_applied }
                if snapshot.sequence < last_applied =>
            {
                return Err(BookError::OldSnapshot {
                    last_applied,
                    received: snapshot.sequence,
                });
            }
            _ => {}
        }

        let mut replacement = Self::new(self.exchange, self.instrument, self.max_levels_per_side);
        for level in snapshot.levels {
            let side = level.side;
            let price = level.price();
            if level.quantity().atoms() == 0 {
                return Err(BookError::ZeroSnapshotQuantity { side, price });
            }
            if replacement.quantity_at(side, price).is_some() {
                return Err(BookError::DuplicateSnapshotLevel { side, price });
            }
            replacement.apply_level(*level)?;
        }
        replacement.status = BookStatus::Live {
            last_applied: snapshot.sequence,
        };
        *self = replacement;
        Ok(())
    }

    /// Apply one normalized event from a feed with consecutive L2 source sequences.
    pub fn apply(&mut self, event: &Event) -> Result<UpdateOutcome, BookError> {
        let header = event.header;
        self.check_instrument(header.exchange, header.instrument)?;
        let EventKind::LevelUpdate(level) = event.kind else {
            return Ok(UpdateOutcome::IgnoredTrade);
        };
        let BookStatus::Live { last_applied } = self.status else {
            return Err(BookError::SnapshotRequired);
        };
        match header.source_sequence {
            Some(received) if received <= last_applied => Ok(UpdateOutcome::IgnoredOldSequence),
            Some(received) => {
                // The greater sequence above guarantees there is room to increment.
                let expected = SourceSequence(last_applied.0 + 1);
                let result = if received == expected {
                    self.apply_level(level)
                } else {
                    Err(BookError::SequenceGap { expected, received })
                };
                match result {
                    Ok(()) => {
                        self.status = BookStatus::Live {
                            last_applied: received,
                        };
                        Ok(UpdateOutcome::Applied)
                    }
                    Err(error) => {
                        self.status = BookStatus::Stale { last_applied };
                        Err(error)
                    }
                }
            }
            None => {
                self.status = BookStatus::Stale { last_applied };
                Err(BookError::MissingSequence)
            }
        }
    }

    /// Return the last applied quantity at this price. Check status before using it as live data.
    pub fn quantity_at(&self, side: Side, price: Price) -> Option<Quantity> {
        self.side(side).get(&price).copied()
    }

    /// Iterate from the best to the worst price on one side.
    /// A stale book still exposes the last applied depth.
    pub fn levels(&self, side: Side) -> impl Iterator<Item = (Price, Quantity)> + '_ {
        let mut levels = self.side(side).iter();
        std::iter::from_fn(move || {
            match side {
                Side::Buy => levels.next_back(),
                Side::Sell => levels.next(),
            }
            .map(|(&price, &quantity)| (price, quantity))
        })
    }

    pub fn best_bid(&self) -> Option<(Price, Quantity)> {
        self.levels(Side::Buy).next()
    }

    pub fn best_ask(&self) -> Option<(Price, Quantity)> {
        self.levels(Side::Sell).next()
    }

    fn check_instrument(
        &self,
        exchange: ExchangeId,
        instrument: InstrumentId,
    ) -> Result<(), BookError> {
        if exchange == self.exchange && instrument == self.instrument {
            Ok(())
        } else {
            Err(BookError::WrongInstrument)
        }
    }

    fn side(&self, side: Side) -> &BTreeMap<Price, Quantity> {
        match side {
            Side::Buy => &self.bids,
            Side::Sell => &self.asks,
        }
    }

    fn apply_level(&mut self, level: LevelUpdate) -> Result<(), BookError> {
        let levels = match level.side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        };
        let price = level.price();
        let quantity = level.quantity();
        if quantity.atoms() == 0 {
            levels.remove(&price);
        } else {
            if levels.len() == self.max_levels_per_side.get() && !levels.contains_key(&price) {
                return Err(BookError::CapacityExceeded(level.side));
            }
            levels.insert(price, quantity);
        }
        Ok(())
    }
}
