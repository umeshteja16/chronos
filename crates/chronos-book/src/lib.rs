//! Single-instrument L2 order books.

use std::{collections::BTreeMap, error::Error, fmt, num::NonZeroUsize};

use chronos_core::{
    Event, EventKind, ExchangeId, InstrumentId, LevelUpdate, Price, Quantity, Side, SourceSequence,
};

mod ladder;

pub use ladder::PriceLadder;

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
    InvalidSequenceRange,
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
            Self::InvalidSequenceRange => {
                formatter.write_str("first sequence exceeds last sequence")
            }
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
    state: BookState,
    depth: MapDepth,
}

#[derive(Debug)]
struct MapDepth {
    max_levels_per_side: NonZeroUsize,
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
            state: BookState::new(exchange, instrument),
            depth: MapDepth::new(max_levels_per_side),
        }
    }

    pub const fn status(&self) -> BookStatus {
        self.state.status
    }

    /// Validate a complete snapshot before replacing either side of the book.
    pub fn install_snapshot(&mut self, snapshot: Snapshot<'_>) -> Result<(), BookError> {
        self.state.validate_snapshot(snapshot)?;

        let mut replacement = MapDepth::new(self.depth.max_levels_per_side);
        for level in snapshot.levels {
            let side = level.side;
            let price = level.price();
            if level.quantity().atoms() == 0 {
                return Err(BookError::ZeroSnapshotQuantity { side, price });
            }
            if replacement.side(side).contains_key(&price) {
                return Err(BookError::DuplicateSnapshotLevel { side, price });
            }
            replacement.apply_level(*level)?;
        }
        self.depth = replacement;
        self.state.snapshot_installed(snapshot.sequence);
        Ok(())
    }

    /// Apply one normalized event from a feed with consecutive L2 source sequences.
    pub fn apply(&mut self, event: &Event) -> Result<UpdateOutcome, BookError> {
        self.state
            .apply(event, |level| self.depth.apply_level(level))
    }

    /// Invalidate the current image after a feed disconnect or protocol failure.
    pub fn mark_stale(&mut self) {
        if let BookStatus::Live { last_applied } = self.state.status {
            self.state.status = BookStatus::Stale { last_applied };
        }
    }

    /// Apply all absolute level replacements from one sequenced feed message.
    ///
    /// The range must cover the next expected ID. A wholly old range is ignored.
    /// Changes are published atomically, with the last replacement winning per price.
    pub fn apply_range(
        &mut self,
        exchange: ExchangeId,
        instrument: InstrumentId,
        first: SourceSequence,
        last: SourceSequence,
        levels: &[LevelUpdate],
    ) -> Result<UpdateOutcome, BookError> {
        self.state.check_instrument(exchange, instrument)?;
        let BookStatus::Live { last_applied } = self.state.status else {
            return Err(BookError::SnapshotRequired);
        };
        let result = if first > last {
            Err(BookError::InvalidSequenceRange)
        } else if last <= last_applied {
            return Ok(UpdateOutcome::IgnoredOldSequence);
        } else if first.0 > last_applied.0 + 1 {
            Err(BookError::SequenceGap {
                expected: SourceSequence(last_applied.0 + 1),
                received: first,
            })
        } else {
            self.depth.apply_range(levels)
        };
        if let Err(error) = result {
            self.mark_stale();
            return Err(error);
        }
        self.state.status = BookStatus::Live { last_applied: last };
        Ok(UpdateOutcome::Applied)
    }

    /// Return the last applied quantity at this price. Check status before using it as live data.
    pub fn quantity_at(&self, side: Side, price: Price) -> Option<Quantity> {
        self.depth.side(side).get(&price).copied()
    }

    /// Iterate from the best to the worst price on one side.
    /// A stale book still exposes the last applied depth.
    pub fn levels(&self, side: Side) -> impl Iterator<Item = (Price, Quantity)> + '_ {
        let mut levels = self.depth.side(side).iter();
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
}

impl MapDepth {
    fn new(max_levels_per_side: NonZeroUsize) -> Self {
        Self {
            max_levels_per_side,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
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

    fn apply_range(&mut self, levels: &[LevelUpdate]) -> Result<(), BookError> {
        let mut bid_changes = BTreeMap::new();
        let mut ask_changes = BTreeMap::new();
        for level in levels {
            let changes = match level.side {
                Side::Buy => &mut bid_changes,
                Side::Sell => &mut ask_changes,
            };
            changes.insert(level.price(), level.quantity());
        }
        for (side, changes) in [(Side::Buy, &bid_changes), (Side::Sell, &ask_changes)] {
            let current = self.side(side);
            let mut added = 0;
            let mut removed = 0;
            for (price, quantity) in changes {
                match (current.contains_key(price), quantity.atoms() == 0) {
                    (false, false) => added += 1,
                    (true, true) => removed += 1,
                    _ => {}
                }
            }
            if added > self.max_levels_per_side.get() - (current.len() - removed) {
                return Err(BookError::CapacityExceeded(side));
            }
        }
        for (current, changes) in [(&mut self.bids, bid_changes), (&mut self.asks, ask_changes)] {
            for (price, _) in changes.iter().filter(|(_, quantity)| quantity.atoms() == 0) {
                current.remove(price);
            }
            for (price, quantity) in changes
                .into_iter()
                .filter(|(_, quantity)| quantity.atoms() != 0)
            {
                current.insert(price, quantity);
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
struct BookState {
    exchange: ExchangeId,
    instrument: InstrumentId,
    status: BookStatus,
}

impl BookState {
    fn new(exchange: ExchangeId, instrument: InstrumentId) -> Self {
        Self {
            exchange,
            instrument,
            status: BookStatus::AwaitingSnapshot,
        }
    }

    fn validate_snapshot(&self, snapshot: Snapshot<'_>) -> Result<(), BookError> {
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
        Ok(())
    }

    fn snapshot_installed(&mut self, sequence: SourceSequence) {
        self.status = BookStatus::Live {
            last_applied: sequence,
        };
    }

    fn apply(
        &mut self,
        event: &Event,
        apply_level: impl FnOnce(LevelUpdate) -> Result<(), BookError>,
    ) -> Result<UpdateOutcome, BookError> {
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
                    apply_level(level)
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
}
