use std::{collections::TryReserveError, mem, num::NonZeroUsize};

use chronos_core::{Event, ExchangeId, InstrumentId, LevelUpdate, Price, Quantity, Side};

use crate::{BookError, BookState, BookStatus, Snapshot, UpdateOutcome};

type Level = (Price, Quantity);

/// A bounded L2 book with contiguous, price-ordered storage on each side.
#[derive(Debug)]
pub struct PriceLadder {
    state: BookState,
    max_levels_per_side: usize,
    depth: Depth,
    snapshot_buffer: Depth,
}

impl PriceLadder {
    /// Reserve storage for live depth and an incoming snapshot.
    ///
    /// Returns an error if the requested storage cannot be reserved.
    pub fn new(
        exchange: ExchangeId,
        instrument: InstrumentId,
        max_levels_per_side: NonZeroUsize,
    ) -> Result<Self, TryReserveError> {
        let capacity = max_levels_per_side.get();
        Ok(Self {
            state: BookState::new(exchange, instrument),
            max_levels_per_side: capacity,
            depth: Depth::new(capacity)?,
            snapshot_buffer: Depth::new(capacity)?,
        })
    }

    pub const fn status(&self) -> BookStatus {
        self.state.status
    }

    /// Validate a snapshot in reserved storage before publishing its depth.
    pub fn install_snapshot(&mut self, snapshot: Snapshot<'_>) -> Result<(), BookError> {
        self.state.validate_snapshot(snapshot)?;
        self.snapshot_buffer.bids.clear();
        self.snapshot_buffer.asks.clear();
        for level in snapshot.levels {
            let side = level.side;
            let price = level.price();
            let quantity = level.quantity();
            if quantity.atoms() == 0 {
                return Err(BookError::ZeroSnapshotQuantity { side, price });
            }
            let levels = self.snapshot_buffer.side_mut(side);
            let Err(index) = levels.binary_search_by_key(&price, |&(price, _)| price) else {
                return Err(BookError::DuplicateSnapshotLevel { side, price });
            };
            insert(
                levels,
                self.max_levels_per_side,
                side,
                index,
                (price, quantity),
            )?;
        }
        mem::swap(&mut self.depth, &mut self.snapshot_buffer);
        self.state.snapshot_installed(snapshot.sequence);
        Ok(())
    }

    /// Apply one normalized event from a feed with consecutive L2 source sequences.
    pub fn apply(&mut self, event: &Event) -> Result<UpdateOutcome, BookError> {
        self.state.apply(event, |level| {
            self.depth.apply(level, self.max_levels_per_side)
        })
    }

    /// Return the last applied quantity at this price. Check status before using it as live data.
    pub fn quantity_at(&self, side: Side, price: Price) -> Option<Quantity> {
        let levels = self.depth.side(side);
        let index = levels
            .binary_search_by_key(&price, |&(price, _)| price)
            .ok()?;
        Some(levels[index].1)
    }

    /// Iterate from the best to the worst price on one side.
    pub fn levels(&self, side: Side) -> impl Iterator<Item = (Price, Quantity)> + '_ {
        let mut levels = self.depth.side(side).iter().copied();
        std::iter::from_fn(move || match side {
            Side::Buy => levels.next_back(),
            Side::Sell => levels.next(),
        })
    }

    pub fn best_bid(&self) -> Option<(Price, Quantity)> {
        self.depth.bids.last().copied()
    }

    pub fn best_ask(&self) -> Option<(Price, Quantity)> {
        self.depth.asks.first().copied()
    }
}

#[derive(Debug)]
struct Depth {
    bids: Vec<Level>,
    asks: Vec<Level>,
}

impl Depth {
    fn new(capacity: usize) -> Result<Self, TryReserveError> {
        let mut bids = Vec::new();
        let mut asks = Vec::new();
        bids.try_reserve_exact(capacity)?;
        asks.try_reserve_exact(capacity)?;
        Ok(Self { bids, asks })
    }

    fn side(&self, side: Side) -> &[Level] {
        match side {
            Side::Buy => &self.bids,
            Side::Sell => &self.asks,
        }
    }

    fn side_mut(&mut self, side: Side) -> &mut Vec<Level> {
        match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        }
    }

    fn apply(&mut self, level: LevelUpdate, capacity: usize) -> Result<(), BookError> {
        let side = level.side;
        let price = level.price();
        let quantity = level.quantity();
        let levels = self.side_mut(side);
        let deleting = quantity.atoms() == 0;
        match levels.binary_search_by_key(&price, |&(price, _)| price) {
            Ok(index) if deleting => {
                levels.remove(index);
            }
            Ok(index) => levels[index].1 = quantity,
            Err(_) if deleting => {}
            Err(index) => insert(levels, capacity, side, index, (price, quantity))?,
        }
        Ok(())
    }
}

fn insert(
    levels: &mut Vec<Level>,
    capacity: usize,
    side: Side,
    index: usize,
    quote: Level,
) -> Result<(), BookError> {
    if levels.len() == capacity {
        return Err(BookError::CapacityExceeded(side));
    }
    levels.insert(index, quote);
    Ok(())
}
