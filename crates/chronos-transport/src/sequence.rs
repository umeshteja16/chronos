use chronos_core::SourceSequence;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SequenceStatus {
    Unsequenced,
    First,
    InOrder,
    Gap { missing: u64 },
    Duplicate,
    OutOfOrder,
    OutsideWindow,
}

/// Classifies arrivals for one logical source stream using a 64-sequence window.
#[derive(Debug, Default)]
pub struct SequenceTracker {
    highest: Option<SourceSequence>,
    // Bit zero marks the highest sequence. Higher bits mark earlier arrivals.
    seen: u64,
}

impl SequenceTracker {
    /// Observe a message in arrival order. Use a fresh tracker for a source reset.
    pub fn observe(&mut self, sequence: Option<SourceSequence>) -> SequenceStatus {
        let Some(sequence) = sequence else {
            return SequenceStatus::Unsequenced;
        };
        let Some(highest) = self.highest else {
            self.highest = Some(sequence);
            self.seen = 1;
            return SequenceStatus::First;
        };

        if sequence > highest {
            let advance = sequence.0 - highest.0;
            self.seen = if advance < u64::BITS.into() {
                (self.seen << advance) | 1
            } else {
                1
            };
            self.highest = Some(sequence);
            return if advance == 1 {
                SequenceStatus::InOrder
            } else {
                SequenceStatus::Gap {
                    missing: advance - 1,
                }
            };
        }

        let age = highest.0 - sequence.0;
        if age >= u64::BITS.into() {
            return SequenceStatus::OutsideWindow;
        }
        let bit = 1 << age;
        if self.seen & bit != 0 {
            return SequenceStatus::Duplicate;
        }
        self.seen |= bit;
        SequenceStatus::OutOfOrder
    }
}
