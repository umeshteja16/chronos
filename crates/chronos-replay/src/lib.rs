//! Deterministic event replay on a virtual clock.

use std::{error::Error, fmt, io, iter::FusedIterator, num::NonZeroU64};

use chronos_core::{Event, RecordingSequence, Timestamp};

/// The ratio of recording time to virtual elapsed time.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PlaybackRate {
    numerator: NonZeroU64,
    denominator: NonZeroU64,
}

impl PlaybackRate {
    pub const NORMAL: Self = Self::new(NonZeroU64::MIN, NonZeroU64::MIN);

    pub const fn new(numerator: NonZeroU64, denominator: NonZeroU64) -> Self {
        Self {
            numerator,
            denominator,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReplayEvent {
    pub elapsed_ns: u128,
    pub event: Event,
}

#[derive(Debug)]
pub enum ReplayError {
    Read(io::Error),
    RecordingOrder {
        previous: (Timestamp, RecordingSequence),
        current: (Timestamp, RecordingSequence),
    },
}

impl fmt::Display for ReplayError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Read(error) => write!(formatter, "cannot read replay input: {error}"),
            Self::RecordingOrder {
                previous: (Timestamp(previous_time), RecordingSequence(previous_sequence)),
                current: (Timestamp(current_time), RecordingSequence(current_sequence)),
            } => write!(
                formatter,
                "recording key ({current_time}, {current_sequence}) must follow ({previous_time}, {previous_sequence}) in replay",
            ),
        }
    }
}

impl Error for ReplayError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Read(error) => Some(error),
            Self::RecordingOrder { .. } => None,
        }
    }
}

/// Stream validated events in recording order using virtual timestamps.
/// The first event starts at zero. The iterator stops on the first error.
pub struct Replay<I> {
    input: I,
    rate: PlaybackRate,
    start: Option<Timestamp>,
    last: Option<(Timestamp, RecordingSequence)>,
    done: bool,
}

impl<I> Replay<I> {
    pub fn new(input: I, rate: PlaybackRate) -> Self {
        Self {
            input,
            rate,
            start: None,
            last: None,
            done: false,
        }
    }
}

impl<I: Iterator<Item = io::Result<Event>>> Iterator for Replay<I> {
    type Item = Result<ReplayEvent, ReplayError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let event = match self.input.next() {
            Some(Ok(event)) => event,
            Some(Err(error)) => {
                self.done = true;
                return Some(Err(ReplayError::Read(error)));
            }
            None => {
                self.done = true;
                return None;
            }
        };

        let current = event.header.recording_key();
        if let Some(previous) = self.last
            && current <= previous
        {
            self.done = true;
            return Some(Err(ReplayError::RecordingOrder { previous, current }));
        }
        self.last = Some(current);
        let now = event.header.receive_time;
        let start = self.start.get_or_insert(now);
        let elapsed = u128::from(now.0 - start.0);
        let elapsed_ns = elapsed * u128::from(self.rate.denominator.get())
            / u128::from(self.rate.numerator.get());
        Some(Ok(ReplayEvent { elapsed_ns, event }))
    }
}

impl<I: Iterator<Item = io::Result<Event>>> FusedIterator for Replay<I> {}
