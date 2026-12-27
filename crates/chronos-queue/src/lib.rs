//! A bounded ring buffer with one producer and one consumer.

use std::{collections::TryReserveError, error::Error, fmt};

use atomic::{
    AtomicBool, AtomicUsize,
    Ordering::{Acquire, Relaxed, Release},
};
use chronos_core::PipelineConfig;
#[cfg(test)]
use loom::sync::{Arc, atomic};
#[cfg(not(test))]
use std::sync::{Arc, atomic};

mod slot;

use slot::Slot;

/// The sending endpoint. Sending requires exclusive access to this handle.
pub struct Producer<T> {
    ring: Arc<Ring<T>>,
}

/// The receiving endpoint. Receiving requires exclusive access to this handle.
pub struct Consumer<T> {
    ring: Arc<Ring<T>>,
}

#[derive(Debug, Eq, PartialEq)]
pub enum PushError<T> {
    Full(T),
    Closed(T),
}

impl<T> fmt::Display for PushError<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Full(_) => "queue is full",
            Self::Closed(_) => "queue consumer is closed",
        })
    }
}

impl<T: fmt::Debug> Error for PushError<T> {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PopError {
    Empty,
    Closed,
}

impl fmt::Display for PopError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Empty => "queue is empty",
            Self::Closed => "queue producer is closed and all values have been drained",
        })
    }
}

impl Error for PopError {}

/// Reserve a ring with the configured queue capacity and return both endpoints.
/// The pipeline config's batch limit applies to callers draining the consumer.
pub fn channel<T>(config: PipelineConfig) -> Result<(Producer<T>, Consumer<T>), TryReserveError> {
    let capacity = config.queue_capacity();
    let mut slots = Vec::new();
    slots.try_reserve_exact(capacity)?;
    slots.resize_with(capacity, Slot::new);
    let ring = Arc::new(Ring {
        slots,
        mask: capacity - 1,
        write: Cursor::new(),
        read: Cursor::new(),
    });
    Ok((
        Producer {
            ring: Arc::clone(&ring),
        },
        Consumer { ring },
    ))
}

impl<T> Producer<T> {
    /// Sample the number of published values still in the queue.
    /// The consumer may advance while this method samples the cursors.
    pub fn queued_len(&self) -> usize {
        let write = self.ring.write.position.load(Relaxed);
        let read = self.ring.read.position.load(Acquire);
        write.wrapping_sub(read)
    }

    /// Send a value without waiting. Both error variants return ownership of the value.
    /// A send concurrent with consumer shutdown may succeed.
    #[allow(unsafe_code)]
    pub fn try_push(&mut self, value: T) -> Result<(), PushError<T>> {
        if self.ring.read.closed.load(Acquire) {
            return Err(PushError::Closed(value));
        }
        let write = self.ring.write.position.load(Relaxed);
        let read = self.ring.read.position.load(Acquire);
        if write.wrapping_sub(read) == self.ring.slots.len() {
            return Err(PushError::Full(value));
        }

        // SAFETY: Only this producer writes. The acquired read position confirms the
        // consumer has finished using the slot before the producer reuses it.
        unsafe { self.ring.slots[write & self.ring.mask].write(value) };
        self.ring
            .write
            .position
            .store(write.wrapping_add(1), Release);
        Ok(())
    }
}

impl<T> Consumer<T> {
    /// Receive a value without waiting. Buffered values are available after producer shutdown.
    #[allow(unsafe_code)]
    pub fn try_pop(&mut self) -> Result<T, PopError> {
        let read = self.ring.read.position.load(Relaxed);
        // Observe shutdown before checking for data so a closed queue includes the final publish.
        let closed = self.ring.write.closed.load(Acquire);
        let write = self.ring.write.position.load(Acquire);
        if read == write {
            return Err(if closed {
                PopError::Closed
            } else {
                PopError::Empty
            });
        }

        // SAFETY: Only this consumer reads. The acquired write position covers this
        // initialized slot, which the producer cannot reuse until read is published.
        let value = unsafe { self.ring.slots[read & self.ring.mask].take() };
        self.ring.read.position.store(read.wrapping_add(1), Release);
        Ok(value)
    }
}

impl<T> Drop for Producer<T> {
    fn drop(&mut self) {
        self.ring.write.closed.store(true, Release);
    }
}

impl<T> Drop for Consumer<T> {
    fn drop(&mut self) {
        self.ring.read.closed.store(true, Release);
    }
}

#[repr(align(64))]
struct Cursor {
    position: AtomicUsize,
    closed: AtomicBool,
}

impl Cursor {
    fn new() -> Self {
        Self {
            position: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
        }
    }
}

struct Ring<T> {
    slots: Vec<Slot<T>>,
    mask: usize,
    write: Cursor,
    read: Cursor,
}

impl<T> Drop for Ring<T> {
    #[allow(unsafe_code)]
    fn drop(&mut self) {
        // The final Arc drop synchronizes with the other endpoint's drop.
        let mut read = self.read.position.load(Relaxed);
        let write = self.write.position.load(Relaxed);
        while read != write {
            // SAFETY: Both endpoints are gone and the remaining range is initialized.
            unsafe { self.slots[read & self.mask].drop_pending() };
            read = read.wrapping_add(1);
        }
    }
}

#[cfg(test)]
mod loom_tests;
