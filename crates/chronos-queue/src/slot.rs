#![allow(unsafe_code)]

use std::{cell::UnsafeCell, mem::MaybeUninit};

pub(super) struct Slot<T>(UnsafeCell<MaybeUninit<T>>);

// SAFETY: The ring exclusively assigns slot access to one endpoint at a time and
// synchronizes each handoff. Values are moved between endpoints without sharing references.
unsafe impl<T: Send> Sync for Slot<T> {}

impl<T> Slot<T> {
    pub(super) fn new() -> Self {
        Self(UnsafeCell::new(MaybeUninit::uninit()))
    }

    // The caller must have exclusive access to an uninitialized slot.
    pub(super) unsafe fn write(&self, value: T) {
        // SAFETY: The caller owns this slot and it contains no live value.
        unsafe { (*self.0.get()).write(value) };
    }

    // The caller must have exclusive access to an initialized slot.
    pub(super) unsafe fn take(&self) -> T {
        // SAFETY: The caller owns this slot and its value is initialized.
        unsafe { (*self.0.get()).assume_init_read() }
    }

    // The caller must have an initialized slot.
    pub(super) unsafe fn drop_pending(&mut self) {
        // SAFETY: The caller owns this slot and its value is initialized.
        unsafe { self.0.get_mut().assume_init_drop() };
    }
}
