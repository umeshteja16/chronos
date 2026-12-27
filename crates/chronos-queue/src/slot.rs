#![allow(unsafe_code)]

#[cfg(test)]
use loom::cell::UnsafeCell;
#[cfg(not(test))]
use std::cell::UnsafeCell;
use std::mem::MaybeUninit;

pub(super) struct Slot<T>(UnsafeCell<MaybeUninit<T>>);

// SAFETY: The ring exclusively assigns slot access to one endpoint at a time and
// synchronizes each handoff. Values are moved between endpoints without sharing references.
unsafe impl<T: Send> Sync for Slot<T> {}

impl<T> Slot<T> {
    pub(super) fn new() -> Self {
        Self(UnsafeCell::new(MaybeUninit::uninit()))
    }

    fn with_mut<R>(&self, access: impl FnOnce(*mut MaybeUninit<T>) -> R) -> R {
        #[cfg(test)]
        {
            self.0.with_mut(access)
        }
        #[cfg(not(test))]
        {
            access(self.0.get())
        }
    }

    // The caller must have exclusive access to an uninitialized slot.
    pub(super) unsafe fn write(&self, value: T) {
        // SAFETY: The caller owns this slot and it contains no live value.
        self.with_mut(|slot| {
            unsafe { (*slot).write(value) };
        });
    }

    // The caller must have exclusive access to an initialized slot.
    pub(super) unsafe fn take(&self) -> T {
        // SAFETY: The caller owns this slot and its value is initialized.
        self.with_mut(|slot| unsafe { (*slot).assume_init_read() })
    }

    // The caller must have an initialized slot.
    pub(super) unsafe fn drop_pending(&mut self) {
        // SAFETY: The caller owns this slot and its value is initialized.
        self.with_mut(|slot| unsafe { (*slot).assume_init_drop() });
    }
}
