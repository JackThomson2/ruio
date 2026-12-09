//! A bounded queue of whole workout sensor batches. When processing falls
//! behind, the producer drops the incoming batch rather than blocking the
//! sensor callback or discarding part of the batch.

use std::num::NonZeroU16;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use ruio_sync::mpsc::{self, TrySendError};

#[cfg(target_os = "watchos")]
mod watchos;
#[cfg(target_os = "watchos")]
pub use watchos::{Recording, StartError};

/// One accelerometer reading in the watch's coordinate system.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Acceleration {
    /// Core Motion timestamp in seconds, not a wall-clock date.
    pub timestamp: f64,
    /// Acceleration along the x axis, in units of gravity.
    pub x: f64,
    /// Acceleration along the y axis, in units of gravity.
    pub y: f64,
    /// Acceleration along the z axis, in units of gravity.
    pub z: f64,
}

/// Why native batch delivery stopped. A normal stop is not an error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchError {
    /// The workout stopped running before registration or during delivery.
    WorkoutNotRunning,
    /// Delivering a batch (including waking its consumer) panicked.
    CallbackPanicked,
    /// Core Motion reported an `NSError`.
    CoreMotion {
        /// The error domain.
        domain: String,
        /// The error code within that domain.
        code: isize,
    },
}

#[derive(Debug, Default)]
struct Status {
    dropped: AtomicUsize,
    error: OnceLock<BatchError>,
}

/// The input held by the motion callback.
#[derive(Debug)]
pub struct Input {
    tx: mpsc::Sender<Box<[Acceleration]>>,
    status: Arc<Status>,
}

/// Accelerometer samples in framework sample order, one owned slice per batch.
#[derive(Debug)]
pub struct Batches {
    /// Closes after the producer stops and the last admitted batch is read.
    pub receiver: mpsc::Receiver<Box<[Acceleration]>>,
    status: Arc<Status>,
}

impl Batches {
    /// Number of entire batches refused because the queue was full. The
    /// count saturates and remains readable after the producer stops.
    pub fn dropped_batches(&self) -> usize {
        self.status.dropped.load(Ordering::Relaxed)
    }

    /// The terminal native error, if any. Check this after draining the
    /// receiver to distinguish a normal stop from a failure, even after an overrun.
    pub fn error(&self) -> Option<&BatchError> {
        self.status.error.get()
    }
}

impl Input {
    /// Returns false to detach the native source. Application wakers cannot
    /// unwind out through the Core Motion handler.
    #[cfg(any(test, target_os = "watchos"))]
    fn receive(&self, copy: impl FnOnce() -> Box<[Acceleration]>) -> bool {
        match crate::callback::run(|| self.try_push_with(copy)) {
            Some(result) => !matches!(result, Err(TrySendError::Closed(()))),
            None => {
                let _ = self.status.error.set(BatchError::CallbackPanicked);
                false
            }
        }
    }

    /// Copies a framework batch only after reserving a place for it.
    /// `Closed` is a signal to stop producing, not an overrun.
    pub fn try_push_with(
        &self,
        copy: impl FnOnce() -> Box<[Acceleration]>,
    ) -> Result<(), TrySendError<()>> {
        match self.tx.try_reserve() {
            Ok(permit) => {
                permit.send(copy());
                Ok(())
            }
            Err(error) => {
                if matches!(error, TrySendError::Full(())) {
                    let _ = self.status.dropped.fetch_update(
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                        |n| n.checked_add(1),
                    );
                }
                Err(error)
            }
        }
    }
}

/// Connect a sensor callback to its consumer. Capacity is in *batches*, not
/// samples; use one slot for a consumer that cannot afford to accumulate lag.
pub fn channel(capacity: NonZeroU16) -> (Input, Batches) {
    let (tx, receiver) = mpsc::channel(usize::from(capacity.get()));
    let status = Arc::<Status>::default();
    (
        Input {
            tx,
            status: Arc::clone(&status),
        },
        Batches { receiver, status },
    )
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::pin;
    use std::task::{Context, Wake, Waker};

    use super::*;

    #[test]
    fn a_panicking_waker_ends_delivery_without_unwinding_into_the_sdk() {
        struct PanicOnWake;
        impl Wake for PanicOnWake {
            fn wake(self: Arc<Self>) {
                panic!("foreign waker");
            }
        }

        let (input, mut batches) = channel(NonZeroU16::MIN);
        let waker = Waker::from(Arc::new(PanicOnWake));
        let mut read = pin!(batches.receiver.recv());
        assert!(
            read.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert!(!input.receive(|| Box::new([])));
        assert_eq!(
            input.status.error.get(),
            Some(&BatchError::CallbackPanicked)
        );
    }
}
