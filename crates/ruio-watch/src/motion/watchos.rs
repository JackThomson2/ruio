use std::ffi::{CStr, c_char, c_int, c_void};
use std::fmt;
use std::num::NonZeroU16;
use std::ptr::{self, NonNull};

use super::{Acceleration, BatchError, Batches, Input, channel};

#[link(name = "Foundation", kind = "framework")]
#[link(name = "CoreMotion", kind = "framework")]
#[link(name = "HealthKit", kind = "framework")]
unsafe extern "C" {
    fn ruio_watch_motion_start(
        workout: *mut c_void,
        health_store: *mut c_void,
        context: *mut c_void,
        registration: *mut *mut c_void,
    ) -> c_int;
    fn ruio_watch_motion_stop(registration: *mut c_void);
    fn ruio_watch_motion_copy(batch: *const c_void, samples: *mut Acceleration);
}

/// Why Core Motion was not started.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartError {
    /// The batched API is not available in this SDK or OS.
    Unavailable,
    /// This watch does not support batched accelerometer updates.
    Unsupported,
    /// The session is mirrored, not a local workout.
    WorkoutNotLocal,
    /// The session is not running.
    WorkoutNotRunning,
    /// The app is not authorized to share workouts with HealthKit.
    WorkoutNotAuthorized,
    /// Motion access was denied or restricted.
    MotionNotAuthorized,
    /// The watch app has no `NSMotionUsageDescription`.
    MissingUsageDescription,
}

impl fmt::Display for StartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Unavailable => "the batched Core Motion API is unavailable",
            Self::Unsupported => "batched accelerometer updates are unsupported",
            Self::WorkoutNotLocal => "the workout session is not local",
            Self::WorkoutNotRunning => "the workout session is not running",
            Self::WorkoutNotAuthorized => "HealthKit workout sharing is not authorized",
            Self::MotionNotAuthorized => "batched motion access is not authorized",
            Self::MissingUsageDescription => "NSMotionUsageDescription is missing",
        })
    }
}

impl std::error::Error for StartError {}

/// A running batched accelerometer subscription for an app-owned workout.
///
/// Dropping the recording disconnects the input and schedules Core Motion
/// teardown. It does not pause or end the workout.
#[must_use = "dropping the recording stops batch delivery"]
#[derive(Debug)]
pub struct Recording {
    registration: Registration,
    batches: Batches,
}

#[derive(Debug)]
struct Registration(NonNull<c_void>);

// SAFETY: The retained native handle has no thread affinity. It synchronizes
// detachment with callbacks and serializes Core Motion start and stop.
unsafe impl Send for Registration {}

impl Drop for Registration {
    fn drop(&mut self) {
        // SAFETY: This is the unique owning handle transferred by a successful start.
        unsafe { ruio_watch_motion_stop(self.0.as_ptr()) };
    }
}

impl Recording {
    /// Request batch delivery once the app's local workout session is running.
    ///
    /// `capacity` counts whole batches. Keep the recording while reading and
    /// stop or drop it when the app's HealthKit delegate reports that the
    /// workout is no longer running. A paused workout needs a new recording
    /// after it resumes. Native registration is asynchronous; any failure
    /// reported after the initial checks is available through [`Batches::error`].
    /// Initial motion permission may be requested by the OS.
    ///
    /// # Safety
    ///
    /// `workout` must point to a live `HKWorkoutSession` owned by this app, and
    /// `health_store` to the live `HKHealthStore` associated with that session.
    /// Both must stay valid until this call returns. The adapter retains the
    /// session while subscribed and does not take ownership of either argument.
    pub unsafe fn start(
        workout: *mut c_void,
        health_store: *mut c_void,
        capacity: NonZeroU16,
    ) -> Result<Self, StartError> {
        let (input, batches) = channel(capacity);
        let context = Box::into_raw(Box::new(input));
        let mut registration = ptr::null_mut();
        // SAFETY: The caller vouches for both Objective-C objects. The context
        // is transferred only on success; registration is a valid out pointer.
        let status = unsafe {
            ruio_watch_motion_start(workout, health_store, context.cast(), &mut registration)
        };
        let Some(registration) = NonNull::new(registration) else {
            // SAFETY: On failure native code did not take the box or call back.
            drop(unsafe { Box::from_raw(context) });
            return Err(match status {
                2 => StartError::Unsupported,
                3 => StartError::WorkoutNotLocal,
                4 => StartError::WorkoutNotRunning,
                5 => StartError::WorkoutNotAuthorized,
                6 => StartError::MotionNotAuthorized,
                7 => StartError::MissingUsageDescription,
                _ => StartError::Unavailable,
            });
        };

        Ok(Self {
            registration: Registration(registration),
            batches,
        })
    }

    /// Read batches and inspect overrun and terminal error status.
    pub fn batches(&mut self) -> &mut Batches {
        &mut self.batches
    }

    /// Disconnect the input, schedule native teardown, and return the queue
    /// for draining. A callback already in flight may finish enqueuing data.
    pub fn stop(self) -> Batches {
        drop(self.registration);
        self.batches
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ruio_watch_motion_batch(
    context: *const Input,
    batch: *const c_void,
    count: usize,
) -> bool {
    // SAFETY: The native callback holds the sink that owns the box throughout
    // this call, even if a receiver's waker synchronously stops the recording.
    let input = unsafe { &*context };
    input.receive(|| {
        let mut samples = Box::new_uninit_slice(count);
        // SAFETY: `batch` is a borrowed immutable NSArray of `count` readings.
        // Native code writes each reading to the allocated destination.
        unsafe { ruio_watch_motion_copy(batch, samples.as_mut_ptr().cast()) };
        // SAFETY: The copy initialized every element.
        unsafe { samples.assume_init() }
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ruio_watch_motion_error(
    context: *const Input,
    domain: *const c_char,
    code: isize,
) {
    // SAFETY: Native code owns the detached sink until this call returns.
    let input = unsafe { &*context };
    let error = if domain.is_null() {
        BatchError::WorkoutNotRunning
    } else {
        // SAFETY: Native code keeps the NUL-terminated domain alive for this call.
        let domain = unsafe { CStr::from_ptr(domain) };
        BatchError::CoreMotion {
            domain: domain.to_string_lossy().into_owned(),
            code,
        }
    };
    let _ = input.status.error.set(error);
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ruio_watch_motion_release(context: *mut Input) {
    // SAFETY: The native sink releases the box exactly once in dealloc.
    let _ = crate::callback::run(|| drop(unsafe { Box::from_raw(context) }));
}
