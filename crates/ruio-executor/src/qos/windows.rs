//! The classes on Windows: a thread's priority, its background mode, and
//! whether Windows throttles its work to save power, at EcoQoS.

use std::ffi::c_void;
use std::io;
use std::ptr;

use super::Qos;

/// `THREAD_POWER_THROTTLING_STATE`: which of the ways of saving power on a
/// thread's work a call decides, `control`, and which of those it turns on,
/// `state`; Windows decides the rest itself.
#[repr(C)]
struct PowerThrottling {
    /// `Version`: [`POWER_THROTTLING_VERSION`].
    version: u32,
    /// `ControlMask`.
    control: u32,
    /// `StateMask`.
    state: u32,
}

/// `THREAD_POWER_THROTTLING_CURRENT_VERSION`.
const POWER_THROTTLING_VERSION: u32 = 1;

/// `THREAD_POWER_THROTTLING_EXECUTION_SPEED`: running the thread on the
/// efficient cores, at an efficient speed, which is EcoQoS.
const EXECUTION_SPEED: u32 = 1;

/// `ThreadPowerThrottling`: the thread information that is a
/// [`PowerThrottling`].
const THREAD_POWER_THROTTLING: i32 = 3;

/// `THREAD_PRIORITY_NORMAL`, `THREAD_PRIORITY_ABOVE_NORMAL` and
/// `THREAD_PRIORITY_HIGHEST`: a thread's priority over the others of its
/// process.
const NORMAL: i32 = 0;
const ABOVE_NORMAL: i32 = 1;
const HIGHEST: i32 = 2;

/// `THREAD_MODE_BACKGROUND_BEGIN` and `THREAD_MODE_BACKGROUND_END`: a
/// thread's lowest priority for the processor, the disk and memory, and its
/// priorities from before it.
const BACKGROUND_BEGIN: i32 = 0x0001_0000;
const BACKGROUND_END: i32 = 0x0002_0000;

/// `ERROR_THREAD_MODE_ALREADY_BACKGROUND` and
/// `ERROR_THREAD_MODE_NOT_BACKGROUND`: what entering background mode fails
/// with in it, and leaving it out of it.
const ALREADY_BACKGROUND: i32 = 400;
const NOT_BACKGROUND: i32 = 401;

#[link(name = "kernel32")]
unsafe extern "system" {
    /// A pseudo-handle of the calling thread, which is not closed.
    safe fn GetCurrentThread() -> *mut c_void;

    /// Sets `thread`'s priority, or enters or leaves background mode.
    /// False on failure.
    safe fn SetThreadPriority(thread: *mut c_void, priority: i32) -> i32;

    /// Sets what `class` names of `thread` to the `size` bytes of
    /// `information`. False on failure.
    fn SetThreadInformation(
        thread: *mut c_void,
        class: i32,
        information: *const c_void,
        size: u32,
    ) -> i32;
}

/// Puts the calling thread, which ruio last put in `from`, in `to`.
///
/// Background mode is entered and left by itself, which a thread already
/// in the mode it asks for, as one the program put there, takes as done.
/// Where Windows does not throttle threads, before Windows 10's version
/// 1709, the classes differ in priority alone.
pub(super) fn enter(to: Qos, from: Qos) -> io::Result<()> {
    match (from, to) {
        (Qos::Background, Qos::Background) => {}
        (_, Qos::Background) => set_priority(BACKGROUND_BEGIN, Some(ALREADY_BACKGROUND))?,
        (Qos::Background, _) => {
            set_priority(BACKGROUND_END, Some(NOT_BACKGROUND))?;
            set_priority(priority(to), None)?;
        }
        _ => set_priority(priority(to), None)?,
    }
    throttle(to);
    Ok(())
}

/// The calling thread's priority among the others of its process at
/// `qos`, but for [`Qos::Background`], which background mode sets.
fn priority(qos: Qos) -> i32 {
    match qos {
        Qos::UserInteractive => HIGHEST,
        Qos::UserInitiated => ABOVE_NORMAL,
        Qos::Default | Qos::Utility | Qos::Background => NORMAL,
    }
}

/// Sets the calling thread's priority, or its mode, to `priority`, which
/// failing with the error `done` leaves as done.
fn set_priority(priority: i32, done: Option<i32>) -> io::Result<()> {
    if SetThreadPriority(GetCurrentThread(), priority) != 0 {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    match done {
        Some(done) if error.raw_os_error() == Some(done) => Ok(()),
        _ => Err(error),
    }
}

/// Has Windows run the calling thread's work at EcoQoS at a class it does
/// at, never throttle it at the classes the user waits on, and decide for
/// itself at the default class. A system that does not throttle threads
/// refuses, and runs the thread as it did.
fn throttle(qos: Qos) {
    let (control, state) = match qos {
        _ if qos.is_eco() => (EXECUTION_SPEED, EXECUTION_SPEED),
        Qos::Default => (0, 0),
        _ => (EXECUTION_SPEED, 0),
    };
    let throttling = PowerThrottling {
        version: POWER_THROTTLING_VERSION,
        control,
        state,
    };
    // SAFETY: the state is read during the call, which changes the calling
    // thread alone.
    unsafe {
        SetThreadInformation(
            GetCurrentThread(),
            THREAD_POWER_THROTTLING,
            ptr::from_ref(&throttling).cast(),
            size_of::<PowerThrottling>() as u32,
        )
    };
}
