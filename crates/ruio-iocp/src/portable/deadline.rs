//! A one-shot cancellation request independent of the thread polling a
//! portable operation. Its completion is still the operation's own event.

use std::ffi::c_void;
use std::io;
use std::os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, OwnedHandle};
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::sys;

pub(super) struct Deadline {
    // Drain the callback before dropping its context and issuing handle.
    timer: Option<Timer>,
    target: Arc<Target>,
}

struct Target {
    file: OwnedHandle,
    overlapped: *mut sys::Overlapped,
    /// Expiry and a pending submission each arrive once. The second can
    /// cancel: before submission CancelIoEx could simply miss the request.
    arrived: AtomicBool,
    requested: AtomicBool,
}

// SAFETY: the pointer identifies one stable request until the timer has
// drained. Neither this type nor its callback dereferences the pointer
// or accesses the caller's buffer.
unsafe impl Send for Target {}
// SAFETY: CancelIoEx can be called from another thread and the only
// mutable Rust state the callback shares is atomic.
unsafe impl Sync for Target {}

impl Target {
    fn pending_or_expired(&self) {
        if !self.arrived.swap(true, Ordering::AcqRel) {
            return;
        }
        // SAFETY: the request was issued on this handle, which the target
        // owns. Its OVERLAPPED cannot be reused before callback rundown.
        if unsafe { sys::CancelIoEx(self.file.as_raw_handle(), self.overlapped) } != 0 {
            self.requested.store(true, Ordering::Release);
        }
    }
}

unsafe extern "system" fn expire(_: *mut c_void, context: *mut c_void, _: *mut c_void) {
    // SAFETY: Deadline keeps this Arc allocation alive through rundown.
    unsafe { &*context.cast::<Target>() }.pending_or_expired();
}

struct Timer(*mut c_void);

// SAFETY: a thread-pool timer may be armed and torn down on any thread.
unsafe impl Send for Timer {}

impl Drop for Timer {
    fn drop(&mut self) {
        // SAFETY: disarming our live timer stops new callbacks.
        unsafe { sys::SetThreadpoolTimer(self.0, ptr::null(), 0, 0) };
        // SAFETY: cancel queued callbacks and wait for running ones
        // before freeing their target. The callback never waits on us.
        unsafe { sys::WaitForThreadpoolTimerCallbacks(self.0, 1) };
        // SAFETY: we own the timer and no callback can still use it.
        unsafe { sys::CloseThreadpoolTimer(self.0) };
    }
}

impl Deadline {
    /// Arm a relative deadline just before issuing I/O. Windows measures
    /// the whole interval on one timer, including time in the issuing call.
    ///
    /// # Safety
    ///
    /// Issue the request on `file()` using `overlapped` and call `pending`
    /// exactly once if it pends. The OVERLAPPED must stay allocated and
    /// must not name another operation until this deadline is dropped,
    /// even when the future is detached or forgotten.
    pub(super) unsafe fn new(
        file: BorrowedHandle<'_>,
        overlapped: *mut sys::Overlapped,
        duration: Duration,
    ) -> io::Result<Self> {
        // A forgotten future cannot keep its original borrowed handle
        // open. Issue and cancel through the same owned duplicate.
        let target = Arc::new(Target {
            file: file.try_clone_to_owned()?,
            overlapped,
            arrived: AtomicBool::new(false),
            requested: AtomicBool::new(false),
        });
        if duration.is_zero() {
            target.pending_or_expired();
            return Ok(Self {
                timer: None,
                target,
            });
        }
        let due = sys::relative_due(duration);
        // SAFETY: the timer gets a stable context and is not armed yet.
        let raw = unsafe {
            sys::CreateThreadpoolTimer(expire, Arc::as_ptr(&target).cast_mut().cast(), ptr::null())
        };
        if raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the timer and callback target are live. Windows copies
        // the due time and a zero period schedules only one call.
        unsafe { sys::SetThreadpoolTimer(raw, &due, 0, 0) };
        Ok(Self {
            timer: Some(Timer(raw)),
            target,
        })
    }

    pub(super) fn file(&self) -> BorrowedHandle<'_> {
        self.target.file.as_handle()
    }

    pub(super) fn pending(&self) {
        self.target.pending_or_expired();
    }

    pub(super) fn cancelled(self) -> bool {
        // Cancellation can complete the I/O before CancelIoEx itself
        // returns. Read its verdict only after joining the callback.
        drop(self.timer);
        self.target.requested.load(Ordering::Acquire)
    }
}
