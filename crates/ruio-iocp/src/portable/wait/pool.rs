//! A one-shot system-pool wait relaying a signal to its selected IOCP.
//! No task runs on the callback thread on the normal delivery path.

use std::ffi::c_void;
use std::io;
use std::os::windows::io::{AsRawHandle, BorrowedHandle, OwnedHandle};
use std::ptr::{self, NonNull};
use std::sync::{Arc, Mutex, OnceLock};

use super::{Retraction, lock};
use crate::engine::{SIGNALED, Shared};
use crate::sys;

#[derive(Default)]
pub(super) struct Pool {
    arm: Mutex<Option<Arm>>,
    #[cfg(test)]
    callback: Option<sys::WaitCallback>,
}

/// Rundown precedes release of the target handle and callback context.
struct Arm {
    wait: Wait,
    target: OwnedHandle,
    context: Arc<Context>,
    joined: bool,
}

struct Context {
    port: Arc<Shared>,
    key: usize,
    /// Set before the callback returns or disassociates. An error signifies
    /// that no packet was queued, so shutdown must not wait for one.
    delivery: OnceLock<Result<(), i32>>,
}

struct Wait(NonNull<c_void>);

// SAFETY: a pool wait can be disarmed, joined and closed from any thread.
unsafe impl Send for Wait {}

impl Drop for Wait {
    fn drop(&mut self) {
        // SAFETY: the arm is unset, or its callback has been drained.
        unsafe { sys::CloseThreadpoolWait(self.0.as_ptr()) };
    }
}

impl Arm {
    fn stop(&mut self, cancel_queued: bool) {
        if self.joined {
            return;
        }
        // SAFETY: disarm first so no new callback can start. A null
        // target leaves the wait unset and is not a zero-time wait.
        unsafe { sys::SetThreadpoolWait(self.wait.0.as_ptr(), ptr::null_mut(), ptr::null()) };
        // SAFETY: no associated callback takes a ruio lock or calls a
        // waker. This joins only a bounded post, never the target.
        unsafe {
            sys::WaitForThreadpoolWaitCallbacks(self.wait.0.as_ptr(), i32::from(cancel_queued))
        };
        self.joined = true;
    }
}

impl Drop for Arm {
    fn drop(&mut self) {
        // Applies even when a final drain is abandoned. In particular,
        // never close the duplicate while the pool could still wait on it.
        self.stop(true);
    }
}

impl Pool {
    /// True if already signaled. Checking the type before even probing
    /// is essential: a Win32 mutex wait would acquire it on this thread;
    /// passing it to SetThreadpoolWait raises a process exception.
    pub(super) fn associate(
        &self,
        port: &Arc<Shared>,
        target: BorrowedHandle<'_>,
        key: usize,
    ) -> io::Result<bool> {
        let target = target.try_clone_to_owned()?;
        check_target(&target)?;
        // SAFETY: the duplicate is open. A successful probe satisfies this
        // wait, including on an auto-reset event; never arm it a second time.
        match unsafe { sys::WaitForSingleObject(target.as_raw_handle(), 0) } {
            0 => return Ok(true),
            sys::WAIT_TIMEOUT => {}
            _ => return Err(io::Error::last_os_error()),
        }
        let context = Arc::new(Context {
            port: Arc::clone(port),
            key,
            delivery: OnceLock::new(),
        });
        #[cfg(test)]
        let signal = self.callback.unwrap_or(signal);
        // SAFETY: the callback context has a stable allocation. The wait is
        // initially unset; its owner drains it before dropping that allocation.
        let raw = unsafe {
            sys::CreateThreadpoolWait(signal, Arc::as_ptr(&context).cast_mut().cast(), ptr::null())
        };
        let wait = Wait(NonNull::new(raw).ok_or_else(io::Error::last_os_error)?);
        let mut registration = lock(&self.arm);
        let arm = registration.insert(Arm {
            wait,
            target,
            context,
            joined: false,
        });
        // SAFETY: Arm owns the duplicate until callback rundown. The
        // registry gate prevents delivery before the slot is published.
        unsafe {
            sys::SetThreadpoolWait(arm.wait.0.as_ptr(), arm.target.as_raw_handle(), ptr::null())
        };
        Ok(false)
    }

    /// Once a callback posted, the port packet cannot be retracted or its
    /// key reused, even if the dispatcher has not yet seen the packet.
    pub(super) fn retract(&self, remove_signaled: bool) -> Retraction {
        let mut registration = lock(&self.arm);
        // A previously withdrawn arm with a queued post is a tombstone:
        // retain its registration until delivery even at shutdown.
        let Some(mut arm) = registration.take() else {
            return Retraction::Queued;
        };
        // On shutdown, let a queued callback post: it may have consumed
        // an auto-reset signal that could not be recovered by rearming.
        arm.stop(remove_signaled);
        match arm.context.delivery.get() {
            None => Retraction::Idle,
            Some(Ok(())) => Retraction::Queued,
            Some(Err(code)) => Retraction::Failed(io::Error::from_raw_os_error(*code)),
        }
    }

    pub(super) fn is_generation(&self, id: usize) -> bool {
        lock(&self.arm)
            .as_ref()
            .is_some_and(|arm| Arc::as_ptr(&arm.context).addr() == id)
    }

    pub(super) fn released(&self) {
        let mut registration = lock(&self.arm);
        drop(registration.take());
    }
}

unsafe extern "system" fn signal(
    instance: *mut c_void,
    context: *mut c_void,
    _: *mut c_void,
    _: u32,
) {
    let raw = context.cast::<Context>();
    // SAFETY: this one-shot arm owns Context until its callback drains.
    let context = unsafe { &*raw };
    // SAFETY: the Arc keeps the port open. The system only copies key;
    // the registry pins its slot until delivery, including on cancellation.
    let posted = unsafe {
        sys::PostQueuedCompletionStatus(
            context.port.port(),
            0,
            SIGNALED,
            ptr::without_provenance_mut(context.key),
        )
    };
    if posted != 0 {
        let _ = context.delivery.set(Ok(()));
        return;
    }
    let error = sys::GetLastError() as i32;
    // SAFETY: instance and raw are from this active callback.
    unsafe { failed_post(instance, raw, error) };
}

/// Publish the error before rundown can finish. Cancellation or shutdown
/// can then collect it even if this callback is still awaiting the gate.
unsafe fn failed_post(instance: *mut c_void, raw: *const Context, error: i32) {
    // SAFETY: the arm owns a reference until this callback disassociates.
    let context = unsafe { &*raw };
    let _ = context.delivery.set(Err(error));
    // SAFETY: the arm's Arc still owns raw. Keep its identity alive across
    // rundown so a delayed failure cannot match a new arm at this address.
    unsafe { Arc::increment_strong_count(raw) };
    // SAFETY: take precisely the reference just added.
    let generation = unsafe { Arc::from_raw(raw) };
    // Posting failed, so there is no port packet to wake this task.
    // Disassociate before touching the registry: cancellation may be
    // holding its lock and joining us. Use only the owned reference afterwards.
    // SAFETY: instance belongs to this callback. Only owned data follow.
    unsafe { sys::DisassociateCurrentThreadFromCallback(instance) };
    generation.port.waits.failed(
        generation.key,
        Arc::as_ptr(&generation).addr(),
        io::Error::from_raw_os_error(error),
    );
}

/// PUBLIC_OBJECT_TYPE_INFORMATION starts with a UNICODE_STRING followed
/// by reserved fields and the type name. A fixed, aligned buffer suffices
/// for the three supported types; unfamiliar objects are never armed.
fn check_target(target: &OwnedHandle) -> io::Result<()> {
    let mut storage = [0_usize; 64];
    let mut returned = 0;
    // SAFETY: ObjectTypeInformation (2) writes at most the supplied size.
    // The handle and the aligned output remain live throughout the call.
    let status = unsafe {
        sys::NtQueryObject(
            target.as_raw_handle(),
            2,
            storage.as_mut_ptr().cast(),
            size_of_val(&storage) as u32,
            &mut returned,
        )
    };
    if status != sys::STATUS_SUCCESS {
        return Err(io::Error::from_raw_os_error(
            sys::RtlNtStatusToDosError(status) as i32,
        ));
    }
    // SAFETY: the aligned storage is large enough and initialized. The
    // leading UNICODE_STRING has pointer alignment; validate its range
    // before reading any of its UTF-16 data.
    let name = unsafe { &*storage.as_ptr().cast::<sys::UnicodeString>() };
    let available = returned as usize;
    let bytes = usize::from(name.length);
    let offset = name.buffer.addr().wrapping_sub(storage.as_ptr().addr());
    if available > size_of_val(&storage)
        || available < size_of::<sys::UnicodeString>()
        || !offset.is_multiple_of(2)
        || !bytes.is_multiple_of(2)
        || offset.checked_add(bytes).is_none_or(|end| end > available)
    {
        return Err(io::ErrorKind::InvalidData.into());
    }
    // SAFETY: the range is initialized, aligned and inside storage.
    let units = unsafe { std::slice::from_raw_parts(name.buffer, bytes / 2) };
    if ["Event", "Process", "Thread"]
        .iter()
        .any(|ty| units.iter().copied().eq(ty.encode_utf16()))
    {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "pool waits support events, processes and threads",
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::os::windows::io::{AsHandle, FromRawHandle};
    use std::sync::mpsc;
    use std::task::{Context as TaskContext, Poll, Wake, Waker};
    use std::time::Duration;

    use ruio_engine::{Build, Engine};

    use super::super::{HandleWait, Packet, Slot, State};
    use super::*;
    use crate::Builder;

    #[test]
    fn a_failed_post_wakes_with_the_os_error_and_releases_the_arm() {
        struct WakeTask(mpsc::Sender<()>);
        impl Wake for WakeTask {
            fn wake(self: Arc<Self>) {
                self.0.send(()).unwrap();
            }
        }
        unsafe extern "system" fn exhausted(
            instance: *mut c_void,
            raw: *mut c_void,
            _: *mut c_void,
            _: u32,
        ) {
            // SAFETY: a real pool callback with the same registered context
            // as signal. Exercise an exhausted port without exhausting the OS.
            unsafe { failed_post(instance, raw.cast(), 8) };
        }
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (sent, received) = mpsc::channel();
        let waker = Waker::from(Arc::new(WakeTask(sent)));
        let mut cx = TaskContext::from_waker(&waker);
        let pool = Pool {
            callback: Some(exhausted),
            ..Pool::default()
        };
        let slot = Arc::new(Slot {
            packet: Packet::Pool(pool),
            state: Mutex::new(State::Idle),
        });
        let mut wait = HandleWait { slot: Some(slot) };
        // SAFETY: unnamed, initially nonsignaled manual-reset event.
        let raw = unsafe { sys::CreateEventW(ptr::null(), 1, 0, ptr::null()) };
        assert!(!raw.is_null());
        // SAFETY: the call transferred this handle.
        let event = unsafe { OwnedHandle::from_raw_handle(raw) };
        assert!(wait.poll_wait(&mut cx, event.as_handle()).is_pending());
        // SAFETY: the event is still owned by this test.
        assert_ne!(unsafe { sys::SetEvent(event.as_raw_handle()) }, 0);
        received
            .recv_timeout(Duration::from_secs(5))
            .expect("failure did not wake");
        assert!(matches!(wait.poll_wait(&mut cx, event.as_handle()),
            Poll::Ready(Err(err)) if err.raw_os_error() == Some(8)));
        assert_eq!(engine.shared().waits.count(), 0);
    }
}
