//! Overlapped operations on handles that no port has, which any thread may
//! start and finish: each names an event of its own in its `OVERLAPPED`,
//! which the system signals as the operation completes, and which a
//! [`HandleWait`] waits for on the port of the engine current where the
//! operation is polled.
//!
//! An operation's `OVERLAPPED`, event and buffer live in a slot on the
//! heap, where they stay while the system has the operation. A future
//! dropped while its operation is in flight cancels it, and waits there
//! and then for the cancellation to complete, which takes the system no
//! longer than it takes to stop, so that its buffer, of a type that may
//! not be sent to another thread, is dropped where it belongs. What a pipe
//! leaves in flight as it is dropped finishes on the system's thread pool
//! instead ([`finish_later`]), as a write behind it must go on, and so does
//! a write let go of with [`WriteAt::detach`].

use std::cell::{Cell, UnsafeCell};
use std::ffi::c_void;
use std::fmt;
use std::future::Future;
use std::io;
use std::mem;
use std::os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle};
use std::pin::Pin;
use std::ptr;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use ruio_buf::{BufResult, IoBuf, IoBufMut};

use super::HandleWait;
use super::deadline::Deadline;
use crate::{op, sys};

/// The most idle events kept for the operations to come.
const SPARE_EVENTS: usize = 64;

/// Events of operations since done with, by their handles' values, for the
/// next operations to take rather than make events of their own.
static SPARE: Mutex<Vec<usize>> = Mutex::new(Vec::new());

fn spare() -> MutexGuard<'static, Vec<usize>> {
    SPARE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// An event that an operation's `OVERLAPPED` names, which stays signaled
/// once the operation has completed, until the next operation that names
/// it starts, which resets it.
struct Event {
    raw: sys::Handle,
    /// A pending operation may publish its status before signaling this
    /// event. Do not reuse it until that signal has actually arrived.
    awaiting_signal: Cell<bool>,
}

// SAFETY: an event's handle may be used from any thread.
unsafe impl Send for Event {}

impl Event {
    /// An event an operation left, or a new one.
    fn new() -> io::Result<Self> {
        let cached = spare().pop();
        let raw = match cached {
            Some(event) => ptr::without_provenance_mut(event),
            None => {
                // SAFETY: a new unnamed, manual-reset, nonsignaled event.
                let event = unsafe { sys::CreateEventW(ptr::null(), 1, 0, ptr::null()) };
                if event.is_null() {
                    return Err(io::Error::last_os_error());
                }
                event
            }
        };
        Ok(Self {
            raw,
            awaiting_signal: Cell::new(false),
        })
    }

    /// The event, to wait for.
    fn handle(&self) -> BorrowedHandle<'_> {
        // SAFETY: the event is open for as long as `self` is borrowed.
        unsafe { BorrowedHandle::borrow_raw(self.raw) }
    }

    fn reusable(&self) -> bool {
        if self.awaiting_signal.get() {
            // SAFETY: this is our open manual-reset event. A zero-time
            // wait observes its signal without consuming or resetting it.
            if unsafe { sys::WaitForSingleObject(self.raw, 0) } != 0 {
                return false;
            }
            self.awaiting_signal.set(false);
        }
        true
    }
}

impl Drop for Event {
    fn drop(&mut self) {
        if self.reusable() {
            let mut spare = spare();
            if spare.len() < SPARE_EVENTS {
                spare.push(self.raw.addr());
                return;
            }
        }
        // SAFETY: we own this handle. A late kernel signal can no longer
        // be mistaken for completion by a subsequent user of the pool.
        unsafe { sys::CloseHandle(self.raw) };
    }
}

impl fmt::Debug for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Event").field(&self.raw).finish()
    }
}

/// `event` as an `OVERLAPPED` names it: with its low bit set, which keeps
/// the operation's completion from being queued to a port, should the
/// handle it is on have one, as a handle duplicated from one a port has
/// does. The system ignores the bit where it uses the event, which it
/// signals all the same, and which `GetOverlappedResult` waits for.
fn tagged(event: sys::Handle) -> sys::Handle {
    event.map_addr(|addr| addr | 1)
}

/// An operation's `OVERLAPPED`, the event it names, and what the operation
/// uses, which stay where they are while the system has the operation. The
/// `OVERLAPPED` names the event [`tagged`], so that the operation's
/// completion goes to no port even on a handle that has one, whose engine
/// would take the slot for an operation of its own.
pub(crate) struct Slot<T> {
    overlapped: UnsafeCell<sys::Overlapped>,
    event: Event,
    /// What the operation uses, its buffer: not to be touched while the
    /// system has the operation.
    pub(crate) payload: T,
}

// SAFETY: the `OVERLAPPED` is written by the system while an operation is
// in flight, and by the owner of the slot otherwise, which holds it
// exclusively; what the operation uses goes where the slot goes.
unsafe impl<T: Send> Send for Slot<T> {}

/// How the system took an operation that a call started.
pub(crate) enum Started {
    /// Completed during the call, having transferred as many bytes.
    AtOnce(u32),
    /// To complete later, and signal the slot's event then.
    Later,
}

impl<T> Slot<T> {
    /// A slot for an operation that uses `payload`, with an event of its own.
    pub(crate) fn new(payload: T) -> Result<Box<Self>, (io::Error, T)> {
        match Event::new() {
            Ok(event) => Ok(Box::new(Self {
                overlapped: UnsafeCell::new(sys::Overlapped {
                    internal: 0,
                    internal_high: 0,
                    offset: 0,
                    offset_high: 0,
                    event: tagged(event.raw),
                }),
                event,
                payload,
            })),
            Err(err) => Err((err, payload)),
        }
    }

    /// The slot's event, which the system signals as the operation in
    /// flight completes.
    pub(crate) fn event(&self) -> BorrowedHandle<'_> {
        self.event.handle()
    }

    /// What the operation used, the slot done with.
    #[expect(
        clippy::boxed_local,
        reason = "the slot is made on the heap, where the system has it in place"
    )]
    pub(crate) fn into_payload(self: Box<Self>) -> T {
        self.payload
    }

    /// The status cheaply rules out completion. For a pending operation,
    /// the signal is the boundary after which this event may be reused.
    pub(crate) fn completed(&self) -> bool {
        let overlapped = self.overlapped.get();
        // SAFETY: the `OVERLAPPED` is in place, as the slot is; only the
        // address of its status is taken.
        let status = unsafe { &raw const (*overlapped).internal };
        // SAFETY: the status is in place; the system may write it meanwhile,
        // so it is read as memory that changes under the reader.
        let status = unsafe { ptr::read_volatile(status) };
        status as u32 != sys::STATUS_PENDING && self.event.reusable()
    }

    /// Starts reading `handle` at `offset`, ignored for a pipe, into the `len`
    /// bytes at `buf`, under the slot's `OVERLAPPED`.
    ///
    /// # Safety
    ///
    /// `handle` must be open, no operation may be in flight under the slot,
    /// and the slot and the `len` bytes at `buf` must stay valid and in place
    /// until the operation has completed.
    pub(crate) unsafe fn start_read(
        &self,
        handle: sys::Handle,
        offset: u64,
        buf: *mut u8,
        len: u32,
    ) -> io::Result<Started> {
        let overlapped = self.reset(offset);
        // SAFETY: the caller's promise, for the handle, the buffer and the
        // slot; the call writes how much it read to nothing, which the
        // `OVERLAPPED` holds.
        let read = unsafe { sys::ReadFile(handle, buf.cast(), len, ptr::null_mut(), overlapped) };
        // SAFETY: as for the read.
        unsafe { self.started(handle, read) }
    }

    /// Starts writing the `len` bytes at `buf` to `handle` at `offset`,
    /// ignored for a pipe, at the end of the file if it is `u64::MAX`, as
    /// [`start_read`](Slot::start_read) starts a read.
    ///
    /// # Safety
    ///
    /// As for [`start_read`](Slot::start_read).
    pub(crate) unsafe fn start_write(
        &self,
        handle: sys::Handle,
        offset: u64,
        buf: *const u8,
        len: u32,
    ) -> io::Result<Started> {
        let overlapped = self.reset(offset);
        // SAFETY: as for `start_read`.
        let written =
            unsafe { sys::WriteFile(handle, buf.cast(), len, ptr::null_mut(), overlapped) };
        // SAFETY: as for the write.
        unsafe { self.started(handle, written) }
    }

    /// The slot's `OVERLAPPED`, set for an operation at `offset`.
    fn reset(&self, offset: u64) -> *mut sys::Overlapped {
        let overlapped = self.overlapped.get();
        // SAFETY: no operation is in flight, by the callers' promise, so the
        // `OVERLAPPED` is the slot's alone.
        unsafe {
            *overlapped = sys::Overlapped {
                internal: sys::STATUS_PENDING as usize,
                internal_high: 0,
                offset: offset as u32,
                offset_high: (offset >> 32) as u32,
                event: tagged(self.event.raw),
            };
        }
        overlapped
    }

    /// How the system took the operation whose call returned `called`.
    ///
    /// # Safety
    ///
    /// `handle` must be open, and the operation the last one started under
    /// the slot, on it.
    unsafe fn started(&self, handle: sys::Handle, called: sys::Bool) -> io::Result<Started> {
        if called != 0 {
            // SAFETY: the caller's promise; the operation has completed.
            return unsafe { self.outcome(handle) }.map(Started::AtOnce);
        }
        match sys::GetLastError() {
            sys::ERROR_IO_PENDING => {
                self.event.awaiting_signal.set(true);
                Ok(Started::Later)
            }
            code => Err(io::Error::from_raw_os_error(code as i32)),
        }
    }

    /// The outcome of the operation, which has completed: how many bytes it
    /// transferred, or the error it failed with.
    ///
    /// # Safety
    ///
    /// `handle` must be open, and the operation the last one started under
    /// the slot, on it, and completed.
    pub(crate) unsafe fn outcome(&self, handle: sys::Handle) -> io::Result<u32> {
        let mut transferred = 0;
        // SAFETY: the caller's promise; the call reads the `OVERLAPPED` and
        // waits for nothing.
        let done =
            unsafe { sys::GetOverlappedResult(handle, self.overlapped.get(), &mut transferred, 0) };
        if done == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(transferred)
    }

    /// Cancels the operation in flight, and waits for it to complete, which
    /// a cancelled one does as soon as the system has stopped it.
    ///
    /// # Safety
    ///
    /// `handle` must be open, and the operation the last one started under
    /// the slot, on it.
    pub(crate) unsafe fn cancel(&self, handle: sys::Handle) {
        if self.completed() {
            return;
        }
        let overlapped = self.overlapped.get();
        // SAFETY: the caller's promise; one that has completed meanwhile is
        // not found, and nothing is cancelled.
        unsafe { sys::CancelIoEx(handle, overlapped) };
        let mut transferred = 0;
        // SAFETY: the caller's promise; the call waits on the slot's event,
        // which the operation's completion signals.
        unsafe { sys::GetOverlappedResult(handle, overlapped, &mut transferred, 1) };
    }
}

impl<T> fmt::Debug for Slot<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Slot")
            .field("event", &self.event)
            .field("completed", &self.completed())
            .finish_non_exhaustive()
    }
}

/// What [`finish_later`] leaves to the thread pool.
struct Finishing {
    /// Held, never read, to be dropped once the operation has completed.
    _payload: Box<dyn Send>,
}

/// Leaves `payload`, which an operation in flight uses, to the system's
/// thread pool, which drops it once `event` is signaled, as the operation
/// completes. `payload` must hold the event open until then.
///
/// Should the pool refuse the wait, `payload` is leaked instead, as the
/// system may use it still.
pub(crate) fn finish_later(event: BorrowedHandle<'_>, payload: Box<dyn Send>) {
    /// Drops what was left, and the pool's wait, from the pool's thread.
    unsafe extern "system" fn finished(
        _instance: *mut c_void,
        context: *mut c_void,
        wait: *mut c_void,
        _result: u32,
    ) {
        // SAFETY: the context is the box `finish_later` made, which the
        // pool hands to the callback once.
        drop(unsafe { Box::from_raw(context.cast::<Finishing>()) });
        // SAFETY: the wait is the pool's, which this callback is of; it is
        // freed once the callback returns.
        unsafe { sys::CloseThreadpoolWait(wait) };
    }

    let context = Box::into_raw(Box::new(Finishing { _payload: payload }));
    // SAFETY: the callback takes the context, a box of `Finishing`, back
    // once; no environment is given, for the process's default pool.
    let wait = unsafe { sys::CreateThreadpoolWait(finished, context.cast(), ptr::null()) };
    if wait.is_null() {
        // SAFETY: the box `into_raw` made, which no callback took; leaked,
        // as the system may still use what it holds.
        mem::forget(unsafe { Box::from_raw(context) });
        return;
    }
    // SAFETY: the wait is new, and the event is open until the callback
    // drops what holds it; with no timeout, the callback runs once the event
    // is signaled, at once if it is already.
    unsafe { sys::SetThreadpoolWait(wait, event.as_raw_handle(), ptr::null()) };
}

/// A read of a handle that no port has, at an offset, into an owned buffer,
/// which any thread may poll: [`read_at`] makes it.
///
/// The read starts as it is first polled, and may complete there; one that
/// waits does so with a [`HandleWait`], on the current or configured
/// foreign handle port. The output is how many bytes were read, 0 at
/// the end of a file or a pipe, and the buffer, of which that many are then
/// initialized from its start. Dropped while the read is in flight, it
/// cancels the read, and waits for the cancellation to complete.
///
/// # Panics
///
/// If polled after it completed.
#[must_use = "a read does nothing until polled"]
pub struct ReadAt<'a, B> {
    op: Transfer<'a, B>,
}

/// A write to a handle that no port has, at an offset, from an owned
/// buffer, which any thread may poll: [`write_at`] makes it.
///
/// It runs as a [`ReadAt`] does. The output is how many bytes were written,
/// and the buffer.
///
/// # Panics
///
/// If polled after it completed.
#[must_use = "a write does nothing until polled"]
pub struct WriteAt<'a, B> {
    op: Transfer<'a, B>,
}

struct Transfer<'a, B> {
    handle: BorrowedHandle<'a>,
    offset: u64,
    // Withdraw the wait before recycling the operation's event.
    wait: HandleWait,
    state: State<B>,
}

enum State<B> {
    Unstarted(B, Option<Duration>),
    Started(Pending<B>),
    Finished,
}

struct Pending<B> {
    // Callback rundown precedes release of the OVERLAPPED it identifies.
    deadline: Option<Deadline>,
    slot: Box<Slot<B>>,
}

/// The buffer's address, taken with the access the operation needs
/// before the system can use the slot.
enum Request {
    Read(*mut u8, u32),
    Write(*const u8, u32),
}

impl Request {
    fn read<B: IoBufMut>(buf: &mut B) -> Self {
        let len = u32::try_from(buf.bytes_total()).unwrap_or(u32::MAX);
        Self::Read(buf.stable_mut_ptr(), len)
    }

    fn write<B: IoBuf>(buf: &mut B) -> Self {
        Self::Write(
            buf.stable_ptr(),
            u32::try_from(buf.bytes_init()).unwrap_or(u32::MAX),
        )
    }

    /// # Safety
    ///
    /// `slot` must be idle and own the buffer this request describes.
    /// Keep both in place until completion.
    unsafe fn issue<B>(
        self,
        slot: &Slot<B>,
        file: BorrowedHandle<'_>,
        offset: u64,
    ) -> io::Result<Started> {
        match self {
            // SAFETY: the caller owns the idle slot and keeps its buffer
            // alive. The mutable pointer is writable for len bytes.
            Self::Read(buf, len) => unsafe {
                slot.start_read(file.as_raw_handle(), offset, buf, len)
            },
            // SAFETY: as for a read; the first len bytes are initialized.
            Self::Write(buf, len) => unsafe {
                slot.start_write(file.as_raw_handle(), offset, buf, len)
            },
        }
    }
}

impl<B> Pending<B> {
    fn file<'a>(&'a self, original: BorrowedHandle<'a>) -> BorrowedHandle<'a> {
        self.deadline.as_ref().map_or(original, Deadline::file)
    }

    fn cancel(&self, original: BorrowedHandle<'_>) {
        // SAFETY: this is the live handle on which this slot was submitted.
        unsafe { self.slot.cancel(self.file(original).as_raw_handle()) };
    }

    fn poll_complete(&self, cx: &mut Context<'_>, wait: &mut HandleWait) -> Poll<io::Result<()>> {
        while !self.slot.completed() {
            ready!(wait.poll_wait(cx, self.slot.event()))?;
        }
        Poll::Ready(Ok(()))
    }

    fn finish(self, original: BorrowedHandle<'_>, waited: io::Result<()>) -> BufResult<u32, B> {
        let result = match waited {
            Ok(()) => {
                // SAFETY: poll_complete observed the terminal event.
                let result = unsafe { self.slot.outcome(self.file(original).as_raw_handle()) };
                op::timed(result, self.deadline.is_some_and(Deadline::cancelled))
            }
            Err(err) => {
                self.cancel(original);
                drop(self.deadline);
                Err(err)
            }
        };
        (result, self.slot.into_payload())
    }
}

/// Reads `handle`, opened for overlapped I/O and associated with no port,
/// into `buf`, up to its `bytes_total`, from `offset`; see [`ReadAt`]. A
/// handle not opened for overlapped I/O is read during the first poll.
pub fn read_at<B: IoBufMut>(handle: BorrowedHandle<'_>, buf: B, offset: u64) -> ReadAt<'_, B> {
    ReadAt {
        op: Transfer::new(handle, buf, offset),
    }
}

/// Writes `buf`'s initialized bytes to `handle`, opened for overlapped I/O
/// and associated with no port, at `offset`, at the end of the file if it
/// is `u64::MAX`; see [`WriteAt`].
pub fn write_at<B: IoBuf>(handle: BorrowedHandle<'_>, buf: B, offset: u64) -> WriteAt<'_, B> {
    WriteAt {
        op: Transfer::new(handle, buf, offset),
    }
}

/// Whether `err` is the end a read found, of a file or of a pipe.
pub(crate) fn is_end(err: &io::Error) -> bool {
    matches!(
        err.raw_os_error().map(|code| code as u32),
        Some(sys::ERROR_HANDLE_EOF | sys::ERROR_BROKEN_PIPE)
    )
}

impl<'a, B> Transfer<'a, B> {
    fn new(handle: BorrowedHandle<'a>, payload: B, offset: u64) -> Self {
        Self {
            handle,
            offset,
            wait: HandleWait::new(),
            state: State::Unstarted(payload, None),
        }
    }

    fn set_timeout(&mut self, duration: Duration) {
        if let State::Unstarted(_, timeout) = &mut self.state {
            *timeout = Some(duration);
        }
    }

    /// Returns an inline result, or leaves a pending request in place.
    fn submit(&mut self, prepare: impl FnOnce(&mut B) -> Request) -> Option<BufResult<u32, B>> {
        let State::Unstarted(payload, timeout) = mem::replace(&mut self.state, State::Finished)
        else {
            unreachable!("only an unstarted transfer is submitted");
        };
        let mut slot = match Slot::new(payload) {
            Ok(slot) => slot,
            Err((err, payload)) => return Some((Err(err), payload)),
        };
        let request = prepare(&mut slot.payload);
        let deadline = if let Some(duration) = timeout {
            // SAFETY: this transfer issues exactly once on the timer's
            // file. Pending drops the deadline before recycling the slot,
            // and a detached write transfers them together.
            match unsafe { Deadline::new(self.handle, slot.overlapped.get(), duration) } {
                Ok(timer) => Some(timer),
                Err(err) => return Some((Err(err), slot.into_payload())),
            }
        } else {
            None
        };
        let pending = Pending { deadline, slot };
        // SAFETY: this fresh slot owns the buffer that prepare borrowed.
        // Transfer collects completion, drains on drop, or hands the
        // whole Pending to detached cleanup.
        let result =
            match unsafe { request.issue(&pending.slot, pending.file(self.handle), self.offset) } {
                Ok(Started::Later) => {
                    if let Some(timer) = &pending.deadline {
                        timer.pending();
                    }
                    self.state = State::Started(pending);
                    return None;
                }
                Ok(Started::AtOnce(done)) => Ok(done),
                Err(err) => Err(err),
            };
        drop(pending.deadline);
        Some((result, pending.slot.into_payload()))
    }

    fn poll(
        &mut self,
        cx: &mut Context<'_>,
        prepare: impl FnOnce(&mut B) -> Request,
    ) -> Poll<BufResult<u32, B>> {
        if matches!(self.state, State::Unstarted(..))
            && let Some(done) = self.submit(prepare)
        {
            return Poll::Ready(done);
        }
        let State::Started(pending) = &self.state else {
            panic!("an operation polled after it completed");
        };
        // Keep the slot owned by the future even while registering a user
        // waker. Neither a wake nor a cancellation request is completion.
        let waited = ready!(pending.poll_complete(cx, &mut self.wait));
        self.wait.cancel();
        let State::Started(pending) = mem::replace(&mut self.state, State::Finished) else {
            unreachable!("the request has completed");
        };
        Poll::Ready(pending.finish(self.handle, waited))
    }
}

impl<B> Drop for Transfer<'_, B> {
    fn drop(&mut self) {
        if let State::Started(pending) = &self.state {
            pending.cancel(self.handle);
        }
    }
}

impl<B> ReadAt<'_, B> {
    /// Requests cancellation if the read is still pending `duration` after
    /// submission. A cancelled read returns `TimedOut` and its buffer; a
    /// read that beats cancellation keeps its result. Setting a timeout
    /// after submission has no effect.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.op.set_timeout(duration);
        self
    }
}

impl<B> WriteAt<'_, B> {
    /// As for [`ReadAt::timeout`]. A timed-out write may already have
    /// written some of its bytes.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.op.set_timeout(duration);
        self
    }
}

impl<B: IoBufMut> Future for ReadAt<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let (result, mut buf) = ready!(self.get_mut().op.poll(cx, Request::read));
        let result = match result {
            Err(err) if is_end(&err) => Ok(0),
            other => other,
        };
        let result = result.map(|read| {
            let read = read as usize;
            // SAFETY: the system wrote the first `read` bytes of the buffer.
            unsafe { buf.set_init(read) };
            read
        });
        Poll::Ready((result, buf))
    }
}

impl<B: IoBuf> Future for WriteAt<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let (result, buf) = ready!(self.get_mut().op.poll(cx, Request::write));
        Poll::Ready((result.map(|written| written as usize), buf))
    }
}

impl<B: Send + 'static> WriteAt<'_, B> {
    /// Lets the write go on without its future, which cancels it if
    /// dropped: once it has completed, the system's thread pool drops its
    /// buffer, and `owner`, which holds the handle written open until then,
    /// as the system writes it meanwhile. Of a write that is not in flight,
    /// not started yet or completed, the buffer and `owner` are dropped at
    /// once, and nothing more is written. A submitted timed write keeps
    /// its original deadline.
    ///
    /// # Panics
    ///
    /// If `owner`'s handle is not the one the write names.
    pub fn detach<H: AsHandle + Send + 'static>(mut self, owner: H) {
        assert_eq!(
            owner.as_handle().as_raw_handle(),
            self.op.handle.as_raw_handle(),
            "a write goes on with the handle it writes"
        );
        self.op.wait.cancel();
        let State::Started(pending) = mem::replace(&mut self.op.state, State::Finished) else {
            return;
        };
        if pending.slot.completed() {
            return;
        }
        let event = pending.slot.event().as_raw_handle();
        // SAFETY: the event is the slot's, which the thread pool holds open
        // until it drops it.
        let event = unsafe { BorrowedHandle::borrow_raw(event) };
        finish_later(event, Box::new((pending, owner)));
    }
}

// A future's buffer is never pinned: it moves into the slot, and out of it.
impl<B> Unpin for ReadAt<'_, B> {}
impl<B> Unpin for WriteAt<'_, B> {}

impl<B> fmt::Debug for ReadAt<'_, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadAt")
            .field("handle", &self.op.handle)
            .field("offset", &self.op.offset)
            .finish_non_exhaustive()
    }
}

impl<B> fmt::Debug for WriteAt<'_, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WriteAt")
            .field("handle", &self.op.handle)
            .field("offset", &self.op.offset)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::io::Write;
    use std::sync::Arc;
    use std::task::Waker;
    use std::thread;
    use std::time::Instant;

    use super::*;
    use crate::portable::test_pipe::pair;

    const TIMEOUT: Duration = Duration::from_millis(50);

    fn wait_until(ready: impl Fn() -> bool) {
        let limit = Instant::now() + Duration::from_secs(5);
        while !ready() {
            assert!(Instant::now() < limit, "operation did not complete");
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// Observe the kernel, not the future. A cancellation that required
    /// another poll of the future would never complete here.
    fn wait_for_io<B>(op: &Transfer<'_, B>) {
        let State::Started(pending) = &op.state else {
            panic!("expected pending I/O")
        };
        wait_until(|| pending.slot.completed());
    }

    fn collect<F: Future + Unpin>(future: &mut F) -> F::Output {
        let Poll::Ready(result) = Pin::new(future).poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("kernel has completed the operation");
        };
        result
    }

    fn check_timeout(result: io::Result<usize>) {
        let err = result.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert_eq!(err.raw_os_error(), Some(sys::ERROR_TIMEOUT as i32));
    }

    #[test]
    fn read_timeout_runs_from_submission_without_repolling() {
        let (file, mut peer) = pair("read-deadline", 4096, 0);
        let buf = Vec::with_capacity(8);
        let allocation = buf.as_ptr();
        let mut read = read_at(file.as_handle(), buf, 0).timeout(TIMEOUT);
        thread::sleep(TIMEOUT);
        let start = Instant::now();
        assert!(read.op.submit(Request::read).is_none());
        wait_for_io(&read.op);
        let (result, buf) = collect(&mut read);
        check_timeout(result);
        assert!(start.elapsed() >= TIMEOUT);
        assert_eq!(buf.as_ptr(), allocation);
        assert!(buf.is_empty());

        // A timeout installed after submission cannot cancel this read.
        let mut next = read_at(file.as_handle(), buf, 0);
        assert!(next.op.submit(Request::read).is_none());
        let mut next = next.timeout(Duration::ZERO);
        peer.write_all(b"next").unwrap();
        wait_for_io(&next.op);
        let (result, buf) = collect(&mut next);
        assert_eq!(result.unwrap(), 4);
        assert_eq!(buf, b"next");
    }

    #[test]
    fn write_timeout_returns_the_original_buffer() {
        let (file, _undrained) = pair("write-deadline", 4096, 0);
        let buf = vec![7; 4 << 20];
        let allocation = buf.as_ptr();
        let mut write = write_at(file.as_handle(), buf, 0).timeout(TIMEOUT);
        assert!(write.op.submit(Request::write).is_none());
        wait_for_io(&write.op);
        let (result, buf) = collect(&mut write);
        check_timeout(result);
        assert_eq!(buf.as_ptr(), allocation);
        assert!(buf.iter().all(|&byte| byte == 7));
    }

    #[test]
    fn a_terminal_status_alone_does_not_release_a_pending_event() {
        let slot = Slot::new(()).unwrap();
        // Model the interval after publishing success but before the
        // event signal. No kernel operation actually owns this test slot.
        // SAFETY: the slot owns the event and nothing waits on it.
        assert_ne!(unsafe { sys::ResetEvent(slot.event.raw) }, 0);
        slot.event.awaiting_signal.set(true);
        assert!(!slot.completed());
    }

    #[test]
    fn an_unrelated_cancellation_keeps_its_error() {
        let (file, _silent) = pair("other-cancel", 4096, 0);
        let mut read =
            read_at(file.as_handle(), Vec::with_capacity(8), 0).timeout(Duration::from_secs(60));
        assert!(read.op.submit(Request::read).is_none());
        let State::Started(pending) = &read.op.state else {
            unreachable!()
        };
        pending.cancel(file.as_handle());
        wait_for_io(&read.op);
        let (result, buf) = collect(&mut read);
        assert_eq!(
            result.unwrap_err().raw_os_error(),
            Some(sys::ERROR_OPERATION_ABORTED as i32)
        );
        assert!(buf.is_empty());
    }

    #[test]
    fn a_detached_write_keeps_its_deadline() {
        let (file, _undrained) = pair("detached-deadline", 4096, 0);
        let owner = Arc::new(File::from(file));
        let mut write = write_at(owner.as_handle(), vec![7; 4 << 20], 0).timeout(TIMEOUT);
        let start = Instant::now();
        assert!(write.op.submit(Request::write).is_none());
        write.detach(Arc::clone(&owner));
        wait_until(|| Arc::strong_count(&owner) == 1);
        assert!(start.elapsed() >= TIMEOUT);
    }
}
