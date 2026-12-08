//! A pipe's end that no port has, which any thread may read and write with
//! calls that do not wait, as a nonblocking descriptor is read on Unix.
//!
//! A pipe gives no sign that it has data, or room, short of an operation
//! that completes, so a [`Pipe`] keeps a read and a write of its own in
//! flight, each with a buffer of its own, as mio's pipes do: a read takes
//! what its read in flight brought, and starts the next once that is all
//! taken; a write copies the caller's bytes into its buffer and starts
//! writing them, done as far as the caller can tell, and the next waits
//! for it to finish, and fails with its error if it failed. A
//! [`flush`](Pipe::poll_flush) collects that write without starting another.
//! The pipe is ready to read once its read in flight has completed, and
//! to write once its write has. A [`HandleWait`] waits for the event of
//! the operation's `OVERLAPPED` on the current or foreign handle port.
//!
//! Drop cancels a pending read. If a staged write has not finished, the
//! system's thread pool collects its completions and submits any remaining
//! bytes before closing the handle, unless the write fails. Windows can
//! cancel pending I/O on an unassociated handle if the submitting thread
//! exits. Flush before dropping the pipe to observe a write error.

use std::ffi::c_void;
use std::fmt;
use std::io::{self, IoSlice};
use std::mem::{self, MaybeUninit};
use std::os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, OwnedHandle};
use std::ptr::{self, NonNull};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::task::{Context, Poll, ready};

use super::HandleWait;
use super::overlapped::{Slot, Started, is_end};
use crate::sys;

/// How many bytes one read or write of a pipe moves at most, the size of
/// each of its buffers.
const BUFFER: usize = 64 << 10;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A pipe's end, opened for overlapped I/O and associated with no port,
/// read and written with calls that do not wait, from any thread.
///
/// It keeps a read and a write of its own in flight, each with a buffer of
/// 64 KiB: a read takes what the read in flight brought, and starts the
/// next once that is all taken; a write copies the caller's bytes into the
/// buffer and starts writing them, and the next waits for it to finish.
/// Dropped, it cancels its read, and leaves its write to finish on the
/// system's thread pool, which closes the handle after it.
pub struct Pipe {
    /// Taken as the pipe is dropped, or its handle taken out.
    inner: Option<Arc<Inner>>,
}

struct Inner {
    /// Created before accepting the first write; armed only after detach.
    drain: OnceLock<DrainWait>,
    handle: OwnedHandle,
    read: Mutex<Side>,
    write: Mutex<Side>,
}

/// A one-shot wait, rearmed on the same event for each pending suffix.
/// The pool borrows the stable address of `Inner`; each arm transfers one
/// strong reference to its callback.
struct DrainWait(NonNull<c_void>);

// SAFETY: the system pool wait can be used from any thread. Only the
// last pipe owner or the callback can arm it, under the write-side lock.
unsafe impl Send for DrainWait {}
// SAFETY: as for Send; close runs only when no arm owns Inner.
unsafe impl Sync for DrainWait {}

impl DrainWait {
    fn new(owner: &Arc<Inner>) -> io::Result<Self> {
        let context = Arc::as_ptr(owner).cast_mut().cast();
        // A suffix can outlive the callback that issued it. Do not let
        // retirement of its issuing worker cancel that I/O.
        // SAFETY: the environment is read during creation. The wait is
        // dormant; each future arm keeps its context alive.
        let wait = unsafe {
            sys::CreateThreadpoolWait(
                Self::signaled,
                context,
                &sys::CallbackEnvironment::PERSISTENT,
            )
        };
        NonNull::new(wait)
            .map(Self)
            .ok_or_else(io::Error::last_os_error)
    }

    unsafe extern "system" fn signaled(
        _: *mut c_void,
        context: *mut c_void,
        _: *mut c_void,
        _: u32,
    ) {
        // SAFETY: each one-shot arm transfers one Arc to this callback,
        // for the same allocation passed to CreateThreadpoolWait.
        let owner = unsafe { Arc::from_raw(context.cast::<Inner>()) };
        let mut write = lock(&owner.write);
        if !write.collect_write(&owner.handle) {
            owner.arm_drain(&write);
        }
    }
}

impl Drop for DrainWait {
    fn drop(&mut self) {
        // SAFETY: no outstanding arm remains. When called from its final
        // callback, Windows releases the wait after the callback returns.
        unsafe { sys::CloseThreadpoolWait(self.0.as_ptr()) };
    }
}

impl Inner {
    fn prepare_write(self: &Arc<Self>) -> io::Result<()> {
        // Reserve the wait before accepting any bytes. Later a caller
        // may drop the pipe without another poll or a way to report an
        // allocation failure. Writers are serialized by the side lock.
        if self.drain.get().is_none() {
            let _ = self.drain.set(DrainWait::new(self)?);
        }
        Ok(())
    }

    fn arm_drain(self: &Arc<Self>, write: &MutexGuard<'_, Side>) {
        let wait = self.drain.get().expect("a staged write has its drain wait");
        let event = write.event().as_raw_handle();
        // The pool calls back once for this arm, even if the event has
        // signaled already. Keep our own reference and the lock through
        // SetThreadpoolWait so an immediate callback cannot rearm or
        // destroy the slot while we are still registering it.
        let _context = Arc::into_raw(Arc::clone(self));
        // SAFETY: the transferred owner holds the wait, event, OVERLAPPED,
        // payload and writing handle until the callback collects the I/O.
        unsafe { sys::SetThreadpoolWait(wait.0.as_ptr(), event, ptr::null()) };
    }
}

/// A way of a pipe: its operation's slot, made as it is first needed, and
/// where the operation stands.
struct Side {
    slot: Option<Box<Slot<Vec<u8>>>>,
    state: State,
}

enum State {
    /// No operation is in flight, and nothing is left of the last.
    Idle,
    /// A read is in flight into the slot's buffer.
    Reading,
    /// A read brought the slot's buffer, of which the bytes from `start` on
    /// are left to take.
    Filled { start: usize },
    /// The writer has closed its end, and every read reads 0 bytes.
    Ended,
    /// A write is in flight of the slot's buffer, of which the first `done`
    /// bytes had been written before.
    Writing { done: usize },
    /// What a read in flight failed with, or a write behind, which the
    /// next call that way reports.
    Failed(io::Error),
}

impl State {
    /// Report a completed operation's error once, without disturbing a
    /// pending operation or unconsumed data.
    fn take_error(&mut self) -> io::Result<()> {
        if matches!(self, Self::Failed(_))
            && let Self::Failed(err) = mem::replace(self, Self::Idle)
        {
            return Err(err);
        }
        Ok(())
    }
}

impl Side {
    const fn new() -> Self {
        Self {
            slot: None,
            state: State::Idle,
        }
    }

    /// The side's slot, made if it has none.
    fn slot(&mut self) -> io::Result<&mut Slot<Vec<u8>>> {
        if self.slot.is_none() {
            let slot = Slot::new(Vec::with_capacity(BUFFER)).map_err(|(err, _)| err)?;
            self.slot = Some(slot);
        }
        Ok(self.slot.as_deref_mut().expect("the slot was just made"))
    }

    /// Starts a read of `handle` into the slot's buffer, and records how it
    /// went.
    fn start_read(&mut self, handle: &OwnedHandle) {
        let started = self.slot().and_then(|slot| {
            slot.payload.clear();
            let buf = slot.payload.as_mut_ptr();
            // SAFETY: the handle is open; no read is in flight; and the slot
            // stays in place on the heap, with its buffer, which has room
            // for `BUFFER` bytes, until the read has completed, as the pipe
            // waits for it before it lets go of the slot.
            unsafe { slot.start_read(handle.as_raw_handle(), 0, buf, BUFFER as u32) }
        });
        match started {
            Ok(Started::AtOnce(read)) => self.finish_read(Ok(read)),
            Ok(Started::Later) => self.state = State::Reading,
            Err(err) => self.finish_read(Err(err)),
        }
    }

    /// Records what a read in flight brought, if it has completed, and says
    /// whether it has.
    fn collect_read(&mut self, handle: &OwnedHandle) -> bool {
        let slot = self.slot.as_ref().expect("a read in flight has its slot");
        if !slot.completed() {
            return false;
        }
        // SAFETY: the handle is open, and the read the slot's last, which has
        // completed.
        let outcome = unsafe { slot.outcome(handle.as_raw_handle()) };
        self.finish_read(outcome);
        true
    }

    fn finish_read(&mut self, outcome: io::Result<u32>) {
        self.state = match outcome {
            // A writer's write of no bytes completes a read with none, which
            // is no end: the next read waits for more.
            Ok(0) => State::Idle,
            Ok(read) => {
                let slot = self.slot.as_mut().expect("a read has its slot");
                // SAFETY: the system wrote the first `read` bytes of the
                // buffer, within its capacity.
                unsafe { slot.payload.set_len(read as usize) };
                State::Filled { start: 0 }
            }
            Err(err) if is_end(&err) => State::Ended,
            Err(err) => State::Failed(err),
        };
    }

    /// Continue writing the staged buffer. Inline and deferred completions
    /// both enter here with the offset and outcome of the last fragment.
    /// Returns the completed prefix so an immediate suffix failure does
    /// not make the caller retry bytes already written.
    fn advance_write(
        &mut self,
        handle: &OwnedHandle,
        mut done: usize,
        mut result: io::Result<Started>,
    ) -> usize {
        loop {
            match result {
                Ok(Started::AtOnce(0)) => {
                    self.state = State::Failed(io::ErrorKind::WriteZero.into());
                    return done;
                }
                Ok(Started::AtOnce(written)) => done += written as usize,
                Ok(Started::Later) => {
                    self.state = State::Writing { done };
                    return done;
                }
                Err(err) => {
                    self.state = State::Failed(err);
                    return done;
                }
            }
            let slot = self.slot.as_ref().expect("a write has its slot");
            let len = slot.payload.len();
            if done >= len {
                self.state = State::Idle;
                return done;
            }
            result = Self::write_fragment(slot, handle, done);
        }
    }

    fn write_fragment(
        slot: &Slot<Vec<u8>>,
        handle: &OwnedHandle,
        done: usize,
    ) -> io::Result<Started> {
        let bytes = &slot.payload[done..];
        // SAFETY: the handle is open and no write is in flight. The pipe
        // holds the heap slot and its initialized buffer (at most BUFFER
        // bytes) in place until completion, including during drop.
        unsafe {
            slot.start_write(
                handle.as_raw_handle(),
                0,
                bytes.as_ptr(),
                bytes.len() as u32,
            )
        }
    }

    /// Records how the write in flight went, if one is and it has completed,
    /// going on with what it left, and says whether no write is in flight
    /// now: a write the system took in part leaves the rest to a write of
    /// its own, which is.
    fn collect_write(&mut self, handle: &OwnedHandle) -> bool {
        let State::Writing { done } = self.state else {
            return true;
        };
        let slot = self.slot.as_ref().expect("a write in flight has its slot");
        if !slot.completed() {
            return false;
        }
        // SAFETY: the handle is open, and the write the slot's last, which
        // has completed.
        let result = unsafe { slot.outcome(handle.as_raw_handle()) };
        self.advance_write(handle, done, result.map(Started::AtOnce));
        !matches!(self.state, State::Writing { .. })
    }

    /// Whether an operation is in flight, started and not completed. An
    /// operation that failed as it started leaves its slot's status as it
    /// was set, pending, though nothing is in flight.
    fn in_flight(&self) -> bool {
        matches!(self.state, State::Reading | State::Writing { .. })
            && self.slot.as_ref().is_some_and(|slot| !slot.completed())
    }

    /// The slot's event, while an operation is in flight.
    fn event(&self) -> BorrowedHandle<'_> {
        self.slot
            .as_ref()
            .expect("an operation in flight has its slot")
            .event()
    }
}

impl Pipe {
    /// Takes over `handle`, a pipe's end opened for overlapped I/O and
    /// associated with no port, as the standard library opens the parent's
    /// ends of a child's pipes.
    pub fn new(handle: OwnedHandle) -> Self {
        Self {
            inner: Some(Arc::new(Inner {
                drain: OnceLock::new(),
                handle,
                read: Mutex::new(Side::new()),
                write: Mutex::new(Side::new()),
            })),
        }
    }

    fn inner(&self) -> &Arc<Inner> {
        self.inner
            .as_ref()
            .expect("a pipe has its inner part until dropped")
    }

    /// Reads into `buf` what the pipe's read in flight has brought, starting
    /// one if none is: as much of it as `buf` takes, the rest left for the
    /// next read; 0 once the writer has closed its end and everything has
    /// been read; or `WouldBlock` if nothing has arrived. Makes no call to
    /// the system unless a read is to start, or to be asked how it went.
    ///
    /// # Errors
    ///
    /// `WouldBlock`, and what the read in flight failed with, once.
    pub fn try_read(&self, buf: &mut [MaybeUninit<u8>]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let inner = self.inner();
        let mut side = lock(&inner.read);
        loop {
            match &mut side.state {
                State::Filled { start } => {
                    let start = *start;
                    let slot = side.slot.as_ref().expect("a read that filled its slot");
                    let left = &slot.payload[start..];
                    let taken = left.len().min(buf.len());
                    // SAFETY: both ranges are `taken` bytes long, within their
                    // slices, which do not overlap; the source is initialized.
                    unsafe {
                        ptr::copy_nonoverlapping(left.as_ptr(), buf.as_mut_ptr().cast(), taken);
                    }
                    side.state = if taken == left.len() {
                        State::Idle
                    } else {
                        State::Filled {
                            start: start + taken,
                        }
                    };
                    return Ok(taken);
                }
                State::Ended => return Ok(0),
                State::Failed(_) => side.state.take_error()?,
                State::Reading => {
                    if !side.collect_read(&inner.handle) {
                        return Err(io::ErrorKind::WouldBlock.into());
                    }
                }
                State::Idle | State::Writing { .. } => {
                    side.start_read(&inner.handle);
                    if let State::Reading = side.state {
                        return Err(io::ErrorKind::WouldBlock.into());
                    }
                }
            }
        }
    }

    /// Writes as much of `buf` as the pipe's buffer takes, up to 64 KiB, by
    /// copying it there and starting a write of it, done as far as the
    /// caller can tell; or `WouldBlock` while the last write is in flight.
    ///
    /// # Errors
    ///
    /// `WouldBlock`, what starting the write reports, as `BrokenPipe` for a
    /// reader gone, and what the last write failed with, once.
    pub fn try_write(&self, buf: &[u8]) -> io::Result<usize> {
        self.write_with(buf.len(), |into| {
            into.extend_from_slice(&buf[..buf.len().min(BUFFER)]);
        })
    }

    /// Writes as much of `bufs`, one after the other, as the pipe's buffer
    /// takes, as [`try_write`](Pipe::try_write) does.
    ///
    /// # Errors
    ///
    /// As for [`try_write`](Pipe::try_write).
    pub fn try_write_vectored(&self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        let len = bufs.iter().map(|buf| buf.len()).sum();
        self.write_with(len, |into| {
            for buf in bufs {
                let room = BUFFER - into.len();
                if room == 0 {
                    break;
                }
                into.extend_from_slice(&buf[..buf.len().min(room)]);
            }
        })
    }

    /// Writes what `fill` puts in the pipe's buffer, of what `len` bytes
    /// offer, once no write is in flight.
    fn write_with(&self, len: usize, fill: impl FnOnce(&mut Vec<u8>)) -> io::Result<usize> {
        if len == 0 {
            return Ok(0);
        }
        let inner = self.inner();
        let mut side = lock(&inner.write);
        if !side.collect_write(&inner.handle) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        side.state.take_error()?;
        inner.prepare_write()?;
        let slot = side.slot()?;
        slot.payload.clear();
        fill(&mut slot.payload);
        let written = slot.payload.len();
        let started = Side::write_fragment(slot, &inner.handle, 0);
        let done = side.advance_write(&inner.handle, 0, started);
        if done != 0 && matches!(side.state, State::Failed(_)) {
            // The unsent suffix was not accepted. Leave its error for the
            // next write or flush, as for a deferred failure.
            return Ok(done);
        }
        side.state.take_error()?;
        Ok(written)
    }

    /// Waits with `wait` for the pipe to be readable: for its read in flight,
    /// which this starts if none is, to have completed, with data, the end
    /// or an error, which [`try_read`](Pipe::try_read) then takes.
    ///
    /// # Errors
    ///
    /// What [`HandleWait::poll_wait`] reports if the pipe is not readable.
    pub fn poll_read_ready(
        &self,
        cx: &mut Context<'_>,
        wait: &mut HandleWait,
    ) -> Poll<io::Result<()>> {
        let inner = self.inner();
        let event = {
            let mut side = lock(&inner.read);
            loop {
                match side.state {
                    State::Filled { .. } | State::Ended | State::Failed(_) => {
                        return Poll::Ready(Ok(()));
                    }
                    State::Reading => {
                        if !side.collect_read(&inner.handle) {
                            break side.event().as_raw_handle();
                        }
                    }
                    State::Idle | State::Writing { .. } => side.start_read(&inner.handle),
                }
            }
        };
        // SAFETY: the event is the read side's, which the pipe, borrowed,
        // keeps open.
        let event = unsafe { BorrowedHandle::borrow_raw(event) };
        ready!(wait.poll_wait(cx, event))?;
        Poll::Ready(Ok(()))
    }

    /// Waits with `wait` for the pipe to be writable: for its write in
    /// flight, if one is, to have completed.
    ///
    /// # Errors
    ///
    /// What [`HandleWait::poll_wait`] reports if a write is in flight.
    pub fn poll_write_ready(
        &self,
        cx: &mut Context<'_>,
        wait: &mut HandleWait,
    ) -> Poll<io::Result<()>> {
        // Readiness leaves a deferred error for the next write or flush.
        self.poll_drain(cx, wait, |_| Ok(()))
    }

    /// Waits until the accepted write, including any remaining fragments,
    /// has completed. Reports a deferred write error once. Does not write
    /// an empty buffer, close the pipe, or wait for the peer to read it.
    ///
    /// A missing wait port can give `Unsupported` while a write is still
    /// pending. Dropping the wait or a wait error does not cancel the write.
    pub fn poll_flush(
        &mut self,
        cx: &mut Context<'_>,
        wait: &mut HandleWait,
    ) -> Poll<io::Result<()>> {
        self.poll_drain(cx, wait, State::take_error)
    }

    fn poll_drain(
        &self,
        cx: &mut Context<'_>,
        wait: &mut HandleWait,
        finish: impl FnOnce(&mut State) -> io::Result<()>,
    ) -> Poll<io::Result<()>> {
        let inner = self.inner();
        let mut wait_error = None;
        loop {
            let mut side = lock(&inner.write);
            if side.collect_write(&inner.handle) {
                let result = finish(&mut side.state);
                drop(side);
                wait.cancel();
                return Poll::Ready(result);
            }
            if let Some(err) = wait_error {
                return Poll::Ready(Err(err));
            }
            let event = side.event().as_raw_handle();
            drop(side);
            // SAFETY: the write side keeps this event for the pipe's
            // lifetime. Polling a user waker must not hold its mutex.
            let event = unsafe { BorrowedHandle::borrow_raw(event) };
            // A signal is for one fragment, not necessarily the whole
            // write. Recheck even on an error: completion may have raced
            // registration, in which case no wait is needed.
            wait_error = ready!(wait.poll_wait(cx, event)).err();
        }
    }

    /// The pipe's handle, with its read and write in flight cancelled, and
    /// what they brought, or held, dropped.
    pub fn into_handle(mut self) -> OwnedHandle {
        let inner = self
            .inner
            .take()
            .expect("a pipe has its inner part until dropped");
        // Before drop detaches a write the pipe is the only Arc owner.
        let Inner {
            handle,
            read,
            write,
            ..
        } = Arc::into_inner(inner).expect("a live pipe owns its handle");
        for side in [read, write] {
            let side = side.into_inner().unwrap_or_else(PoisonError::into_inner);
            if side.in_flight()
                && let Some(slot) = &side.slot
            {
                // SAFETY: the handle is open, and the operation in flight the
                // slot's last.
                unsafe { slot.cancel(handle.as_raw_handle()) };
            }
        }
        handle
    }
}

impl AsHandle for Pipe {
    fn as_handle(&self) -> BorrowedHandle<'_> {
        self.inner().handle.as_handle()
    }
}

impl AsRawHandle for Pipe {
    fn as_raw_handle(&self) -> std::os::windows::io::RawHandle {
        self.inner().handle.as_raw_handle()
    }
}

impl Drop for Pipe {
    fn drop(&mut self) {
        let Some(inner) = self.inner.take() else {
            return;
        };
        {
            let read = lock(&inner.read);
            if read.in_flight()
                && let Some(slot) = &read.slot
            {
                // SAFETY: the pipe owns the handle and this read's slot.
                unsafe { slot.cancel(inner.handle.as_raw_handle()) };
            }
        }
        let write = lock(&inner.write);
        if matches!(write.state, State::Writing { .. }) {
            // Even an already-signaled fragment may have a suffix. Submit
            // it on a pool thread, not on the dropping thread, which may
            // exit as soon as drop returns.
            inner.arm_drain(&write);
        }
    }
}

impl fmt::Debug for Pipe {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pipe")
            .field(
                "handle",
                &self
                    .inner
                    .as_ref()
                    .map(|inner| inner.handle.as_raw_handle()),
            )
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::io::{self, Read as _};
    use std::mem::MaybeUninit;
    use std::os::windows::io::AsRawHandle;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Wake, Waker};
    use std::time::{Duration, Instant};

    use ruio_engine::{Build, Engine};

    use super::Pipe;
    use crate::engine::{Builder, Iocp};
    use crate::handle::IoHandle;
    use crate::portable::HandleWait;
    use crate::sys;

    struct Woken(AtomicUsize);

    impl Wake for Woken {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn task() -> (Arc<Woken>, Waker) {
        let woken = Arc::new(Woken(AtomicUsize::new(0)));
        (Arc::clone(&woken), Waker::from(woken))
    }

    /// The two ends of a new named pipe, both opened for overlapped I/O and
    /// associated with no port, whose buffers hold `buffer` bytes each way.
    fn pair(test: &str, buffer: u32) -> (Pipe, Pipe) {
        let (server, client) =
            crate::portable::test_pipe::pair(test, buffer, sys::FILE_FLAG_OVERLAPPED);
        (Pipe::new(server), Pipe::new(client.into()))
    }

    /// Keep the peer open without reading until a staged write is known
    /// to be pending. Pipe quota is a hint, not a limit on kernel buffering.
    fn full(test: &str) -> (Pipe, File, Vec<u8>) {
        let (writer, reader) = crate::portable::test_pipe::pair(test, 1024, 0);
        let writer = Pipe::new(writer);
        let mut queued = Vec::new();
        for byte in 0..64 {
            let chunk = vec![byte; super::BUFFER];
            let n = writer.try_write(&chunk).unwrap();
            queued.extend_from_slice(&chunk[..n]);
            if super::lock(&writer.inner().write).in_flight() {
                return (writer, reader, queued);
            }
        }
        panic!("undrained pipe accepted 4 MiB without backpressure");
    }

    fn wait_for_write(pipe: &Pipe) {
        let side = super::lock(&pipe.inner().write);
        // SAFETY: the staged write owns this manual-reset event. Wait for
        // kernel completion independently of the flush or its waker.
        let signaled = unsafe { sys::WaitForSingleObject(side.event().as_raw_handle(), 5000) };
        assert_eq!(signaled, 0, "write did not complete");
    }

    fn drain(reader: File, len: usize) -> std::thread::JoinHandle<Vec<u8>> {
        std::thread::spawn(move || {
            let mut got = Vec::new();
            reader.take(len as u64).read_to_end(&mut got).unwrap();
            got
        })
    }

    #[test]
    fn flush_after_an_unavailable_wait_does_not_lose_the_write() {
        let (mut writer, reader, queued) = full("flush-retry");
        let mut wait = HandleWait::new();
        let mut cx = Context::from_waker(Waker::noop());
        // No local or foreign port; this error is not a failed write.
        let Poll::Ready(Err(err)) = writer.poll_flush(&mut cx, &mut wait) else {
            panic!("flush of a backpressured pipe needs a wait");
        };
        assert_eq!(err.kind(), io::ErrorKind::Unsupported);
        let reader = drain(reader, queued.len());
        loop {
            wait_for_write(&writer);
            match writer.poll_flush(&mut cx, &mut wait) {
                Poll::Ready(Ok(())) => break,
                // A short completion started the remaining suffix.
                Poll::Ready(Err(err)) => assert_eq!(err.kind(), io::ErrorKind::Unsupported),
                Poll::Pending => panic!("no port on this thread"),
            }
        }
        drop(writer);
        assert_eq!(reader.join().unwrap(), queued);
    }

    #[test]
    fn flush_reports_a_deferred_write_error_once() {
        let (mut writer, reader, _) = full("flush-error");
        drop(reader);
        wait_for_write(&writer);
        let mut wait = HandleWait::new();
        let mut cx = Context::from_waker(Waker::noop());
        // Writability observes completion, not the result.
        assert!(matches!(
            writer.poll_write_ready(&mut cx, &mut wait),
            Poll::Ready(Ok(()))
        ));
        let Poll::Ready(Err(err)) = writer.poll_flush(&mut cx, &mut wait) else {
            panic!("the accepted write failed");
        };
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe, "{err}");
        assert!(matches!(
            writer.poll_flush(&mut cx, &mut wait),
            Poll::Ready(Ok(()))
        ));
    }

    #[test]
    fn a_pending_flush_wakes_when_the_peer_drains() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (mut writer, reader, queued) = full("flush-wake");
        let (woken, waker) = task();
        let mut cx = Context::from_waker(&waker);
        let mut wait = HandleWait::new();
        if let Poll::Ready(result) = writer.poll_flush(&mut cx, &mut wait) {
            panic!("flush was not armed for a wake: {result:?}");
        }
        let reader = drain(reader, queued.len());
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            while woken.0.swap(0, Ordering::SeqCst) == 0 {
                let left = deadline.saturating_duration_since(Instant::now());
                assert!(!left.is_zero(), "flush did not wake");
                engine.park(Some(left)).unwrap();
            }
            if let Poll::Ready(result) = writer.poll_flush(&mut cx, &mut wait) {
                result.unwrap();
                break;
            }
        }
        drop(writer);
        assert_eq!(reader.join().unwrap(), queued);
    }

    /// Reads `pipe` until it has `len` bytes, or ends, waiting on `engine`.
    fn read(engine: &Iocp, pipe: &Pipe, len: usize) -> Vec<u8> {
        let (woken, waker) = task();
        let mut cx = Context::from_waker(&waker);
        let mut wait = HandleWait::new();
        let mut read = Vec::new();
        let started = Instant::now();
        while read.len() < len {
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "read {} bytes",
                read.len()
            );
            let mut buf = vec![MaybeUninit::new(0); (len - read.len()).min(4096)];
            match pipe.try_read(&mut buf) {
                Ok(0) => break,
                // SAFETY: the read initialized as many bytes.
                Ok(taken) => read.extend(
                    buf[..taken]
                        .iter()
                        .map(|byte| unsafe { byte.assume_init() }),
                ),
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    while pipe.poll_read_ready(&mut cx, &mut wait).is_pending() {
                        while woken.0.swap(0, Ordering::SeqCst) == 0 {
                            assert!(started.elapsed() < Duration::from_secs(5), "never readable");
                            engine.park(Some(Duration::from_millis(20))).unwrap();
                        }
                    }
                }
                Err(err) => panic!("the read failed: {err}"),
            }
        }
        read
    }

    #[test]
    fn what_one_end_writes_the_other_reads() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (server, client) = pair("ends", 4096);
        let mut buf = [MaybeUninit::new(0); 8];
        let err = server.try_read(&mut buf).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
        assert_eq!(client.try_write(b"ping").unwrap(), 4);
        assert_eq!(read(&engine, &server, 4), b"ping");
        assert_eq!(server.try_write(b"pong").unwrap(), 4);
        assert_eq!(read(&engine, &client, 4), b"pong");
    }

    #[test]
    fn a_read_takes_what_its_buffer_holds_and_leaves_the_rest() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (server, client) = pair("rest", 4096);
        assert_eq!(client.try_write(b"abcdef").unwrap(), 6);
        assert_eq!(read(&engine, &server, 2), b"ab");
        let mut buf = [MaybeUninit::new(0); 2];
        assert_eq!(server.try_read(&mut buf).unwrap(), 2);
        assert_eq!(read(&engine, &server, 2), b"ef");
    }

    #[test]
    fn a_write_behind_reaches_the_reader_after_the_writer_is_dropped() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (server, client) = pair("behind", 1024);
        let data: Vec<u8> = (0..60_000).map(|i| i as u8).collect();
        assert_eq!(client.try_write(&data).unwrap(), data.len());
        // The pipe's buffer takes a little of it: the rest goes on.
        let (_, waker) = task();
        let mut wait = HandleWait::new();
        assert!(
            client
                .poll_write_ready(&mut Context::from_waker(&waker), &mut wait)
                .is_pending()
        );
        drop(wait);
        drop(client);
        assert_eq!(read(&engine, &server, usize::MAX), data);
    }

    /// Stage a full buffer but issue only its first fragment: real I/O
    /// whose completion leaves an unsent suffix, independent of how the
    /// pipe provider splits an individual WriteFile.
    fn dropped_short_write(test: &str, completed: bool) {
        let (reader, writer) = pair(test, 1024);
        let data: Vec<_> = (0..super::BUFFER)
            .map(|i| ((i + i / 251) % 251) as u8)
            .collect();
        let prefix = data.len() / 2;
        {
            let inner = writer.inner();
            let mut side = super::lock(&inner.write);
            inner.prepare_write().unwrap();
            let slot = side.slot().unwrap();
            slot.payload.extend_from_slice(&data);
            // SAFETY: this fresh slot owns the whole buffer; submit only
            // the prefix and leave the buffer untouched until completion.
            let started = unsafe {
                slot.start_write(
                    inner.handle.as_raw_handle(),
                    0,
                    slot.payload.as_ptr(),
                    prefix as u32,
                )
            }
            .unwrap();
            assert!(matches!(started, super::Started::Later));
            side.state = super::State::Writing { done: 0 };
        }

        let mut received = Vec::new();
        if completed {
            read_until(&reader, &mut received, prefix);
            wait_for_write(&writer);
        } else {
            assert!(super::lock(&writer.inner().write).in_flight());
        }
        // The dropping thread must not need the reader to make progress.
        let draining = Arc::downgrade(writer.inner());
        let (returned, dropped) = std::sync::mpsc::channel();
        let closer = std::thread::spawn(move || {
            drop(writer);
            let _ = returned.send(());
        });
        dropped
            .recv_timeout(Duration::from_secs(5))
            .expect("drop waited for the reader");
        closer.join().unwrap();

        if completed {
            // Hold the peer back until the first callback has issued the
            // suffix and rearmed. Unlocking the side publishes both.
            let owner = draining.upgrade().expect("suffix still outstanding");
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                let write = super::lock(&owner.write);
                if matches!(write.state, super::State::Writing { done } if done >= prefix) {
                    assert!(write.in_flight());
                    break;
                }
                drop(write);
                assert!(Instant::now() < deadline, "suffix not submitted");
                std::thread::yield_now();
            }
        }
        // Ask for one extra byte: only EOF, not a full buffer, can stop
        // the read at the expected length.
        read_until(&reader, &mut received, data.len() + 1);
        assert_eq!(received.len(), data.len());
        assert!(received == data, "a fragment was lost or replayed");
    }

    fn read_until(reader: &Pipe, received: &mut Vec<u8>, limit: usize) {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut buf = [MaybeUninit::new(0); 4096];
        while received.len() < limit {
            assert!(
                Instant::now() < deadline,
                "reader never reached its limit or EOF"
            );
            let want = buf.len().min(limit - received.len());
            match reader.try_read(&mut buf[..want]) {
                Ok(0) => break,
                // SAFETY: try_read initialized the first n bytes.
                Ok(n) => received.extend(buf[..n].iter().map(|b| unsafe { b.assume_init() })),
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => std::thread::yield_now(),
                Err(err) => panic!("pipe read failed: {err}"),
            }
        }
    }

    #[test]
    fn drop_drains_a_completed_short_write() {
        dropped_short_write("drop-completed-prefix", true);
    }

    #[test]
    fn drop_drains_a_pending_short_write() {
        dropped_short_write("drop-pending-prefix", false);
    }

    #[test]
    fn a_detached_pipe_releases_its_owner_if_the_peer_closes() {
        let (writer, reader, _) = full("drop-peer-closed");
        let draining = Arc::downgrade(writer.inner());
        drop(writer);
        drop(reader);
        let deadline = Instant::now() + Duration::from_secs(5);
        while draining.upgrade().is_some() {
            assert!(Instant::now() < deadline, "detached write never retired");
            std::thread::yield_now();
        }
    }

    #[test]
    fn a_reader_reads_the_end_once_the_writer_is_gone() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (server, client) = pair("end", 4096);
        assert_eq!(client.try_write(b"last").unwrap(), 4);
        drop(client);
        assert_eq!(read(&engine, &server, usize::MAX), b"last");
        let mut buf = [MaybeUninit::new(0); 8];
        assert_eq!(server.try_read(&mut buf).unwrap(), 0);
    }

    #[test]
    fn a_write_with_the_reader_gone_fails() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (server, client) = pair("gone", 4096);
        drop(server);
        let err = client.try_write(b"lost").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe, "{err}");
    }

    #[test]
    fn a_pipe_is_read_and_written_from_any_thread() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<Pipe>();
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (server, client) = pair("threads", 4096);
        std::thread::spawn(move || {
            // No engine here: a write that need not wait needs none.
            assert_eq!(client.try_write(b"over").unwrap(), 4);
            let (_, waker) = task();
            let mut wait = HandleWait::new();
            match client.poll_write_ready(&mut Context::from_waker(&waker), &mut wait) {
                Poll::Ready(Ok(())) => {}
                Poll::Ready(Err(err)) => assert_eq!(err.kind(), io::ErrorKind::Unsupported),
                Poll::Pending => panic!("a wait with no engine current"),
            }
        })
        .join()
        .unwrap();
        assert_eq!(read(&engine, &server, 4), b"over");
    }

    #[test]
    fn the_handle_taken_out_has_nothing_in_flight() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (server, client) = pair("taken", 4096);
        let mut buf = [MaybeUninit::new(0); 8];
        assert!(server.try_read(&mut buf).is_err());
        let handle = server.into_handle();
        let server = Pipe::new(handle);
        assert_eq!(client.try_write(b"again").unwrap(), 5);
        assert_eq!(read(&engine, &server, 5), b"again");
    }

    /// A pipe's end that a port has, through a handle of its own on the
    /// same pipe, has no completion of its operations queued to the port,
    /// whose engine would take it for one of its own.
    #[test]
    fn an_end_a_port_has_gets_no_completion_of_its_operations() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (server, client) = pair("ported", 4096);
        let handle = server.into_handle();
        let ported = IoHandle::new(handle.try_clone().unwrap()).unwrap();
        let server = Pipe::new(handle);
        let mut buf = [MaybeUninit::new(0); 8];
        let err = server.try_read(&mut buf).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock, "a read in flight");
        assert_eq!(client.try_write(b"ping").unwrap(), 4);
        assert_eq!(read(&engine, &server, 4), b"ping");
        assert_eq!(server.try_write(b"pong").unwrap(), 4);
        assert_eq!(read(&engine, &client, 4), b"pong");
        engine.park(Some(Duration::from_millis(20))).unwrap();
        drop(ported);
    }
}
