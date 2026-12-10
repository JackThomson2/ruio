//! Waits for sockets to be ready, which any thread may hold and poll: the
//! AFD driver's poll, through a helper handle of each engine's.
//!
//! Winsock's sockets are handles of the AFD driver, which polls one for
//! readiness with an `IOCTL_AFD_POLL` made on any handle of the driver's:
//! the poll completes, as any operation does, to the port that handle is
//! associated with, once the socket has one of the events asked for, and
//! at once if it has one already. The first socket wait on a port opens
//! `\Device\Afd\Ruio` and associates it with that port under the key of
//! the polls. A [`ReadyWait`] uses the current port, or the designated
//! foreign port if no engine is current. The socket itself is not attached
//! to either port. Overlapping AFD polls on the same socket can deliver a
//! read event to a write poll and leave the reader asleep. Each port submits
//! one poll per base socket, for the union of its waiters' events.
//!
//! A poll's slot is shared between the wait and the system: the wait hands
//! the system a reference as it starts the poll, which the engine takes
//! back as it delivers the completion, which comes whatever the outcome. A
//! wait dropped or cancelled on any thread leaves the other waits intact;
//! the last one cancels the poll. An engine dropped cancels the
//! polls made through its handle, and delivers their completions before it
//! closes the port: a wait whose poll was cancelled so wakes its task, and
//! starts again where it is polled next.

use std::cell::UnsafeCell;
use std::collections::HashMap;
use std::fmt;
use std::io;
use std::os::windows::io::{
    AsRawHandle, AsRawSocket, BorrowedSocket, FromRawHandle, OwnedHandle, RawSocket,
};
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::task::{Context, Poll, Waker};

use super::{lock, notify, port};
use crate::engine::{AFD, Shared};
use crate::interests::{Interests, Progress, Update};
use crate::sys;

/// The events of the AFD driver's poll, which [`ReadyWait::poll_ready`]
/// waits for any of, and returns those it found.
pub mod events {
    /// `AFD_POLL_RECEIVE`: data to receive.
    pub const RECEIVE: u32 = 0x0001;
    /// `AFD_POLL_RECEIVE_EXPEDITED`: out-of-band data to receive.
    pub const RECEIVE_EXPEDITED: u32 = 0x0002;
    /// `AFD_POLL_SEND`: room to send.
    pub const SEND: u32 = 0x0004;
    /// `AFD_POLL_DISCONNECT`: the peer shut its sending half down.
    pub const DISCONNECT: u32 = 0x0008;
    /// `AFD_POLL_ABORT`: the connection was reset or aborted.
    pub const ABORT: u32 = 0x0010;
    /// `AFD_POLL_LOCAL_CLOSE`: the socket was closed while polled.
    pub const LOCAL_CLOSE: u32 = crate::interests::LOCAL_CLOSE;
    /// `AFD_POLL_ACCEPT`: a connection for a listener to accept.
    pub const ACCEPT: u32 = 0x0080;
    /// `AFD_POLL_CONNECT_FAIL`: a connection that failed to be made.
    pub const CONNECT_FAIL: u32 = 0x0100;

    /// What a socket that is readable has any of: data, a connection to
    /// accept, its end or an error, which a receive or an accept then takes.
    pub const READABLE: u32 = RECEIVE | DISCONNECT | ACCEPT | ABORT | CONNECT_FAIL;
    /// What a socket that is writable has any of: room, or an error, which
    /// a send then reports; a connection made, too.
    pub const WRITABLE: u32 = SEND | ABORT | CONNECT_FAIL;
}

/// The error a native call's `status` stands for.
fn status_error(status: i32) -> io::Error {
    io::Error::from_raw_os_error(sys::RtlNtStatusToDosError(status) as i32)
}

/// The base socket of `socket`, which the AFD driver's poll names: `socket`
/// itself, unless a layered service provider has made a socket of its own
/// over it, or the provider will not say.
pub fn base_socket(socket: BorrowedSocket<'_>) -> RawSocket {
    let mut base: sys::Socket = sys::INVALID_SOCKET;
    let mut returned = 0;
    // SAFETY: the socket is open, as it is borrowed; the call writes the
    // base socket to `base`, which has room for it, and its size to
    // `returned`, and takes no `OVERLAPPED`, so it completes during the
    // call.
    let failed = unsafe {
        sys::WSAIoctl(
            socket.as_raw_socket() as sys::Socket,
            sys::SIO_BASE_HANDLE,
            ptr::null(),
            0,
            (&raw mut base).cast(),
            size_of::<sys::Socket>() as u32,
            &mut returned,
            ptr::null_mut(),
            ptr::null(),
        )
    };
    if failed != 0 || base == sys::INVALID_SOCKET {
        return socket.as_raw_socket();
    }
    base as RawSocket
}

/// High bit of [`Afd::in_flight`] set by [`Afd::cancel_all`] during shutdown so
/// steady-state poll submissions check closed state without locking `registry`.
const CLOSED_BIT: usize = 1usize << (usize::BITS - 1);

/// The socket polls that complete to one port.
#[derive(Default)]
pub(crate) struct Afd {
    /// Opened lazily on the first submission and read lock-free thereafter.
    handle: OnceLock<OwnedHandle>,
    registry: Mutex<Registry>,
    /// Low bits count in-flight AFD polls; `CLOSED_BIT` marks shutdown.
    in_flight: AtomicUsize,
}

#[derive(Default)]
struct Registry {
    sockets: HashMap<RawSocket, Weak<PollSlot>>,
    closed: bool,
}

impl Registry {
    /// Opens a handle of the driver and associates it with `port`, under the
    /// key of the polls.
    fn open(port: sys::Handle) -> io::Result<OwnedHandle> {
        let name: Vec<u16> = r"\Device\Afd\Ruio".encode_utf16().collect();
        let bytes = (name.len() * 2) as u16;
        let name = sys::UnicodeString {
            length: bytes,
            maximum_length: bytes,
            buffer: name.as_ptr(),
        };
        let attributes = sys::ObjectAttributes {
            length: size_of::<sys::ObjectAttributes>() as u32,
            root_directory: ptr::null_mut(),
            object_name: &name,
            attributes: 0,
            security_descriptor: ptr::null(),
            security_quality_of_service: ptr::null(),
        };
        let mut handle = ptr::null_mut();
        let mut status = sys::IoStatusBlock {
            status: 0,
            information: 0,
        };
        // SAFETY: the attributes, and the name they point to, are read
        // during the call, which writes the handle and the outcome to what
        // it is given.
        let opened = unsafe {
            sys::NtCreateFile(
                &mut handle,
                sys::SYNCHRONIZE,
                &attributes,
                &mut status,
                ptr::null(),
                0,
                sys::FILE_SHARE_READ | sys::FILE_SHARE_WRITE,
                sys::FILE_OPEN,
                0,
                ptr::null(),
                0,
            )
        };
        if opened < sys::STATUS_SUCCESS {
            return Err(status_error(opened));
        }
        // SAFETY: NtCreateFile returned a new handle owned by the caller.
        let afd = unsafe { OwnedHandle::from_raw_handle(handle) };
        // SAFETY: the handle and the port are open, and the handle is new.
        let associated = unsafe { sys::CreateIoCompletionPort(afd.as_raw_handle(), port, AFD, 0) };
        if associated.is_null() {
            return Err(io::Error::last_os_error());
        }
        // Nothing waits for the handle itself to be signaled as its polls
        // complete. Should the system not spare it, it is signaled in vain.
        // SAFETY: the handle is open.
        unsafe {
            sys::SetFileCompletionNotificationModes(handle, sys::FILE_SKIP_SET_EVENT_ON_HANDLE)
        };
        Ok(afd)
    }
}

impl Shared {
    fn socket_slot(self: &Arc<Self>, socket: RawSocket) -> Arc<PollSlot> {
        let sockets = &mut lock(&self.afd.registry).sockets;
        if let Some(slot) = sockets.get(&socket).and_then(Weak::upgrade) {
            return slot;
        }
        let slot = Arc::new(PollSlot::new(Arc::downgrade(self), socket));
        sockets.insert(socket, Arc::downgrade(&slot));
        slot
    }
}

impl Afd {
    pub(crate) fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::Acquire) & !CLOSED_BIT
    }

    #[inline]
    fn is_closed(&self) -> bool {
        self.in_flight.load(Ordering::SeqCst) & CLOSED_BIT != 0
    }

    /// Reserves one in-flight slot if the port has not begun shutting down.
    #[inline]
    fn try_reserve(&self) -> bool {
        let mut cur = self.in_flight.load(Ordering::Acquire);
        loop {
            if cur & CLOSED_BIT != 0 {
                return false;
            }
            match self.in_flight.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::SeqCst,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(next) => cur = next,
            }
        }
    }

    #[inline]
    fn handle(&self, port: &Shared) -> io::Result<Option<&OwnedHandle>> {
        if let Some(afd) = self.handle.get() {
            return Ok(Some(afd));
        }
        self.open_handle(port)
    }

    #[cold]
    #[inline(never)]
    fn open_handle(&self, port: &Shared) -> io::Result<Option<&OwnedHandle>> {
        let registry = lock(&self.registry);
        if registry.closed {
            return Ok(None);
        }
        if let Some(afd) = self.handle.get() {
            return Ok(Some(afd));
        }
        let opened = Registry::open(port.port())?;
        let _ = self.handle.set(opened);
        Ok(self.handle.get())
    }

    #[inline]
    fn cancel_one(&self, request: *mut sys::Overlapped) {
        if let Some(afd) = self.handle.get() {
            // SAFETY: the helper is open. The request identifies a poll
            // whose slot is locked by the caller.
            unsafe { sys::CancelIoEx(afd.as_raw_handle(), request) };
        }
    }

    /// Cancels every poll made through the handle, as the engine is
    /// dropped: their completions still come to the port.
    pub(crate) fn cancel_all(&self) {
        // Lock `registry` so no cold `open_handle` can create a handle after
        // we mark closed and issue `CancelIoEx(NULL)`.
        let mut registry = lock(&self.registry);
        registry.closed = true;
        self.in_flight.fetch_or(CLOSED_BIT, Ordering::SeqCst);
        if let Some(afd) = self.handle.get() {
            // SAFETY: the helper is open; null cancels every pending poll.
            unsafe { sys::CancelIoEx(afd.as_raw_handle(), ptr::null_mut()) };
        }
    }

    /// A failed or timed-out shutdown drain cannot deliver another wake.
    /// Leave the kernel's reference and buffers alone; the closed gate
    /// prevents their reuse. Only retire the logical waits.
    pub(crate) fn retire_remaining(&self) {
        let sockets = std::mem::take(&mut lock(&self.registry).sockets);
        for slot in sockets.into_values().filter_map(|weak| weak.upgrade()) {
            let mut state = lock(&slot.state);
            slot.restarted.store(true, Ordering::Release);
            let wakers = state.complete(None, true);
            drop(state);
            wakers.for_each(notify);
        }
    }
}

/// A wait for a socket to be ready, which any thread may hold and poll.
/// It starts an AFD poll on the current port, or the selected foreign
/// port. The poll completes once the socket has one of the events
/// asked for. The socket itself is not attached to the port, so several
/// waits may share one poll. Dropped or cancelled on any thread, it
/// withdraws only its own interest. An engine dropped first cancels the
/// polls made through its handle; waits restart where they are next polled.
///
/// [`poll_ready`](ReadyWait::poll_ready) starts it, and is ready with the
/// events that the socket has once it has any of those asked for; the wait
/// is then idle, for the next poll to start again.
#[derive(Default)]
pub struct ReadyWait {
    slot: Option<Arc<PollSlot>>,
    key: Option<usize>,
}

/// Cached AFD poll slot retained by a [`Socket`](super::Socket) so successive
/// [`ReadyWait`] operations reuse the same slot without hitting the registry
/// map or reallocating.
pub(super) type PollSlotCache = OnceLock<Arc<PollSlot>>;

/// A poll and where it stands, which the wait shares with the system while
/// the poll is in flight.
pub(super) struct PollSlot {
    port: Weak<Shared>,
    socket: RawSocket,
    /// Set before engine shutdown transitions waiters to `Restart`, allowing
    /// `ReadyWait::is_waiting` to skip locking `state` on live engines.
    restarted: AtomicBool,
    /// Where the system writes the poll's outcome; its address names the
    /// poll to cancel it.
    status: UnsafeCell<sys::IoStatusBlock>,
    /// The poll, which the system reads, and writes back with the events.
    info: UnsafeCell<sys::AfdPollInfo>,
    state: Mutex<Interests>,
}

// SAFETY: the status block and the poll are written by the system while the
// poll is in flight, and by the thread that starts it or delivers its
// completion otherwise, which the state, behind its lock, tells apart.
unsafe impl Send for PollSlot {}

// SAFETY: as for `Send`.
unsafe impl Sync for PollSlot {}

impl ReadyWait {
    /// A wait that has not started.
    pub const fn new() -> Self {
        Self {
            slot: None,
            key: None,
        }
    }

    /// Whether the wait has started and has not been ready since: its poll
    /// is in flight, or has completed with what the next
    /// [`poll_ready`](ReadyWait::poll_ready) returns, which so goes on with
    /// it rather than ask the socket.
    pub fn is_waiting(&self) -> bool {
        let Some((slot, key)) = self.slot.as_ref().zip(self.key) else {
            return false;
        };
        if !slot.restarted.load(Ordering::Acquire) {
            return true;
        }
        lock(&slot.state).is_waiting(key)
    }

    /// Waits for `socket`, a base socket as [`base_socket`] gives it, to have
    /// any of `events`, the bits of [`events`]: starts a poll through the
    /// current or foreign port, if none is in flight, keeps `cx`'s
    /// waker to wake once it completes, and is ready then with the events
    /// the socket has, which may be none. A socket that has some already
    /// makes the poll complete at the engine's next turn. The wait is idle
    /// once it has been ready, and the next poll starts it again.
    ///
    /// Polled again while its poll is in flight, the wait goes on where it
    /// started, whichever thread polls it, and wakes the task of the latest
    /// poll, for the events it started with; if the engine it started on
    /// was dropped meanwhile, which woke its task, it starts again where it
    /// is polled.
    ///
    /// # Errors
    ///
    /// `Unsupported` if the wait has to start and there is no live port,
    /// and what the system reports for a poll that fails.
    pub fn poll_ready(
        &mut self,
        cx: &mut Context<'_>,
        socket: BorrowedSocket<'_>,
        events: u32,
    ) -> Poll<io::Result<u32>> {
        self.poll_ready_with(cx, socket, events, None)
    }

    /// As [`poll_ready`](ReadyWait::poll_ready), reusing `cached` to avoid
    /// allocating a [`PollSlot`] or locking the AFD registry map per wait.
    pub(super) fn poll_ready_cached(
        &mut self,
        cx: &mut Context<'_>,
        socket: BorrowedSocket<'_>,
        events: u32,
        cached: &PollSlotCache,
    ) -> Poll<io::Result<u32>> {
        self.poll_ready_with(cx, socket, events, Some(cached))
    }

    fn poll_ready_with(
        &mut self,
        cx: &mut Context<'_>,
        socket: BorrowedSocket<'_>,
        events: u32,
        cached: Option<&PollSlotCache>,
    ) -> Poll<io::Result<u32>> {
        if let (Some(slot), Some(key)) = (&self.slot, self.key) {
            let mut state = lock(&slot.state);
            let (progress, replaced) = state.progress(key, cx.waker());
            let result = match progress {
                Progress::Pending => {
                    drop(state);
                    drop(replaced);
                    return Poll::Pending;
                }
                Progress::Ready(found) => Some(found.map_err(status_error)),
                Progress::Rearm if slot.socket == socket.as_raw_socket() => {
                    // A wider poll still belongs on the original port.
                    // No runtime need be current where this task moved.
                    match slot.update(&mut state, socket, None) {
                        Some(Ok(())) => {
                            drop(state);
                            drop(replaced);
                            return Poll::Pending;
                        }
                        Some(Err(err)) => Some(Err(err)),
                        None => None,
                    }
                }
                Progress::Rearm | Progress::Restart => None,
            };
            let saved = state.remove(key);
            drop(state);
            drop(replaced);
            drop(saved);
            self.key = None;
            if let Some(result) = result {
                return Poll::Ready(result);
            }
        }
        let raw = socket.as_raw_socket();
        let waker = cx.waker().clone();
        // Drop any recovered waker after `with_current_or_foreign` releases
        // the TLS borrow of `CURRENT`.
        let mut drop_outside = None;
        let started = port::with_current_or_foreign(|port| {
            let slot = match &self.slot {
                Some(slot) if slot.socket == raw && slot.port.as_ptr() == Arc::as_ptr(port) => slot,
                _ => self.slot.insert(match cached.and_then(OnceLock::get) {
                    Some(slot) if slot.socket == raw && slot.port.as_ptr() == Arc::as_ptr(port) => {
                        Arc::clone(slot)
                    }
                    _ => {
                        let slot = port.socket_slot(raw);
                        if let Some(cached) = cached {
                            let _ = cached.set(Arc::clone(&slot));
                        }
                        slot
                    }
                }),
            };
            let mut state = lock(&slot.state);
            let key = state.add(events, waker);
            if let Err(err) = slot
                .update(&mut state, socket, Some(port))
                .unwrap_or_else(|| Err(port::closed()))
            {
                drop_outside = state.remove(key);
                drop(state);
                return Err(err);
            }
            self.key = Some(key);
            Ok(())
        });
        drop(drop_outside);
        started.map_or_else(|err| Poll::Ready(Err(err)), |()| Poll::Pending)
    }

    /// Ends the wait, if its poll is in flight, and forgets what a poll that
    /// completed found: the next poll starts again.
    pub fn cancel(&mut self) {
        if let (Some(slot), Some(key)) = (&self.slot, self.key.take()) {
            let mut state = lock(&slot.state);
            let (saved, cancel) = state.withdraw(key);
            if cancel && let Some(port) = slot.port.upgrade() {
                port.afd.cancel_one(slot.status.get().cast());
            }
            drop(state);
            drop(saved);
        }
    }
}

impl Drop for ReadyWait {
    fn drop(&mut self) {
        self.cancel();
    }
}

impl fmt::Debug for ReadyWait {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadyWait")
            .field("waiting", &self.is_waiting())
            .finish()
    }
}

impl PollSlot {
    fn new(port: Weak<Shared>, socket: RawSocket) -> Self {
        Self {
            port,
            socket,
            restarted: AtomicBool::new(false),
            status: UnsafeCell::new(sys::IoStatusBlock {
                status: 0,
                information: 0,
            }),
            info: UnsafeCell::new(sys::AfdPollInfo {
                timeout: i64::MAX,
                number_of_handles: 0,
                exclusive: 0,
                handles: [sys::AfdPollHandleInfo {
                    handle: ptr::null_mut(),
                    events: 0,
                    status: 0,
                }],
            }),
            state: Mutex::new(Interests::default()),
        }
    }

    /// Applies the waiters' mask on their port; `None` if that port has
    /// closed. Uses the lock-free cached AFD handle and `CLOSED_BIT` gate to
    /// order submission against `cancel_all` without locking `registry`.
    fn update(
        self: &Arc<Self>,
        state: &mut Interests,
        socket: BorrowedSocket<'_>,
        known_port: Option<&Arc<Shared>>,
    ) -> Option<io::Result<()>> {
        let upgraded;
        let port = match known_port {
            Some(port) => port,
            None => {
                upgraded = self.port.upgrade()?;
                &upgraded
            }
        };
        if port.afd.is_closed() {
            return None;
        }
        match state.update() {
            Update::Arm(mask) => {
                let handle = match port.afd.handle(port) {
                    Ok(Some(handle)) => handle,
                    Ok(None) => {
                        state.refused();
                        return None;
                    }
                    Err(err) => {
                        state.refused();
                        return Some(Err(err));
                    }
                };
                if !port.afd.try_reserve() {
                    state.refused();
                    return None;
                }
                let result = self.start(handle, socket, mask);
                if result.is_ok() {
                    // If shutdown ran concurrently after `try_reserve`,
                    // ensure this newly queued poll is cancelled too.
                    if port.afd.is_closed() {
                        port.afd.cancel_one(self.status.get().cast());
                    }
                } else {
                    port.afd.in_flight.fetch_sub(1, Ordering::Release);
                    state.refused();
                }
                Some(result)
            }
            Update::Cancel => {
                port.afd.cancel_one(self.status.get().cast());
                Some(Ok(()))
            }
            Update::None => Some(Ok(())),
        }
    }

    /// Called with the slot locked, after the preceding completion has
    /// been delivered. Only the polling caller supplies a live socket:
    /// completion handling never resubmits I/O using a saved handle value.
    fn start(
        self: &Arc<Self>,
        handle: &OwnedHandle,
        socket: BorrowedSocket<'_>,
        events: u32,
    ) -> io::Result<()> {
        // SAFETY: only an idle slot can issue Update::Arm, and the caller
        // holds its lock throughout submission. No previous request can
        // still use the status block or the poll.
        unsafe {
            *self.status.get() = sys::IoStatusBlock {
                status: sys::STATUS_PENDING as usize,
                information: 0,
            };
        }
        // SAFETY: as for the status block.
        unsafe {
            *self.info.get() = sys::AfdPollInfo {
                timeout: i64::MAX,
                number_of_handles: 1,
                exclusive: 0,
                handles: [sys::AfdPollHandleInfo {
                    handle: ptr::without_provenance_mut(socket.as_raw_socket() as usize),
                    events,
                    status: 0,
                }],
            };
        }
        let context = Arc::into_raw(Arc::clone(self));
        let info = self.info.get();
        let len = size_of::<sys::AfdPollInfo>() as u32;
        // SAFETY: the helper's handle is borrowed and open; the status
        // block and the poll stay where they are, in the slot, until the
        // completion is delivered, which the reference the completion
        // carries keeps alive; and the poll names the socket, which the
        // caller keeps open, or the driver reports closed.
        let status = unsafe {
            sys::NtDeviceIoControlFile(
                handle.as_raw_handle(),
                ptr::null_mut(),
                ptr::null(),
                context.cast_mut().cast(),
                self.status.get(),
                sys::IOCTL_AFD_POLL,
                info.cast_const().cast(),
                len,
                info.cast(),
                len,
            )
        };
        // An error, as opposed to a warning, that the call returns is one
        // the system failed the poll with before taking it; anything else
        // has its completion come to the port.
        if (status as u32) < 0xC000_0000 {
            return Ok(());
        }
        // SAFETY: the reference `into_raw` made for the system, which did
        // not take it.
        drop(unsafe { Arc::from_raw(context) });
        Err(status_error(status))
    }

    fn complete(&self, afd: &Afd, closing: bool) -> impl Iterator<Item = Waker> + use<> {
        let mut state = lock(&self.state);
        if closing {
            self.restarted.store(true, Ordering::Release);
        }
        afd.in_flight.fetch_sub(1, Ordering::Release);
        // SAFETY: the poll has completed, and its completion is being
        // delivered, so the system has finished with the status block,
        // which is read here alone.
        let status = unsafe { (*self.status.get()).status } as u32 as i32;
        // SAFETY: as for the status block.
        let info = unsafe { *self.info.get() };
        let outcome = if status == sys::STATUS_CANCELLED {
            None
        } else if status < sys::STATUS_SUCCESS {
            Some(Err(status))
        } else if info.number_of_handles == 0 {
            Some(Ok(0))
        } else {
            // The socket's status tells what an event the poll found means,
            // as a refused connection's comes with `CONNECT_FAIL`, which the
            // socket's own error then gives; it fails the wait only when the
            // poll found no event.
            let socket = info.handles[0];
            if socket.events == 0 && socket.status < sys::STATUS_SUCCESS {
                Some(Err(socket.status))
            } else {
                Some(Ok(socket.events))
            }
        };
        state.complete(outcome, closing)
    }
}

impl Drop for PollSlot {
    fn drop(&mut self) {
        let Some(port) = self.port.upgrade() else {
            return;
        };
        let sockets = &mut lock(&port.afd.registry).sockets;
        if sockets
            .get(&self.socket)
            .is_some_and(|entry| ptr::eq(entry.as_ptr(), self))
        {
            sockets.remove(&self.socket);
        }
    }
}

/// Delivers the completion of a poll that `entry` hands back: records its
/// outcome, wakes its wait's task if the wait still waits, and lets go of
/// the reference the system had.
///
/// # Safety
///
/// `entry` must be the completion of a poll that [`ReadyWait`] started
/// through a handle of the engine's, which the port hands back once.
pub(crate) unsafe fn complete(entry: &sys::OverlappedEntry, afd: &Afd, closing: bool) {
    // SAFETY: by the caller's promise, the completion carries the reference
    // that the poll's start made for the system, which it hands back once.
    let slot = unsafe { Arc::from_raw(entry.overlapped.cast_const().cast::<PollSlot>()) };
    slot.complete(afd, closing).for_each(notify);
}

#[cfg(test)]
mod tests {
    use std::future::{Future, poll_fn};
    use std::io::{self, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::os::windows::io::{AsRawSocket, AsSocket, BorrowedSocket};
    use std::pin::pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Wake, Waker};
    use std::thread;
    use std::time::{Duration, Instant};

    use ruio_engine::{Build, Engine};

    use super::{ReadyWait, base_socket, events};
    use crate::engine::{Builder, Iocp};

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

    /// A connected pair of nonblocking streams over loopback, and the
    /// listener.
    fn pair() -> (TcpListener, TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        server.set_nonblocking(true).unwrap();
        (listener, client, server)
    }

    fn base(socket: &impl AsSocket) -> BorrowedSocket<'_> {
        let raw = base_socket(socket.as_socket());
        assert_eq!(raw, socket.as_socket().as_raw_socket());
        socket.as_socket()
    }

    /// Turns `engine` until `wait`'s poll of `socket` for `events` is ready,
    /// for up to five seconds, and gives what it found.
    fn ready(engine: &Iocp, wait: &mut ReadyWait, socket: BorrowedSocket<'_>, events: u32) -> u32 {
        let (woken, waker) = task();
        let mut cx = Context::from_waker(&waker);
        let started = Instant::now();
        loop {
            if let Poll::Ready(found) = wait.poll_ready(&mut cx, socket, events) {
                return found.unwrap();
            }
            turn_until_woken(engine, &woken, started);
        }
    }

    fn turn_until_woken(engine: &Iocp, woken: &Woken, started: Instant) {
        while woken.0.swap(0, Ordering::SeqCst) == 0 {
            assert!(started.elapsed() < Duration::from_secs(5), "never woken");
            engine.park(Some(Duration::from_millis(50))).unwrap();
        }
    }

    fn in_flight(engine: &Iocp) -> String {
        format!("{engine:?}")
    }

    #[test]
    fn a_socket_is_readable_once_data_arrives() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (_listener, mut client, server) = pair();
        let mut wait = ReadyWait::new();
        let (_, waker) = task();
        let polled = wait.poll_ready(
            &mut Context::from_waker(&waker),
            base(&server),
            events::READABLE,
        );
        assert!(polled.is_pending());
        assert!(wait.is_waiting());
        client.write_all(b"x").unwrap();
        let found = ready(&engine, &mut wait, base(&server), events::READABLE);
        assert_ne!(found & events::RECEIVE, 0, "found {found:#x}");
        assert!(!wait.is_waiting());
        assert!(in_flight(&engine).contains("in_flight: 0"));
    }

    #[test]
    fn a_socket_with_room_is_writable_at_the_next_turn() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (_listener, _client, server) = pair();
        let mut wait = ReadyWait::new();
        for _ in 0..3 {
            let found = ready(&engine, &mut wait, base(&server), events::WRITABLE);
            assert_ne!(found & events::SEND, 0, "found {found:#x}");
        }
    }

    #[test]
    fn duplex_waits_share_one_native_poll_but_not_their_readiness() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (_listener, mut peer, server) = pair();
        let base = base(&server);
        // Leave the peer's receive window full. Its marker must wake the
        // reader without the peer having to drain our writes first.
        let chunk = [0; 16 << 10];
        let mut sent = 0;
        loop {
            match (&server).write(&chunk) {
                Ok(0) => panic!("socket closed while filling it"),
                Ok(n) => sent += n as u64,
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => break,
                Err(err) => panic!("filling socket: {err}"),
            }
        }
        let (mut read, mut write) = (ReadyWait::new(), ReadyWait::new());
        let (writer_woken, writer_waker) = task();
        let mut writer_cx = Context::from_waker(&writer_waker);
        assert!(
            write
                .poll_ready(&mut writer_cx, base, events::WRITABLE)
                .is_pending()
        );
        let (woken, waker) = task();
        let mut cx = Context::from_waker(&waker);
        assert!(
            read.poll_ready(&mut cx, base, events::READABLE)
                .is_pending()
        );
        assert!(in_flight(&engine).contains("in_flight: 1"));
        turn_until_woken(&engine, &woken, Instant::now());
        // Rearm the union from a thread without a runtime. The original
        // port must still deliver its completion.
        thread::scope(|scope| {
            scope
                .spawn(|| {
                    assert!(
                        read.poll_ready(&mut Context::from_waker(&waker), base, events::READABLE)
                            .is_pending()
                    )
                })
                .join()
                .unwrap();
        });
        peer.write_all(b"x").unwrap();
        turn_until_woken(&engine, &woken, Instant::now());
        let bits = ready(&engine, &mut read, base, events::READABLE);
        assert_ne!(bits & events::RECEIVE, 0);
        assert_eq!(bits & events::SEND, 0);
        let mut marker = [0];
        (&server).read_exact(&mut marker).unwrap();
        assert_eq!(marker, *b"x");

        // The earlier cancellation already scheduled the writer. If it
        // still has no room, only a new wake may let it poll again.
        assert!(writer_woken.0.swap(0, Ordering::SeqCst) > 0);
        let writable = write.poll_ready(&mut writer_cx, base, events::WRITABLE);
        peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        assert_eq!(
            io::copy(&mut (&peer).take(sent), &mut io::sink()).unwrap(),
            sent
        );
        let bits = match writable {
            Poll::Ready(result) => result.unwrap(),
            Poll::Pending => {
                turn_until_woken(&engine, &writer_woken, Instant::now());
                ready(&engine, &mut write, base, events::WRITABLE)
            }
        };
        assert_ne!(bits & events::SEND, 0);
        assert_eq!(bits & events::RECEIVE, 0);
        (&server).write_all(b"y").unwrap();
        peer.read_exact(&mut marker).unwrap();
        assert_eq!(marker, *b"y");
    }

    #[test]
    fn a_listener_is_readable_once_a_connection_arrives() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut wait = ReadyWait::new();
        let (_, waker) = task();
        let polled = wait.poll_ready(
            &mut Context::from_waker(&waker),
            base(&listener),
            events::READABLE,
        );
        assert!(polled.is_pending());
        let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let found = ready(&engine, &mut wait, base(&listener), events::READABLE);
        assert_ne!(found & events::ACCEPT, 0, "found {found:#x}");
        assert!(listener.accept().is_ok());
    }

    #[test]
    fn a_peer_that_shuts_down_makes_the_socket_readable() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (_listener, client, server) = pair();
        let mut wait = ReadyWait::new();
        let (_, waker) = task();
        let polled = wait.poll_ready(
            &mut Context::from_waker(&waker),
            base(&server),
            events::READABLE,
        );
        assert!(polled.is_pending());
        drop(client);
        let found = ready(&engine, &mut wait, base(&server), events::READABLE);
        assert_ne!(
            found & (events::DISCONNECT | events::ABORT),
            0,
            "found {found:#x}"
        );
    }

    #[test]
    fn a_dropped_wait_cancels_its_poll() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (_listener, mut client, server) = pair();
        let (woken, waker) = task();
        let mut wait = ReadyWait::new();
        let polled = wait.poll_ready(
            &mut Context::from_waker(&waker),
            base(&server),
            events::READABLE,
        );
        assert!(polled.is_pending());
        assert!(in_flight(&engine).contains("in_flight: 1"));
        // Dropped on another thread, it cancels its poll, whose completion
        // comes with nobody to wake.
        thread::spawn(move || drop(wait)).join().unwrap();
        let started = Instant::now();
        while !in_flight(&engine).contains("in_flight: 0") {
            assert!(started.elapsed() < Duration::from_secs(5));
            engine.park(Some(Duration::from_millis(10))).unwrap();
        }
        client.write_all(b"x").unwrap();
        engine.park(Some(Duration::from_millis(20))).unwrap();
        assert_eq!(woken.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn a_wait_polled_on_another_thread_wakes_its_task_there() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (_listener, mut client, server) = pair();
        let (_, waker) = task();
        let mut wait = ReadyWait::new();
        let polled = wait.poll_ready(
            &mut Context::from_waker(&waker),
            base(&server),
            events::READABLE,
        );
        assert!(polled.is_pending());
        let socket = server.as_raw_socket();
        let waiter = thread::spawn(move || {
            // SAFETY: the test keeps the socket open until the thread ends.
            let socket = unsafe { BorrowedSocket::borrow_raw(socket) };
            let (woken, waker) = task();
            let mut cx = Context::from_waker(&waker);
            assert!(
                wait.poll_ready(&mut cx, socket, events::READABLE)
                    .is_pending()
            );
            let started = Instant::now();
            while woken.0.load(Ordering::SeqCst) == 0 {
                assert!(started.elapsed() < Duration::from_secs(5), "never woken");
                thread::sleep(Duration::from_millis(1));
            }
            match wait.poll_ready(&mut cx, socket, events::READABLE) {
                Poll::Ready(Ok(found)) => assert_ne!(found & events::RECEIVE, 0),
                other => panic!("the wait gave {other:?}"),
            }
        });
        thread::sleep(Duration::from_millis(20));
        client.write_all(b"x").unwrap();
        while !waiter.is_finished() {
            engine.park(Some(Duration::from_millis(10))).unwrap();
        }
        waiter.join().unwrap();
        drop(server);
    }

    #[test]
    fn a_dropped_engine_cancels_its_polls_which_start_again_elsewhere() {
        let (_listener, mut client, server) = pair();
        let (woken, waker) = task();
        let mut cx = Context::from_waker(&waker);
        let mut wait = ReadyWait::new();
        {
            let first = Builder::new().build().unwrap();
            let _entered = first.enter();
            let polled = wait.poll_ready(&mut cx, base(&server), events::READABLE);
            assert!(polled.is_pending());
        }
        assert_eq!(woken.0.load(Ordering::SeqCst), 1);
        assert!(!wait.is_waiting());
        let second = Builder::new().build().unwrap();
        let _entered = second.enter();
        assert!(
            wait.poll_ready(&mut cx, base(&server), events::READABLE)
                .is_pending()
        );
        client.write_all(b"x").unwrap();
        let found = ready(&second, &mut wait, base(&server), events::READABLE);
        assert_ne!(found & events::RECEIVE, 0, "found {found:#x}");
    }

    #[test]
    fn a_wait_with_no_engine_current_is_unsupported() {
        let (_listener, _client, server) = pair();
        let mut wait = ReadyWait::new();
        let polled = pin!(poll_fn(|cx| wait.poll_ready(
            cx,
            base(&server),
            events::READABLE
        )));
        let (_, waker) = task();
        match polled.poll(&mut Context::from_waker(&waker)) {
            Poll::Ready(Err(err)) => assert_eq!(err.kind(), io::ErrorKind::Unsupported),
            other => panic!("the wait gave {other:?}"),
        }
    }
}
