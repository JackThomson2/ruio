//! One admitted write per stream. The caller sends one batch; only an
//! unfinished send needs a task to keep its buffers and descriptor alive.

use std::cell::{Cell, OnceCell, RefCell};
use std::fmt;
use std::future::poll_fn;
use std::io;
use std::mem;
use std::os::fd::AsFd;
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::task::{Context, Poll, Waker, ready};
use std::time::Duration;

use super::engine::{Interest, Registration};
use socket2::SockRef;

use super::{op::Deadline, stream::poll_write_all_vectored, vectored::Cursor};
use crate::buf::IoBufs;

#[derive(Clone, Copy, Debug, Default)]
enum Phase {
    #[default]
    Idle,
    Sending,
    OsError(i32),
    Failed(io::ErrorKind),
}

impl Phase {
    fn status(self) -> Option<io::Result<()>> {
        match self {
            Self::Idle => Some(Ok(())),
            Self::Sending => None,
            Self::OsError(code) => Some(Err(io::Error::from_raw_os_error(code))),
            Self::Failed(kind) => Some(Err(kind.into())),
        }
    }
}

#[derive(Debug, Default)]
struct State {
    phase: Cell<Phase>,
    // Each pending writer owns its waker. Cancellation must not leave a
    // task pinned behind a peer that might never read.
    waiters: RefCell<Vec<Weak<Waker>>>,
}

impl State {
    fn finish(&self, phase: Phase) {
        self.phase.set(phase);
        let mut waiters = mem::take(&mut *self.waiters.borrow_mut());
        for waker in waiters.drain(..).filter_map(|weak| weak.upgrade()) {
            waker.wake_by_ref();
        }
        let mut current = self.waiters.borrow_mut();
        if current.is_empty() {
            *current = waiters;
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct Behind {
    state: OnceCell<Rc<State>>,
    /// The writers that may wait for the stream's registration to be
    /// writable between any two of their polls: each write past the gate
    /// until its [`Turn`] drops, and a `PollStream` for the stream's life.
    #[cfg(ruio_epoll)]
    writers: Cell<usize>,
}

impl Behind {
    pub(super) fn status(&self) -> Option<io::Result<()>> {
        self.state
            .get()
            .map_or(Phase::Idle, |s| s.phase.get())
            .status()
    }

    pub(super) fn poll_done(
        &self,
        cx: &mut Context<'_>,
        waiter: &mut Option<Rc<Waker>>,
    ) -> Poll<io::Result<()>> {
        let Some(state) = self.state.get() else {
            return Poll::Ready(Ok(()));
        };
        loop {
            if let Some(result) = state.phase.get().status() {
                if waiter.take().is_some() {
                    // Dropping a waker may run user code.
                    continue;
                }
                return Poll::Ready(result);
            }
            let waker = match &mut *waiter {
                Some(w) if w.will_wake(cx.waker()) => w,
                slot => slot.insert(Rc::new(cx.waker().clone())),
            };
            if !matches!(state.phase.get(), Phase::Sending) {
                continue;
            }
            let weak = Rc::downgrade(waker);
            let mut waits = state.waiters.borrow_mut();
            if !waits.iter().any(|w| w.ptr_eq(&weak)) {
                waits.retain(|w| w.strong_count() != 0);
                waits.push(weak);
            }
            return Poll::Pending;
        }
    }

    /// Counts a writer that may wait on the stream's registration, until
    /// its turn drops or, for one that owns the stream, for good.
    pub(super) fn count_writer(&self) {
        #[cfg(ruio_epoll)]
        self.writers.set(self.writers.get() + 1);
    }

    fn release_writer(&self) {
        #[cfg(ruio_epoll)]
        self.writers.set(self.writers.get() - 1);
    }

    /// On epoll, share the stream's persistent watch if no other writer
    /// can claim its one write wait. Otherwise give the tail a descriptor
    /// of its own, as on kqueue with its one-shot filter.
    fn tail_registration(&self, stream: &Registration) -> io::Result<Registration> {
        #[cfg(ruio_epoll)]
        if self.writers.get() == 0 {
            return Ok(stream.clone());
        }
        super::current().and_then(|handle| handle.register(stream.as_fd()))
    }

    fn begin(&self) -> Completion {
        let state = self.state.get_or_init(Rc::default);
        state.phase.set(Phase::Sending);
        Completion(Some(Rc::clone(state)))
    }

    fn fail(&self, err: &io::Error) {
        let phase = err
            .raw_os_error()
            .map_or(Phase::Failed(err.kind()), Phase::OsError);
        self.state.get_or_init(Rc::default).finish(phase);
    }
}

/// A write's turn on the stream: first the wait for an admitted write to
/// finish, then its place among the writers until it completes or drops.
#[derive(Debug)]
pub(super) enum Turn<'a> {
    Waiting(Flush<'a>),
    Writing(&'a Behind),
}

impl<'a> Turn<'a> {
    pub(super) fn new(behind: &'a Behind) -> Self {
        Self::Waiting(Flush::new(behind))
    }

    /// Waits for an admitted write to finish, once.
    pub(super) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Self::Waiting(flush) = self {
            ready!(Pin::new(&mut *flush).poll(cx))?;
            let behind = flush.behind;
            behind.count_writer();
            *self = Self::Writing(behind);
        }
        Poll::Ready(Ok(()))
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        if let Self::Writing(behind) = *self {
            behind.release_writer();
        }
    }
}

/// Settle the gate even if the runtime drops the task before its first
/// poll. Never overwrite the result of a subsequent send from Drop.
struct Completion(Option<Rc<State>>);

impl Completion {
    fn finish(mut self, result: io::Result<()>) -> io::Result<()> {
        if let Some(state) = self.0.take() {
            state.finish(match &result {
                Ok(()) => Phase::Idle,
                Err(err) => err
                    .raw_os_error()
                    .map_or(Phase::Failed(err.kind()), Phase::OsError),
            });
        }
        result
    }
}

impl Drop for Completion {
    fn drop(&mut self) {
        if let Some(state) = self.0.take() {
            state.finish(Phase::OsError(libc::ECANCELED));
        }
    }
}

/// Waits for the accepted write to finish. A failed send is reported by
/// every subsequent flush, write and shutdown, but does not prevent reads.
#[derive(Debug)]
#[must_use = "a flush does nothing until polled"]
pub struct Flush<'a> {
    behind: &'a Behind,
    waiter: Option<Rc<Waker>>,
}

impl<'a> Flush<'a> {
    pub(super) fn new(behind: &'a Behind) -> Self {
        Self {
            behind,
            waiter: None,
        }
    }
}

impl Future for Flush<'_> {
    type Output = io::Result<()>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        this.behind.poll_done(cx, &mut this.waiter)
    }
}

/// Admits an owned vectored write on the socket's running runtime. Once
/// admitted it completes even if the stream is dropped. Use `flush` to
/// wait for delivery to the socket or learn of a subsequent send error.
#[must_use = "a write does nothing until polled"]
pub struct WriteBehind<'a, V> {
    registration: &'a Registration,
    gate: Flush<'a>,
    bufs: Option<V>,
    timeout: Option<Duration>,
}

impl<'a, V: IoBufs> WriteBehind<'a, V> {
    pub(super) fn new(registration: &'a Registration, behind: &'a Behind, bufs: V) -> Self {
        Self {
            registration,
            gate: Flush::new(behind),
            bufs: Some(bufs),
            timeout: None,
        }
    }

    /// Bounds the send from admission, not the wait for a previous send.
    /// Timing out an admitted write fails the stream's later writes.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.timeout = Some(duration);
        self
    }
}

// The buffers are owned, not pinned.
impl<V> Unpin for WriteBehind<'_, V> {}

impl<V> fmt::Debug for WriteBehind<'_, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WriteBehind")
            .field("gate", &self.gate)
            .finish_non_exhaustive()
    }
}

impl<V: IoBufs> Future for WriteBehind<'_, V> {
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        // Check before sending a prefix: a tail needs a local task on the
        // same runtime that will drive the readiness registration.
        if !this.registration.is_current() || !ruio_executor::in_runtime() {
            return Poll::Ready(Err(io::Error::other(
                "write_behind needs the socket's running runtime",
            )));
        }
        let budget = ready!(crate::coop::poll_proceed(cx));
        ready!(Pin::new(&mut this.gate).poll(cx))?;
        let bufs = this.bufs.take().expect("polled after completion");
        let behind = this.gate.behind;
        let stream = this.registration;
        let mut cursor = Cursor::default();
        let socket = SockRef::from(stream);
        let first = loop {
            match cursor.send(&socket, &bufs) {
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                result => break result,
            }
        };
        budget.made_progress();
        let blocked = match first {
            Ok(true) => return Poll::Ready(Ok(())),
            // A short send may only have reached the batch's limit.
            Ok(false) => false,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => true,
            Err(e) => {
                behind.fail(&e);
                return Poll::Ready(Err(e));
            }
        };

        let done = behind.begin();
        let mut deadline = Deadline::Started(this.timeout.map(crate::time::sleep));
        let reg = match behind.tail_registration(stream) {
            Ok(reg) => reg,
            Err(e) => return Poll::Ready(done.finish(Err(e))),
        };
        if blocked {
            reg.clear_ready(Interest::Writable);
        }
        drop(crate::spawn(async move {
            let mut wait = None;
            let result = poll_fn(|cx| {
                deadline.poll(cx, |cx| {
                    poll_write_all_vectored(cx, &reg, &mut wait, &mut cursor, &bufs)
                })
            })
            .await;
            // Release every registration reference before waking a flush:
            // send_to needs sole ownership to take the descriptor back.
            drop((wait, reg, bufs));
            let _ = done.finish(result);
        }));
        Poll::Ready(Ok(()))
    }
}
