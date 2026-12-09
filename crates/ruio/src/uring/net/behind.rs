//! Writes that do not wait for the kernel: a stream's `write_behind`.

use std::cell::{Cell, OnceCell, RefCell};
use std::fmt;
use std::future::{Future, poll_fn};
use std::io;
use std::mem;
use std::ops::Deref;
use std::os::fd::{AsRawFd, OwnedFd};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker, ready};
use std::time::Duration;

use ruio_sys as sys;
use ruio_uring::buf::IoBufs;
use ruio_uring::ops::SendVectored;
use ruio_uring::{Completion, DetachedChain, Driver, Fd, Op, Operation, WeakDriver};

use super::socket::{Desc, Plain, Sent, Sock};
use super::vectored::Cursor;

/// The most bytes one send of a write behind takes while the thread waits
/// on one peer at a time. A larger write then goes as several sends in a
/// chain, so that the peer gets the first while the kernel is still copying
/// the rest, as it would get the writes of a stream that sends what it has
/// as it goes. Under load a write goes in as few sends as will fit: each
/// send costs the kernel a transmit, and the peer a wake-up, which pay only
/// while the thread would otherwise wait for the peer.
const SEGMENT: usize = 32 << 10;

/// The most sends made for latency alone. Past the first few, the kernel
/// transmits a large send bit by bit as it copies it.
const MAX_SEGMENTS: usize = 4;

/// Below Linux's page-rounded `MAX_RW_COUNT`, even with 64 KiB pages.
const MAX_SEND: usize = 1 << 30;

/// A stream's gate. Futures borrow the gate, not the current contents of
/// the cell: the first detached write may start before they are polled.
#[derive(Debug, Default)]
pub(crate) struct Behind {
    shared: OnceCell<Rc<WriteState>>,
}

/// The writes behind a stream: how many sends of the one in flight are
/// still to finish, and the error the first to fail failed with.
///
/// Nobody waits for a write behind, so how it went can only be reported
/// later. A write that failed, or was cut short, leaves a gap in the
/// stream, so every write after it fails with its error, as a stream's
/// writes do once it has broken.
#[derive(Default)]
struct WriteState {
    /// The sends of the write behind in flight that have not finished.
    in_flight: Cell<usize>,
    /// The error, as an errno: the writes it fails report it as the kernel
    /// would have.
    error: Cell<Option<i32>>,
    /// Tasks waiting for the write in flight to finish.
    waiters: RefCell<Vec<Waker>>,
    /// Only a chain that fills the SQ has a suffix. Every link holds the
    /// same buffers, so the last completion can send it.
    tail: Cell<Option<Box<Tail>>>,
    /// A dropped stream's descriptor. Later links look up their file when
    /// they issue, not when the first link is submitted.
    closing: Cell<Option<Desc<OwnedFd>>>,
}

impl Behind {
    /// Ready once no write behind is in flight: `Ok`, unless one failed.
    pub(crate) fn poll_done(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let Some(state) = self.shared.get() else {
            return Poll::Ready(Ok(()));
        };
        if state.in_flight.get() > 0 {
            let mut waiters = state.waiters.borrow_mut();
            if !waiters.iter().any(|waiter| waiter.will_wake(cx.waker())) {
                waiters.push(cx.waker().clone());
            }
            return Poll::Pending;
        }
        Poll::Ready(state.outcome())
    }

    /// How the writes behind went, if none is in flight, without arranging
    /// to be told when one finishes: `None` while one is.
    pub(crate) fn status(&self) -> Option<io::Result<()>> {
        let Some(state) = self.shared.get() else {
            return Some(Ok(()));
        };
        (state.in_flight.get() == 0).then(|| state.outcome())
    }
}

impl WriteState {
    /// `Ok`, unless a write behind failed.
    fn outcome(&self) -> io::Result<()> {
        match self.error.get() {
            None => Ok(()),
            Some(code) => Err(io::Error::from_raw_os_error(code)),
        }
    }

    /// Records how a send of the write in flight went, failing with `error`
    /// if it is one, and wakes those waiting for the write once its last
    /// send has finished. The sends of a chain finish in order, so the
    /// error kept is the first one's; those after it are cancelled.
    fn finish(&self, error: Option<i32>) {
        if self.error.get().is_none() {
            self.error.set(error);
        }
        let left = self.in_flight.get() - 1;
        self.in_flight.set(left);
        if left > 0 {
            return;
        }
        // Woken outside the borrow, as waking runs code of the task's, and
        // the vector goes back, with its room, for the next write's waiters,
        // unless one has already been put there meanwhile.
        let mut waiters = mem::take(&mut *self.waiters.borrow_mut());
        for waiter in waiters.drain(..) {
            waiter.wake();
        }
        let mut current = self.waiters.borrow_mut();
        if current.is_empty() {
            *current = waiters;
        }
    }
}

impl fmt::Debug for WriteState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WriteState")
            .field("in_flight", &self.in_flight.get())
            .field("error", &self.error.get())
            .finish_non_exhaustive()
    }
}

/// A stream socket and its write gate. On early close the sends keep only
/// the descriptor, never the socket's cached driver (which owns the sends).
#[derive(Debug)]
pub(super) struct StreamSock<S: Into<OwnedFd>> {
    sock: Option<Sock<S>>,
    pub(super) behind: Behind,
}

impl<S: Into<OwnedFd>> StreamSock<S> {
    pub(super) fn new(sock: Sock<S>) -> Self {
        Self {
            sock: Some(sock),
            behind: Behind::default(),
        }
    }

    fn take(&mut self) -> Sock<S> {
        self.sock.take().expect("a stream owns its socket")
    }

    /// Takes the socket out only once no write behind still needs it.
    pub(super) async fn into_socket(mut self) -> io::Result<Sock<S>> {
        poll_fn(|cx| self.behind.poll_done(cx)).await?;
        Ok(self.take())
    }

    pub(super) async fn send_to(mut self, core: usize) -> Result<Sent<S>, (io::Error, Self)> {
        if let Err(err) = poll_fn(|cx| self.behind.poll_done(cx)).await {
            return Err((err, self));
        }
        match self.take().send_to(core).await {
            Ok(sent) => Ok(sent),
            Err((err, sock)) => {
                self.sock = Some(sock);
                Err((err, self))
            }
        }
    }
}

impl<S: AsRawFd + From<OwnedFd> + Into<OwnedFd>> StreamSock<S> {
    pub(super) async fn into_plain(mut self) -> io::Result<Self> {
        // A failed send's error stays on the gate for the next write.
        let _ = poll_fn(|cx| self.behind.poll_done(cx)).await;
        self.sock = Some(self.take().into_plain().await?);
        Ok(self)
    }
}

impl<S: Into<OwnedFd>> Deref for StreamSock<S> {
    type Target = Sock<S>;

    fn deref(&self) -> &Self::Target {
        self.sock.as_ref().expect("a stream owns its socket")
    }
}

impl<S: Into<OwnedFd>> Drop for StreamSock<S> {
    fn drop(&mut self) {
        if let Some(state) = self.behind.shared.take()
            && state.in_flight.get() != 0
        {
            let desc = match self.take().into_desc() {
                Desc::Plain(sock) => Desc::Plain(Plain::new(sock.into_inner().into())),
                Desc::Direct(slot) => Desc::Direct(slot),
            };
            state.closing.set(Some(desc));
        }
    }
}

/// A send left to finish behind a stream, which records how it went: a
/// write behind, or one segment of a large one.
struct SendBehind<V> {
    send: SendVectored<V>,
    /// Whether it has a linked timeout.
    timed: bool,
    behind: Rc<WriteState>,
}

/// The rest of a write that did not fit in one chain. Each send hands
/// its place in the write gate to the next until the whole write is done.
struct Tail {
    ring: WeakDriver,
    fd: Fd,
    cursor: Cursor,
    timeout: Option<Duration>,
}

impl Tail {
    fn resume<V: IoBufs>(mut self: Box<Self>, behind: &Rc<WriteState>, bufs: V) {
        let Some(span) = self.cursor.next_send(&bufs, MAX_SEND) else {
            return behind.finish(None);
        };
        let Some(driver) = self.ring.upgrade() else {
            return behind.finish(Some(libc::ECANCELED));
        };
        let at_end = self.cursor.at_end(&bufs);
        let send = span.send(self.fd, bufs);
        let timeout = self.timeout;
        if !at_end {
            behind.tail.set(Some(self));
        }
        SendBehind::op(&driver, behind, send, timeout).detach();
    }
}

impl<V: IoBufs> SendBehind<V> {
    /// The planned `send` with the stream's `timeout`, ready to detach.
    fn op(
        driver: &Driver,
        behind: &Rc<WriteState>,
        send: SendVectored<V>,
        timeout: Option<Duration>,
    ) -> Op<Self> {
        let send = SendBehind {
            send,
            timed: timeout.is_some(),
            behind: Rc::clone(behind),
        };
        let op = driver.op(send);
        match timeout {
            Some(duration) => op.timeout(duration),
            None => op,
        }
    }
}

/// With MSG_WAITALL a final short send leaves a gap in the byte stream.
/// The kernel reports the progress made, not the error that stopped it.
fn send_error(sent: io::Result<usize>, expected: usize, timed: bool) -> Option<i32> {
    match sent {
        Ok(n) if n == expected => None,
        Ok(_) if timed => Some(libc::ETIMEDOUT),
        Ok(_) => Some(libc::EPIPE),
        Err(err) => Some(err.raw_os_error().unwrap_or(libc::EIO)),
    }
}

// SAFETY: as for the send it wraps, which it prepares and completes, and
// which posts one completion.
unsafe impl<V: IoBufs> Operation for SendBehind<V> {
    type Output = ();

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        self.send.prepare(sqe);
    }

    fn complete(self, completion: Completion) {
        let len = self.send.byte_limit();
        let (sent, bufs) = self.send.complete(completion);
        let error = send_error(sent, len, self.timed);
        if self.behind.in_flight.get() == 1
            && let Some(tail) = self.behind.tail.take()
            && error.is_none()
            && self.behind.error.get().is_none()
        {
            return tail.resume(&self.behind, bufs);
        }
        drop(bufs);
        self.behind.finish(error);
    }
}

/// Writes buffers to a stream socket without waiting for the kernel to be
/// done with them. Made by the streams' `write_behind`.
///
/// The send goes to the kernel as it is, asking it to carry on through
/// short sends, and the driver drops the buffers once the kernel is done
/// with them. While the thread waits on one peer at a time, as a single
/// connection's does, up to three leading 32 KiB segments are sent before
/// the rest, so the peer receives the first while the rest is still being
/// sent. The kernel runs the links in order; a failure cancels later links.
/// Under load, when a turn of the ring brings several completions, a write
/// goes as one send if it fits the kernel's byte and iovec limits. A
/// write too fragmented for one chain continues from its last link's
/// completion. The future resolves once the write is on its way: at
/// once unless an earlier write behind is still in flight, in which
/// case it waits and reports any error that write failed with.
#[must_use = "a write does nothing until polled"]
pub struct WriteBehind<'a, V: IoBufs> {
    behind: &'a Behind,
    driver: Driver,
    fd: Fd,
    bufs: Option<V>,
    timeout: Option<Duration>,
    zero_copy: bool,
}

impl<'a, V: IoBufs> WriteBehind<'a, V> {
    pub(crate) fn new(behind: &'a Behind, (driver, fd): (Driver, Fd), bufs: V) -> Self {
        Self {
            behind,
            driver,
            fd,
            bufs: Some(bufs),
            timeout: None,
            zero_copy: false,
        }
    }

    pub(super) fn prefer_zero_copy(mut self) -> Self {
        self.zero_copy = true;
        self
    }

    /// Fails the send with [`io::ErrorKind::TimedOut`] if the kernel has not
    /// finished it `duration` after it is submitted, with a linked timeout;
    /// each send of a chain gets its own. The writes after it then fail
    /// too, as for any error.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.timeout = Some(duration);
        self
    }
}

impl<V: IoBufs> Future for WriteBehind<'_, V> {
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        ready!(this.behind.poll_done(cx))?;
        let bufs = this
            .bufs
            .take()
            .expect("`WriteBehind` polled after it completed");
        let len = bufs.bytes_init();
        if len == 0 {
            return Poll::Ready(Ok(()));
        }
        let behind = this.behind.shared.get_or_init(Rc::default);
        // A chain needs room in the submission queue for all of its entries,
        // each send's and its timeout's.
        let entries = if this.timeout.is_some() { 2 } else { 1 };
        let room = this.driver.sq_entries() as usize / entries;
        let segments = if this.driver.completions_last_turn() > 1 {
            1
        } else {
            len.div_ceil(SEGMENT).min(MAX_SEGMENTS).min(room)
        };
        let mut cursor = Cursor::default();
        let count = bufs.buf_count();
        if segments == 1 && count <= SendVectored::<V>::MAX_BUFFERS && len <= MAX_SEND {
            behind.in_flight.set(1);
            let send = cursor.send(this.fd, bufs).limit_span(len, count);
            if this.zero_copy && this.timeout.is_none() {
                // Only the result orders writes. The release notification
                // retains the buffers, not the gate or a closing descriptor.
                let gate = Rc::clone(behind);
                send.detach_zc(&this.driver, move |sent| {
                    gate.finish(send_error(sent, len, false));
                });
            } else {
                SendBehind::op(&this.driver, behind, send, this.timeout).detach();
            }
            return Poll::Ready(Ok(()));
        }
        // Every send of the chain holds the buffers, and the last to finish
        // drops them.
        let bufs = Rc::new(bufs);
        let sends: DetachedChain<_, MAX_SEGMENTS> = (0..room)
            .map_while(|index| {
                let limit = if index + 1 < segments {
                    SEGMENT
                } else {
                    MAX_SEND
                };
                let span = cursor.next_send(&bufs, limit)?;
                Some(SendBehind::op(
                    &this.driver,
                    behind,
                    span.send(this.fd, Rc::clone(&bufs)),
                    this.timeout,
                ))
            })
            .collect();
        if !cursor.at_end(&bufs) {
            behind.tail.set(Some(Box::new(Tail {
                ring: this.driver.downgrade(),
                fd: this.fd,
                cursor,
                timeout: this.timeout,
            })));
        }
        behind.in_flight.set(sends.len());
        sends.detach(&this.driver);
        Poll::Ready(Ok(()))
    }
}

// Nothing is pinned: the buffers are only ever moved.
impl<V: IoBufs> Unpin for WriteBehind<'_, V> {}

impl<V: IoBufs> fmt::Debug for WriteBehind<'_, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WriteBehind")
            .field("behind", &self.behind)
            .finish_non_exhaustive()
    }
}

/// Waits for the writes behind a stream to finish. Made by the streams'
/// `flush`.
///
/// Resolves with the error a write behind failed with, if one did.
#[must_use = "a flush does nothing until polled"]
#[derive(Debug)]
pub struct Flush<'a> {
    behind: &'a Behind,
}

impl<'a> Flush<'a> {
    pub(crate) fn new(behind: &'a Behind) -> Self {
        Self { behind }
    }
}

impl Future for Flush<'_> {
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.behind.poll_done(cx)
    }
}
