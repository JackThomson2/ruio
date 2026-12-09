//! Multi-producer, single-consumer FIFO channels (unbounded and bounded).

mod bounded;
#[cfg(all(test, ruio_loom))]
mod loom_tests;
mod stripes;
#[cfg(all(test, not(ruio_loom)))]
mod tests;

use std::collections::VecDeque;
use std::fmt;
use std::future::{Future, poll_fn};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, Wake, Waker, ready};

use crate::coop::{cooperative, poll_proceed};
use crate::notify::Notify;
use crate::sync::lock::{WaitMutex as Mutex, WaitMutexGuard as MutexGuard};
pub use bounded::{Permit, Receiver, Sender, channel};
pub use error::{SendError, SendTimeoutError, TryRecvError, TrySendError};

// Only the sender refcount participates in the close protocol.
#[cfg(all(test, ruio_loom))]
use loom::sync::Arc as SenderArc;
#[cfg(not(all(test, ruio_loom)))]
use std::sync::Arc as SenderArc;

/// Channel error types for [`UnboundedSender`], [`UnboundedReceiver`],
/// [`Sender`], and [`Receiver`].
pub mod error {
    use std::error::Error;
    use std::fmt;

    /// Error returned by [`Sender::send`](super::Sender::send) and
    /// [`UnboundedSender::send`](super::UnboundedSender::send).
    #[derive(PartialEq, Eq, Clone, Copy)]
    pub struct SendError<T>(pub T);

    impl<T> fmt::Debug for SendError<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("SendError").finish_non_exhaustive()
        }
    }

    impl<T> fmt::Display for SendError<T> {
        fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(fmt, "channel closed")
        }
    }

    impl<T> Error for SendError<T> {}

    /// Error returned by [`Sender::try_send`](super::Sender::try_send).
    #[derive(PartialEq, Eq, Clone, Copy)]
    pub enum TrySendError<T> {
        /// The data could not be sent on the channel because the channel is
        /// currently full and sending would require blocking.
        Full(T),

        /// The receive half of the channel was explicitly closed or has been
        /// dropped.
        Closed(T),
    }

    impl<T> TrySendError<T> {
        /// Consume the `TrySendError`, returning the unsent value.
        #[inline]
        pub fn into_inner(self) -> T {
            match self {
                TrySendError::Full(val) => val,
                TrySendError::Closed(val) => val,
            }
        }
    }

    impl<T> fmt::Debug for TrySendError<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match *self {
                TrySendError::Full(..) => "Full(..)".fmt(f),
                TrySendError::Closed(..) => "Closed(..)".fmt(f),
            }
        }
    }

    impl<T> fmt::Display for TrySendError<T> {
        fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(
                fmt,
                "{}",
                match self {
                    TrySendError::Full(..) => "no available capacity",
                    TrySendError::Closed(..) => "channel closed",
                }
            )
        }
    }

    impl<T> Error for TrySendError<T> {}

    impl<T> From<SendError<T>> for TrySendError<T> {
        #[inline]
        fn from(src: SendError<T>) -> TrySendError<T> {
            TrySendError::Closed(src.0)
        }
    }

    /// Error returned by [`Receiver::try_recv`](super::Receiver::try_recv) and
    /// [`UnboundedReceiver::try_recv`](super::UnboundedReceiver::try_recv).
    #[derive(PartialEq, Eq, Clone, Copy, Debug)]
    pub enum TryRecvError {
        /// This channel is currently empty, but the sender(s) have not yet
        /// disconnected, so data may yet become available.
        Empty,
        /// The channel's sending half has become disconnected, and there will
        /// never be any more data received on it.
        Disconnected,
    }

    impl fmt::Display for TryRecvError {
        fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
            match *self {
                TryRecvError::Empty => "receiving on an empty channel".fmt(fmt),
                TryRecvError::Disconnected => "receiving on a closed channel".fmt(fmt),
            }
        }
    }

    impl Error for TryRecvError {}

    /// Error returned by timed sends such as `Sender::send_timeout`.
    #[derive(PartialEq, Eq, Clone, Copy)]
    pub enum SendTimeoutError<T> {
        /// The data could not be sent on the channel because the channel is
        /// full, and the timeout to send has elapsed.
        Timeout(T),

        /// The receive half of the channel was explicitly closed or has been
        /// dropped.
        Closed(T),
    }

    impl<T> SendTimeoutError<T> {
        /// Consume the `SendTimeoutError`, returning the unsent value.
        #[inline]
        pub fn into_inner(self) -> T {
            match self {
                SendTimeoutError::Timeout(val) => val,
                SendTimeoutError::Closed(val) => val,
            }
        }
    }

    impl<T> fmt::Debug for SendTimeoutError<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match *self {
                SendTimeoutError::Timeout(..) => "Timeout(..)".fmt(f),
                SendTimeoutError::Closed(..) => "Closed(..)".fmt(f),
            }
        }
    }

    impl<T> fmt::Display for SendTimeoutError<T> {
        fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(
                fmt,
                "{}",
                match self {
                    SendTimeoutError::Timeout(..) => "timed out waiting on send operation",
                    SendTimeoutError::Closed(..) => "channel closed",
                }
            )
        }
    }

    impl<T> Error for SendTimeoutError<T> {}
}

struct Prefix<T> {
    queue: VecDeque<T>,
    reader: Option<Waker>,
    next: Option<stripes::Receiver<T>>,
    closed: bool,
}

struct Shared<T> {
    prefix: Mutex<Prefix<T>>,
    receiver_closed: Notify,
}

// This object is shared only by senders. Its last Arc closes the sending end.
struct Writers<T> {
    shared: Arc<Shared<T>>,
    waiting_writer: Mutex<()>,
    striped: OnceLock<stripes::Sender<T>>,
}

/// The sending half. Cloning it never clones a message.
pub struct UnboundedSender<T>(SenderArc<Writers<T>>);

/// The receiving half. A closed queue can still contain accepted messages.
pub struct UnboundedReceiver<T> {
    shared: Arc<Shared<T>>,
    ready: VecDeque<T>,
    striped: Option<stripes::Receiver<T>>,
    reading_stripes: bool,
}

impl<T> Unpin for UnboundedReceiver<T> {}

/// Create an unbounded channel. All sender clones publish to the same FIFO.
pub fn unbounded_channel<T>() -> (UnboundedSender<T>, UnboundedReceiver<T>) {
    let shared = Arc::new(Shared {
        prefix: Mutex::new(Prefix {
            queue: VecDeque::new(),
            reader: None,
            next: None,
            closed: false,
        }),
        receiver_closed: Notify::new(),
    });
    let tx = Writers {
        shared: shared.clone(),
        waiting_writer: Mutex::new(()),
        striped: OnceLock::new(),
    };
    (
        UnboundedSender(SenderArc::new(tx)),
        UnboundedReceiver {
            shared,
            ready: VecDeque::new(),
            striped: None,
            reading_stripes: false,
        },
    )
}

impl<T> Clone for UnboundedSender<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> fmt::Debug for UnboundedSender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnboundedSender").finish_non_exhaustive()
    }
}

impl<T> fmt::Debug for UnboundedReceiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnboundedReceiver").finish_non_exhaustive()
    }
}

impl<T> UnboundedSender<T> {
    /// Sends `item` into the channel without waiting, failing only if the
    /// receiver has been closed or dropped.
    pub fn send(&self, item: T) -> Result<(), error::SendError<T>> {
        self.0.send(item).map_err(error::SendError)
    }

    /// Returns `true` if both senders belong to the same channel.
    pub fn same_channel(&self, other: &Self) -> bool {
        SenderArc::ptr_eq(&self.0, &other.0)
    }

    /// Returns `true` if the receiver has been closed or dropped.
    pub fn is_closed(&self) -> bool {
        self.0.shared.prefix.lock().closed
    }

    /// Resolves on receiver close or drop, including for all concurrent waiters.
    pub async fn closed(&self) {
        let notified = self.0.shared.receiver_closed.notified();
        if !self.is_closed() {
            notified.await;
        }
    }
}

fn wake(reader: Option<Waker>) {
    if let Some(reader) = reader {
        reader.wake();
    }
}

// A waker's clone and drop can both run user code. If registration is
// needed, clone outside the lock, then recheck readiness under it.
struct Waiter<'a> {
    current: &'a Waker,
    owned: Option<Waker>,
    needs_clone: bool,
}

impl<'a> Waiter<'a> {
    fn poll<R>(
        cx: &Context<'a>,
        prepare: bool,
        mut read: impl FnMut(&mut Self) -> Poll<R>,
    ) -> Poll<R> {
        let mut waiter = Self {
            current: cx.waker(),
            owned: prepare.then(|| cx.waker().clone()),
            needs_clone: false,
        };
        let result = read(&mut waiter);
        if waiter.needs_clone {
            waiter.owned = Some(cx.waker().clone());
            read(&mut waiter)
        } else {
            result
        }
    }

    fn register(&mut self, slot: &mut Option<Waker>) {
        if !slot.as_ref().is_some_and(|old| old.will_wake(self.current)) {
            if self.owned.is_some() {
                std::mem::swap(slot, &mut self.owned);
            } else {
                self.needs_clone = true;
            }
        }
    }
}

impl<T> Writers<T> {
    fn install_stripes(&self, prefix: &mut Prefix<T>, already_active: bool) {
        self.striped.get_or_init(|| {
            let (tx, rx) = stripes::channel(already_active);
            prefix.next = Some(rx);
            tx
        });
    }

    pub(super) fn send(&self, item: T) -> Result<(), T> {
        if let Some(tx) = self.striped.get()
            && let Some(ticket) = tx.reserve(false)
        {
            return tx.publish(ticket, item);
        }
        let (prefix, promote) = match self.shared.prefix.try_lock() {
            Some(prefix) => (prefix, false),
            None => {
                // One writer waiting for the reader is still a single writer.
                // Only overlapping slow-path writers warrant more lanes.
                let waiting = self.waiting_writer.try_lock();
                (self.shared.prefix.lock(), waiting.is_none())
            }
        };
        self.send_locked(prefix, promote, item)
    }

    fn send_locked(
        &self,
        mut prefix: MutexGuard<'_, Prefix<T>>,
        promote: bool,
        item: T,
    ) -> Result<(), T> {
        if promote && !prefix.closed {
            // The promoter owns the parked prefix reader's wakeup. No other
            // writer can reserve ahead of its activating reservation.
            self.install_stripes(&mut prefix, false);
        }
        // A writer which raced publication must not append to the frozen
        // prefix, even if it entered send before the switch.
        if let Some(tx) = self.striped.get()
            && let Some(ticket) = tx.reserve(promote && !prefix.closed)
        {
            let reader = prefix.reader.take();
            drop(prefix);
            let sent = tx.publish(ticket, item);
            wake(reader);
            return sent;
        }
        if prefix.closed {
            return Err(item);
        }
        prefix.queue.push_back(item);
        let reader = prefix.reader.take();
        drop(prefix);
        wake(reader);
        Ok(())
    }
}

/// Construct the post-contention fixture without depending on task placement
/// to trigger the switch during an untimed warmup.
#[doc(hidden)]
pub fn striped_channel<T>() -> (UnboundedSender<T>, UnboundedReceiver<T>) {
    let (tx, rx) = unbounded_channel();
    tx.0.install_stripes(&mut tx.0.shared.prefix.lock(), true);
    (tx, rx)
}

impl<T> Drop for Writers<T> {
    fn drop(&mut self) {
        let mut prefix = self.shared.prefix.lock();
        prefix.closed = true;
        let reader = prefix.reader.take();
        drop(prefix);
        wake(reader);
    }
}

impl<T> UnboundedReceiver<T> {
    fn source(
        &mut self,
        waiter: Option<&mut Waiter<'_>>,
    ) -> Poll<Option<&mut stripes::Receiver<T>>> {
        if !self.ready.is_empty() {
            return Poll::Ready(None);
        }
        if self.reading_stripes && self.striped.as_mut().is_some_and(stripes::Receiver::more) {
            return Poll::Ready(self.striped.as_mut());
        }
        self.reading_stripes = false;
        let mut prefix = self.shared.prefix.lock();
        if !prefix.queue.is_empty() {
            // Take all the older arrivals before looking at the continuation.
            std::mem::swap(&mut self.ready, &mut prefix.queue);
        } else {
            if let Some(rx) = prefix.next.take() {
                self.striped = Some(rx);
            }
            if self.striped.as_mut().is_some_and(stripes::Receiver::more) {
                self.reading_stripes = true;
                return Poll::Ready(self.striped.as_mut());
            }
            if !prefix.closed {
                if let Some(waiter) = waiter {
                    waiter.register(&mut prefix.reader);
                }
                return Poll::Pending;
            }
        }
        Poll::Ready(None)
    }

    fn read<R>(
        &mut self,
        mut read: impl FnMut(&mut Self, &mut Waiter<'_>) -> Poll<R>,
    ) -> impl Future<Output = R> {
        // On the first poll with no local backlog we're likely to park. Bring
        // a waker to that lock acquisition, but not to every item in a batch
        // or the poll after a wakeup.
        let mut prepare = self.ready.is_empty() && !self.reading_stripes;
        cooperative(poll_fn(move |cx| {
            Waiter::poll(cx, std::mem::take(&mut prepare), |w| read(self, w))
        }))
    }

    fn available(&mut self, mut waiter: Option<&mut Waiter<'_>>) -> Poll<()> {
        if let Some(stripes) = ready!(self.source(waiter.as_deref_mut())) {
            let item = ready!(stripes.pop(waiter));
            self.ready.push_back(item);
        }
        Poll::Ready(())
    }

    /// Receives the next value for this receiver, or `None` once the channel
    /// has closed and all queued items have been drained.
    pub async fn recv(&mut self) -> Option<T> {
        // Keep the payload on the receiver side of the cooperative wait.
        // Once ready, no other reader can take it before this one returns it.
        self.read(|rx, w| rx.available(Some(w))).await;
        self.ready.pop_front()
    }

    /// Receives up to `limit` values into `buffer`, returning how many were
    /// appended (`0` once closed and drained, or when `limit == 0`).
    pub async fn recv_many(&mut self, buffer: &mut Vec<T>, limit: usize) -> usize {
        if limit == 0 {
            return 0;
        }
        self.read(|rx, w| {
            if let Some(stripes) = ready!(rx.source(Some(w))) {
                return stripes.pop_many(w, buffer, limit);
            }
            let count = rx.ready.len().min(limit);
            buffer.extend(rx.ready.drain(..count));
            Poll::Ready(count)
        })
        .await
    }

    /// Polls to receive the next value from this receiver.
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let budget = ready!(poll_proceed(cx));
        let prepare = self.ready.is_empty() && !self.reading_stripes;
        ready!(Waiter::poll(cx, prepare, |w| self.available(Some(w))));
        budget.made_progress();
        Poll::Ready(self.ready.pop_front())
    }

    /// Attempts to receive the next value immediately without waiting.
    pub fn try_recv(&mut self) -> Result<T, error::TryRecvError> {
        let Poll::Ready(source) = self.source(None) else {
            return Err(error::TryRecvError::Empty);
        };
        if let Some(stripes) = source {
            return match stripes.pop(None) {
                Poll::Ready(item) => Ok(item),
                // A ticket is reserved, not a genuinely empty FIFO. Wait
                // for its synchronous writer rather than passing an event
                // behind it (a drain-before-outcome reader relies on this).
                Poll::Pending => Ok(park_until(|w| stripes.pop(Some(w)))),
            };
        }
        self.ready
            .pop_front()
            .ok_or(error::TryRecvError::Disconnected)
    }

    /// Wait on the calling thread; for synchronous consumers, not async tasks.
    pub fn blocking_recv(&mut self) -> Option<T> {
        park_until(|w| self.available(Some(w)));
        self.ready.pop_front()
    }

    /// Outstanding items, including a writer which has reserved its FIFO
    /// position and has not yet published the value there.
    pub fn len(&self) -> usize {
        let prefix = self.shared.prefix.lock();
        self.ready.len()
            + prefix.queue.len()
            + self
                .striped
                .as_ref()
                .or(prefix.next.as_ref())
                .map_or(0, stripes::Receiver::len)
    }

    /// Returns `true` if no items are currently queued.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns `true` if [`Self::close`] was called or all senders have dropped.
    pub fn is_closed(&self) -> bool {
        self.shared.prefix.lock().closed
    }

    /// Returns `true` after the receiver has observed the channel end (closed
    /// with no remaining items).
    #[inline]
    #[cfg(feature = "futures")]
    pub(crate) fn is_ended(&self) -> bool {
        self.is_closed() && self.is_empty()
    }

    /// Stop accepting new sends; outstanding reservations still drain in order.
    pub fn close(&mut self) {
        let mut prefix = self.shared.prefix.lock();
        if let Some(striped) = self.striped.as_ref().or(prefix.next.as_ref()) {
            striped.close();
        }
        prefix.closed = true;
        drop(prefix);
        self.shared.receiver_closed.notify_waiters();
    }
}

fn park_until<R>(mut poll: impl FnMut(&mut Waiter<'_>) -> Poll<R>) -> R {
    struct Unpark(std::thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    let cx = Context::from_waker(&waker);
    loop {
        if let Poll::Ready(value) = Waiter::poll(&cx, false, &mut poll) {
            return value;
        }
        std::thread::park();
    }
}

impl<T> Drop for UnboundedReceiver<T> {
    fn drop(&mut self) {
        let mut prefix = self.shared.prefix.lock();
        prefix.closed = true;
        let striped = self.striped.take().or_else(|| prefix.next.take());
        if let Some(striped) = &striped {
            striped.close();
        }
        let abandoned = (std::mem::take(&mut prefix.queue), prefix.reader.take());
        drop(prefix);
        self.shared.receiver_closed.notify_waiters();
        // Close both send paths before a payload destructor can reenter send.
        drop(striped);
        drop(abandoned);
    }
}
