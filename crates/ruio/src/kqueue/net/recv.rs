use std::fmt;
use std::future::poll_fn;
use std::io;
use std::net::SocketAddr;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::task::{Context, Poll, Waker, ready};

use ruio_buf::pool::Claim;
use ruio_kqueue::{Interest, Readiness, Registration};

use super::UdpMessage;
use super::datagram::Input;
use crate::buf::{BufBundle, BufLease, BufPool};

/// Data arriving on a TCP or Unix stream, or datagrams arriving on a UDP
/// or Unix datagram socket, received into a [`BufPool`].
///
/// Each receive fills at most one buffer. For datagrams, each item is one
/// message (possibly empty), and a tail that does not fit is discarded.
/// A byte stream ends at EOF; either kind ends after yielding an error.
///
/// An idle socket holds no lease. When all buffers are leased, a socket
/// with data waits for a buffer to return without consuming the data.
#[derive(Debug)]
pub struct RecvStream<'a>(Receiver<'a, Payload>);

impl<'a> RecvStream<'a> {
    pub(super) fn bytes(socket: &'a Registration, pool: &BufPool) -> Self {
        Self(Receiver::new(Input::Stream(socket), pool, Payload))
    }

    pub(super) fn packets(input: Input<'a>, pool: &BufPool) -> Self {
        Self(Receiver::new(input, pool, Payload))
    }

    /// The next data, or `None` after EOF or after an error has been yielded.
    pub fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<io::Result<BufBundle>>> {
        self.0.step(Some(cx))
    }

    /// The next data; see [`poll_next`](Self::poll_next).
    /// Cancelling this future releases its readiness wait or pool claim.
    pub async fn next(&mut self) -> Option<io::Result<BufBundle>> {
        self.0.next().await
    }

    /// Takes the next item without waiting or registering interest in it.
    pub fn next_ready(&mut self) -> Option<io::Result<BufBundle>> {
        self.0.next_ready()
    }

    /// Whether the stream has reached EOF or yielded an error.
    pub fn is_ended(&self) -> bool {
        self.0.ended
    }
}

/// The datagrams and their sender addresses arriving on a UDP socket,
/// received into a [`BufPool`]. Made by
/// [`UdpSocket::recv_from_stream`](super::UdpSocket::recv_from_stream).
///
/// Each datagram leaves out the bytes an io_uring receive uses for the
/// header and address: 32 bytes on an IPv4 socket and 48 on an IPv6
/// socket. The payload beyond the remaining capacity is discarded and
/// [`Datagram::is_truncated`] reports it.
///
/// An idle socket holds no lease. When all buffers are leased, incoming
/// datagrams stay queued in the socket. The stream ends after yielding an
/// error.
#[derive(Debug)]
pub struct RecvFromStream<'a>(Receiver<'a, Addressed>);

impl<'a> RecvFromStream<'a> {
    pub(super) fn new(input: Input<'a>, pool: &BufPool, local: SocketAddr) -> io::Result<Self> {
        let headroom = match local {
            SocketAddr::V4(_) => 32,
            SocketAddr::V6(_) => 48,
        };
        if pool.buffer_size() <= headroom {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the pool's buffers have no room for a datagram after its header and address",
            ));
        }
        Ok(Self(Receiver::new(input, pool, Addressed { headroom })))
    }

    /// The next datagram, or `None` after an error has been yielded.
    pub fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<io::Result<Datagram>>> {
        self.0.step(Some(cx))
    }

    /// The next datagram; see [`poll_next`](Self::poll_next).
    /// Cancelling this future releases its readiness wait or pool claim.
    pub async fn next(&mut self) -> Option<io::Result<Datagram>> {
        self.0.next().await
    }

    /// Takes the next datagram without waiting or registering interest in it.
    pub fn next_ready(&mut self) -> Option<io::Result<Datagram>> {
        self.0.next_ready()
    }

    /// Whether the stream has ended after yielding an error.
    pub fn is_ended(&self) -> bool {
        self.0.ended
    }
}

/// UDP datagrams and available ancillary data, received into a [`BufPool`].
/// An empty datagram is an item, and an error is the last item. A socket
/// without pending data does not reserve a buffer.
#[derive(Debug)]
pub struct RecvMsgStream<'a>(Receiver<'a, Message>);

impl<'a> RecvMsgStream<'a> {
    pub(super) fn new(input: Input<'a>, pool: &BufPool) -> Self {
        Self(Receiver::new(input, pool, Message))
    }

    /// The next message, or `None` after an error has been yielded.
    pub fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<io::Result<UdpMessage>>> {
        self.0.step(Some(cx))
    }

    /// The next message; cancelling releases the readiness wait or pool claim.
    pub async fn next(&mut self) -> Option<io::Result<UdpMessage>> {
        self.0.next().await
    }

    /// Takes the next item without waiting or registering interest in it.
    pub fn next_ready(&mut self) -> Option<io::Result<UdpMessage>> {
        self.0.next_ready()
    }

    /// Whether the stream has ended after yielding an error.
    pub fn is_ended(&self) -> bool {
        self.0.ended
    }
}

#[cfg(feature = "futures")]
impl futures_core::Stream for RecvMsgStream<'_> {
    type Item = io::Result<UdpMessage>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        RecvMsgStream::poll_next(self.get_mut(), cx)
    }
}

#[cfg(feature = "futures")]
impl futures_core::stream::FusedStream for RecvMsgStream<'_> {
    fn is_terminated(&self) -> bool {
        self.is_ended()
    }
}

/// A pooled UDP datagram with its sender address. It dereferences to the
/// payload, and returns the buffer to the pool when dropped.
pub struct Datagram {
    data: BufLease,
    from: SocketAddr,
    truncated: bool,
}

impl Datagram {
    /// The address the datagram came from.
    pub fn from(&self) -> SocketAddr {
        self.from
    }

    /// Whether the kernel discarded a tail that did not fit.
    pub fn is_truncated(&self) -> bool {
        self.truncated
    }

    /// The payload as a lease whose capacity excludes the header and address.
    pub fn into_data(self) -> BufLease {
        self.data
    }

    /// The leased payload and its sender address.
    pub fn into_parts(self) -> (BufLease, SocketAddr) {
        (self.data, self.from)
    }
}

impl Deref for Datagram {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.data
    }
}

impl DerefMut for Datagram {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.data
    }
}

impl fmt::Debug for Datagram {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Datagram")
            .field("from", &self.from)
            .field("len", &self.len())
            .field("truncated", &self.truncated)
            .finish()
    }
}

trait Receive {
    type Item;

    /// Receives into a lease without waiting. Only byte-stream EOF is `None`.
    fn recv(&self, input: Input<'_>, lease: BufLease) -> io::Result<Option<Self::Item>>;
}

#[derive(Debug)]
struct Payload;

impl Receive for Payload {
    type Item = BufBundle;

    fn recv(&self, input: Input<'_>, mut lease: BufLease) -> io::Result<Option<BufBundle>> {
        let n = input.read(&mut lease)?;
        if input.eof(n) {
            return Ok(None);
        }
        Ok(Some(BufBundle::of(lease)))
    }
}

#[derive(Debug)]
struct Addressed {
    headroom: usize,
}

impl Receive for Addressed {
    type Item = Datagram;

    fn recv(&self, input: Input<'_>, mut lease: BufLease) -> io::Result<Option<Datagram>> {
        lease.leave_out(self.headroom);
        let (from, truncated) = input.addressed(&mut lease)?;
        Ok(Some(Datagram {
            data: lease,
            from,
            truncated,
        }))
    }
}

#[derive(Debug)]
struct Message;

impl Receive for Message {
    type Item = UdpMessage;

    fn recv(&self, input: Input<'_>, mut data: BufLease) -> io::Result<Option<UdpMessage>> {
        let meta = input.message(&mut data)?;
        Ok(Some(UdpMessage { data, meta }))
    }
}

/// A reader either waits for socket readiness or queues a pool claim,
/// never both. It only holds a checked-out lease during a synchronous read.
#[derive(Debug)]
struct Receiver<'a, R> {
    input: Input<'a>,
    claim: Claim,
    wait: Option<Readiness>,
    receive: R,
    ended: bool,
}

impl<'a, R: Receive> Receiver<'a, R> {
    fn new(input: Input<'a>, pool: &BufPool, receive: R) -> Self {
        Self {
            input,
            claim: Claim::new(pool),
            wait: None,
            receive,
            ended: false,
        }
    }

    fn poll_lease(&mut self, cx: Option<&mut Context<'_>>) -> Poll<io::Result<BufLease>> {
        if let Some(lease) = self.claim.take() {
            return Poll::Ready(Ok(lease));
        }
        let Some(cx) = cx else {
            return Poll::Pending;
        };

        // Before joining or rejoining the pool queue, check that the socket
        // has data. A previous receive (or readiness notification) need not
        // imply there's still data when the pool runs out.
        if let Err(err) = self.input.peek() {
            if err.kind() == io::ErrorKind::WouldBlock {
                self.claim.cancel();
            }
            return Poll::Ready(Err(err));
        }
        self.claim.poll_take(cx).map(Ok)
    }

    fn step(&mut self, mut cx: Option<&mut Context<'_>>) -> Poll<Option<io::Result<R::Item>>> {
        if self.ended {
            return Poll::Ready(None);
        }
        let mut noop = Context::from_waker(Waker::noop());
        loop {
            // A synchronous probe tries the socket directly, except on a byte
            // stream whose installed edge-triggered read filter already knows
            // the socket is drained. It leaves a pending readiness waker alone
            // unless it consumes the item.
            if let Some(cx) = cx.as_deref_mut() {
                let registration = self.input.registration();
                if let Some(wait) = &mut self.wait {
                    let result = ready!(Pin::new(wait).poll(cx));
                    self.wait = None;
                    if let Err(err) = result {
                        return self.finish(Err(err));
                    }
                } else if !registration.is_ready(Interest::Readable) {
                    self.wait = Some(registration.ready(Interest::Readable));
                    continue;
                }
            } else if let Input::Stream(registration) = self.input
                && registration.is_read_drained()
            {
                return Poll::Pending;
            }

            let budget = ready!(crate::coop::poll_proceed(
                cx.as_deref_mut().unwrap_or(&mut noop)
            ));
            let result = match ready!(self.poll_lease(cx.as_deref_mut())) {
                Ok(lease) => self.receive.recv(self.input, lease),
                Err(err) => Err(err),
            };
            match result {
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    let registration = self.input.registration();
                    registration.clear_ready(Interest::Readable);
                    if cx.is_none() {
                        return Poll::Pending;
                    }
                    self.wait = Some(registration.ready(Interest::Readable));
                }
                Ok(Some(item)) => {
                    self.wait = None;
                    budget.made_progress();
                    return Poll::Ready(Some(Ok(item)));
                }
                result => {
                    budget.made_progress();
                    return self.finish(result);
                }
            }
        }
    }

    fn finish(&mut self, result: io::Result<Option<R::Item>>) -> Poll<Option<io::Result<R::Item>>> {
        self.ended = true;
        self.wait = None;
        self.claim.cancel();
        Poll::Ready(result.transpose())
    }

    fn next_ready(&mut self) -> Option<io::Result<R::Item>> {
        match self.step(None) {
            Poll::Ready(item) => item,
            Poll::Pending => None,
        }
    }

    async fn next(&mut self) -> Option<io::Result<R::Item>> {
        struct Cancel<'a, 's, R> {
            receiver: &'a mut Receiver<'s, R>,
            pending: bool,
        }

        impl<R> Drop for Cancel<'_, '_, R> {
            fn drop(&mut self) {
                if self.pending {
                    self.receiver.wait = None;
                    self.receiver.claim.cancel();
                }
            }
        }

        let mut cancel = Cancel {
            receiver: self,
            pending: true,
        };
        let item = poll_fn(|cx| cancel.receiver.step(Some(cx))).await;
        cancel.pending = false;
        item
    }
}
