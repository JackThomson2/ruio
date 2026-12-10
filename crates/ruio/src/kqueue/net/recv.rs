use std::collections::VecDeque;
use std::fmt;
use std::future::poll_fn;
use std::io;
use std::mem::MaybeUninit;
use std::net::SocketAddr;
use std::ops::{Deref, DerefMut};
use std::os::fd::{AsFd, AsRawFd};
use std::pin::Pin;
use std::ptr;
use std::task::{Context, Poll, Waker, ready};

use ruio_buf::pool::Claim;
use ruio_kqueue::msgx::{self, MsgHdrX};
use ruio_kqueue::{Interest, Readiness, Registration};

use super::datagram::Input;
use super::udp_batch::decode_inet_storage;
use super::{MAX_BYTES, UdpMessage, udp_message, writable};
use crate::buf::{BufBundle, BufLease, BufPool, IoBufMut};

/// Maximum number of datagrams drained in a single `recvmsg_x` call by
/// [`RecvStream`] and [`RecvFromStream`].
const RECV_BATCH: usize = 32;

/// Maximum number of pool buffers filled in a single `readv` call by a
/// byte-stream [`RecvStream`] when `kevent64_s.data` reports a burst.
const STREAM_READV_MAX: usize = 16;

/// `kevent64_s.data` (`sb_cc`) threshold above which a cold UDP receive stream
/// starts directly in batched `recvmsg_x` mode instead of probing singly.
const UDP_COLD_BURST_BYTES: usize = 2048;

/// Data arriving on a TCP or Unix stream, or datagrams arriving on a UDP
/// or Unix datagram socket, received into a [`BufPool`].
///
/// For byte streams, a receive may fill multiple pool buffers in one
/// [`BufBundle`] when the kernel reports more bytes queued than fit in a
/// single buffer. For datagrams, each item is one message (possibly empty),
/// and a tail that does not fit is discarded. A byte stream ends at EOF;
/// either kind ends after yielding an error.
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

    /// Upper bound on datagrams received in one `recvmsg_x` call for this mode.
    const MAX_BATCH: usize = RECV_BATCH;

    /// Receives into a lease without waiting. Only byte-stream EOF is `None`.
    fn recv(&self, input: Input<'_>, lease: BufLease) -> io::Result<Option<Self::Item>>;

    /// Receives up to `leases.len()` datagrams in one `recvmsg_x` call on a
    /// native packet socket, returning the first item and pushing the rest into
    /// `buffered`. Unused leases are dropped before returning.
    fn recv_batch(
        &self,
        socket: &Registration,
        leases: &mut [Option<BufLease>],
        buffered: &mut VecDeque<io::Result<Self::Item>>,
    ) -> io::Result<Option<Self::Item>>;

    /// Receives a burst of bytes from a byte stream into multiple leases in
    /// one `readv` call, returning `None` at EOF. Only implemented for
    /// [`Payload`].
    fn recv_stream_batch(
        &self,
        _socket: &Registration,
        _leases: &mut [Option<BufLease>],
    ) -> io::Result<Option<Self::Item>> {
        Err(io::ErrorKind::Unsupported.into())
    }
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

    fn recv_stream_batch(
        &self,
        socket: &Registration,
        leases: &mut [Option<BufLease>],
    ) -> io::Result<Option<BufBundle>> {
        let count = leases.len().min(STREAM_READV_MAX);
        let mut iovs = [MaybeUninit::<libc::iovec>::uninit(); STREAM_READV_MAX];
        let mut caps = [0usize; STREAM_READV_MAX];
        let mut total_requested = 0usize;
        let mut iov_count = 0usize;

        for slot in &mut leases[..count] {
            let room = MAX_BYTES.saturating_sub(total_requested);
            if room == 0 {
                break;
            }
            let lease = slot.as_mut().expect("caller supplied count leases");
            let dst = writable(lease);
            let cap = dst.len().min(room);
            if cap == 0 {
                continue;
            }
            caps[iov_count] = cap;
            iovs[iov_count].write(libc::iovec {
                iov_base: dst.as_mut_ptr().cast(),
                iov_len: cap,
            });
            total_requested += cap;
            iov_count += 1;
        }
        if iov_count == 0 {
            return Ok(None);
        }

        // SAFETY: `iovs[..iov_count]` was initialized in the loop above.
        let iovs = unsafe { iovs[..iov_count].assume_init_ref() };
        // SAFETY: `socket` is live and each `iovec` points to distinct
        // writable lease memory valid for this nonblocking `readv` call.
        let n = unsafe { libc::readv(socket.as_fd().as_raw_fd(), iovs.as_ptr(), iov_count as _) };
        if n < 0 {
            return Err(io::Error::last_os_error());
        }
        let n = n as usize;
        socket.stream_read(n, total_requested);
        if n == 0 {
            return Ok(None);
        }

        let mut remaining = n;
        let mut bundle: Option<BufBundle> = None;
        for (i, slot) in leases[..iov_count].iter_mut().enumerate() {
            let mut lease = slot.take().expect("lease present for iovec slot");
            if remaining == 0 {
                drop(lease);
                continue;
            }
            let take = remaining.min(caps[i]);
            // SAFETY: `readv` initialized the first `take` bytes of `lease`.
            unsafe { lease.set_init(take) };
            remaining -= take;
            match &mut bundle {
                None => bundle = Some(BufBundle::of(lease)),
                Some(existing) => existing.append(BufBundle::of(lease)),
            }
        }
        for slot in &mut leases[iov_count..count] {
            drop(slot.take());
        }
        Ok(bundle)
    }

    fn recv_batch(
        &self,
        socket: &Registration,
        leases: &mut [Option<BufLease>],
        buffered: &mut VecDeque<io::Result<BufBundle>>,
    ) -> io::Result<Option<BufBundle>> {
        let count = leases.len().min(RECV_BATCH);
        let mut caps = [0usize; RECV_BATCH];
        let mut overflow = [MaybeUninit::<u8>::uninit(); RECV_BATCH];
        let mut iovs = [MaybeUninit::<libc::iovec>::uninit(); RECV_BATCH];
        let mut msgs = [MaybeUninit::<MsgHdrX>::uninit(); RECV_BATCH];

        for i in 0..count {
            let lease = leases[i].as_mut().expect("caller supplied count leases");
            let dst = writable(lease);
            let cap = dst.len().min(MAX_BYTES);
            caps[i] = cap;
            let iov_ptr = iovs[i].write(if cap == 0 {
                libc::iovec {
                    iov_base: overflow[i].as_mut_ptr().cast(),
                    iov_len: 1,
                }
            } else {
                libc::iovec {
                    iov_base: dst.as_mut_ptr().cast(),
                    iov_len: cap,
                }
            });
            msgs[i].write(MsgHdrX {
                msg_iov: ptr::from_mut(iov_ptr),
                msg_iovlen: 1,
                ..MsgHdrX::EMPTY
            });
        }

        // SAFETY: `msgs[..count]` was initialized in the loop above.
        let msgs = unsafe { msgs[..count].assume_init_mut() };
        // SAFETY: `socket` is live and each entry points to distinct writable
        // lease or stack storage valid for this nonblocking call.
        let received =
            unsafe { msgx::recvmsg_x(socket.as_fd().as_raw_fd(), msgs, libc::MSG_DONTWAIT) }?;
        for slot in &mut leases[received..count] {
            drop(slot.take());
        }
        if received == 0 {
            return Err(io::ErrorKind::WouldBlock.into());
        }

        let mut first = None;
        for i in 0..received {
            let mut lease = leases[i].take().expect("lease present for received packet");
            let copied = msgs[i].msg_datalen.min(caps[i]);
            // SAFETY: `recvmsg_x` initialized the first `copied` bytes of `lease`.
            unsafe { lease.set_init(copied) };
            let item = BufBundle::of(lease);
            if i == 0 {
                first = Some(item);
            } else {
                buffered.push_back(Ok(item));
            }
        }
        Ok(first)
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

    fn recv_batch(
        &self,
        socket: &Registration,
        leases: &mut [Option<BufLease>],
        buffered: &mut VecDeque<io::Result<Datagram>>,
    ) -> io::Result<Option<Datagram>> {
        let count = leases.len().min(RECV_BATCH);
        let mut froms = [MaybeUninit::<libc::sockaddr_storage>::uninit(); RECV_BATCH];
        let mut caps = [0usize; RECV_BATCH];
        let mut overflow = [MaybeUninit::<u8>::uninit(); RECV_BATCH];
        let mut iovs = [[MaybeUninit::<libc::iovec>::uninit(); 2]; RECV_BATCH];
        let mut msgs = [MaybeUninit::<MsgHdrX>::uninit(); RECV_BATCH];
        let addr_cap = size_of::<libc::sockaddr_storage>();

        for i in 0..count {
            let lease = leases[i].as_mut().expect("caller supplied count leases");
            lease.leave_out(self.headroom);
            let dst = writable(lease);
            let cap = dst.len().min(MAX_BYTES);
            caps[i] = cap;
            let iovlen = if cap == 0 {
                iovs[i][0].write(libc::iovec {
                    iov_base: overflow[i].as_mut_ptr().cast(),
                    iov_len: 1,
                });
                1
            } else {
                iovs[i][0].write(libc::iovec {
                    iov_base: dst.as_mut_ptr().cast(),
                    iov_len: cap,
                });
                iovs[i][1].write(libc::iovec {
                    iov_base: overflow[i].as_mut_ptr().cast(),
                    iov_len: 1,
                });
                2
            };
            msgs[i].write(MsgHdrX {
                msg_name: froms[i].as_mut_ptr().cast(),
                msg_namelen: addr_cap as _,
                msg_iov: iovs[i].as_mut_ptr().cast(),
                msg_iovlen: iovlen,
                ..MsgHdrX::EMPTY
            });
        }

        // SAFETY: `msgs[..count]` was initialized in the loop above.
        let msgs = unsafe { msgs[..count].assume_init_mut() };
        // SAFETY: `socket` is live and each entry points to distinct writable
        // lease or stack storage valid for this nonblocking call.
        let received =
            unsafe { msgx::recvmsg_x(socket.as_fd().as_raw_fd(), msgs, libc::MSG_DONTWAIT) }?;
        for slot in &mut leases[received..count] {
            drop(slot.take());
        }
        if received == 0 {
            return Err(io::ErrorKind::WouldBlock.into());
        }

        let mut first = None;
        for i in 0..received {
            let mut lease = leases[i].take().expect("lease present for received packet");
            let msg = &msgs[i];
            // SAFETY: `recvmsg_x` wrote `msg.msg_namelen` bytes of peer address into `froms[i]`.
            let item = unsafe { decode_inet_storage(&froms[i], msg.msg_namelen) }.map(|from| {
                let datalen = msg.msg_datalen;
                let copied = datalen.min(caps[i]);
                // SAFETY: `recvmsg_x` initialized `copied` bytes of `lease`.
                unsafe { lease.set_init(copied) };
                let truncated =
                    datalen > caps[i] || msg.msg_flags & (libc::MSG_TRUNC | libc::MSG_RCVMORE) != 0;
                Datagram {
                    data: lease,
                    from,
                    truncated,
                }
            });
            if i == 0 {
                first = Some(item);
            } else {
                buffered.push_back(item);
            }
        }
        first.expect("received > 0").map(Some)
    }
}

#[derive(Debug)]
struct Message;

impl Receive for Message {
    type Item = UdpMessage;

    const MAX_BATCH: usize = udp_message::MSG_RECV_BATCH;

    fn recv(&self, input: Input<'_>, mut data: BufLease) -> io::Result<Option<UdpMessage>> {
        let meta = input.message(&mut data)?;
        Ok(Some(UdpMessage { data, meta }))
    }

    fn recv_batch(
        &self,
        socket: &Registration,
        leases: &mut [Option<BufLease>],
        buffered: &mut VecDeque<io::Result<UdpMessage>>,
    ) -> io::Result<Option<UdpMessage>> {
        udp_message::recv_batch(socket, leases, buffered).map(Some)
    }
}

/// A reader either waits for socket readiness or queues a pool claim,
/// never both. It only holds a checked-out lease during a synchronous read
/// (plus any datagrams already drained by a batched `recvmsg_x` call).
#[derive(Debug)]
struct Receiver<'a, R: Receive> {
    input: Input<'a>,
    claim: Claim,
    wait: Option<Readiness>,
    receive: R,
    buffered: VecDeque<io::Result<R::Item>>,
    /// Adaptive `recvmsg_x` batch size for native packet sockets. Starts at 1
    /// so cold pools and single-packet exchanges never over-lease buffers, and
    /// ramps up to `R::MAX_BATCH` when bursts arrive.
    batch_limit: u8,
    /// Upper bound on pool buffers combined into a single byte-stream `readv`
    /// bundle (at most half the pool, capped at [`STREAM_READV_MAX`]).
    max_stream_bufs: u8,
    consecutive_ready: bool,
    ended: bool,
}

impl<'a, R: Receive> Receiver<'a, R> {
    fn new(input: Input<'a>, pool: &BufPool, receive: R) -> Self {
        let max_stream_bufs = (pool.count() / 2).clamp(1, STREAM_READV_MAX) as u8;
        Self {
            input,
            claim: Claim::new(pool),
            wait: None,
            receive,
            buffered: VecDeque::new(),
            batch_limit: 1,
            max_stream_bufs,
            consecutive_ready: false,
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

    fn recv_into(&mut self, first: BufLease) -> io::Result<Option<R::Item>> {
        match self.input {
            Input::Stream(registration) => {
                let max_bufs = usize::from(self.max_stream_bufs);
                let cap = first.capacity();
                let avail = registration.read_available();
                if max_bufs > 1 && cap > 0 && avail > cap {
                    let want = avail.div_ceil(cap).min(max_bufs);
                    let mut leases: [Option<BufLease>; STREAM_READV_MAX] =
                        [const { None }; STREAM_READV_MAX];
                    leases[0] = Some(first);
                    let mut count = 1;
                    while count < want {
                        let Some(extra) = self.claim.take() else {
                            break;
                        };
                        leases[count] = Some(extra);
                        count += 1;
                    }
                    if count >= 2 {
                        return self
                            .receive
                            .recv_stream_batch(registration, &mut leases[..count]);
                    }
                    let lease = leases[0].take().expect("first lease present");
                    return self.receive.recv(self.input, lease);
                }
                self.receive.recv(self.input, first)
            }
            Input::Packet(registration) => {
                if !msgx::recv_available() {
                    return self.receive.recv(self.input, first);
                }
                if self.batch_limit == 1 {
                    let avail = registration.read_available();
                    if self.consecutive_ready || avail > UDP_COLD_BURST_BYTES {
                        let target = if avail > 8192 { 16 } else { 8 };
                        self.batch_limit = target.min(R::MAX_BATCH as u8);
                    }
                }
                let want = usize::from(self.batch_limit).min(R::MAX_BATCH);
                if want <= 1 {
                    return self.receive.recv(self.input, first);
                }
                let mut leases: [Option<BufLease>; RECV_BATCH] = [const { None }; RECV_BATCH];
                leases[0] = Some(first);
                let mut count = 1;
                while count < want {
                    let Some(extra) = self.claim.take() else {
                        break;
                    };
                    leases[count] = Some(extra);
                    count += 1;
                }
                if count < 2 {
                    let lease = leases[0].take().expect("first lease present");
                    return self.receive.recv(self.input, lease);
                }
                let before = self.buffered.len();
                match self.receive.recv_batch(
                    registration,
                    &mut leases[..count],
                    &mut self.buffered,
                ) {
                    Ok(Some(item)) => {
                        let got = 1 + (self.buffered.len() - before);
                        if got == count {
                            self.batch_limit =
                                self.batch_limit.saturating_mul(2).min(R::MAX_BATCH as u8);
                        } else if got <= 1 {
                            self.batch_limit = (self.batch_limit / 2).max(1);
                        } else if got * 2 < count {
                            // Track actual burst depth closely so we don't repeatedly
                            // lease and return unused pool buffers on partial bursts.
                            let target = got.next_power_of_two().clamp(2, R::MAX_BATCH);
                            self.batch_limit = target as u8;
                        }
                        Ok(Some(item))
                    }
                    Err(err)
                        if matches!(
                            err.raw_os_error(),
                            Some(libc::ENOSYS | libc::EOPNOTSUPP | libc::ENOTSUP)
                        ) =>
                    {
                        let lease = leases[0].take().expect("first lease present");
                        for slot in &mut leases[1..count] {
                            drop(slot.take());
                        }
                        self.batch_limit = 1;
                        self.receive.recv(self.input, lease)
                    }
                    other => other,
                }
            }
            Input::Shared(_) => self.receive.recv(self.input, first),
        }
    }

    fn step(&mut self, mut cx: Option<&mut Context<'_>>) -> Poll<Option<io::Result<R::Item>>> {
        if self.ended {
            return Poll::Ready(None);
        }
        let mut noop = Context::from_waker(Waker::noop());
        if !self.buffered.is_empty() {
            let budget = ready!(crate::coop::poll_proceed(
                cx.as_deref_mut().unwrap_or(&mut noop)
            ));
            let item = self
                .buffered
                .pop_front()
                .expect("buffered checked non-empty");
            budget.made_progress();
            return match item {
                Ok(item) => Poll::Ready(Some(Ok(item))),
                Err(err) => self.finish(Err(err)),
            };
        }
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
                Ok(lease) => self.recv_into(lease),
                Err(err) => Err(err),
            };
            match result {
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    self.consecutive_ready = false;
                    let registration = self.input.registration();
                    registration.clear_ready(Interest::Readable);
                    if cx.is_none() {
                        return Poll::Pending;
                    }
                    self.wait = Some(registration.ready(Interest::Readable));
                }
                Ok(Some(item)) => {
                    self.consecutive_ready = true;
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
        self.buffered.clear();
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
        struct Cancel<'a, 's, R: Receive> {
            receiver: &'a mut Receiver<'s, R>,
            pending: bool,
        }

        impl<R: Receive> Drop for Cancel<'_, '_, R> {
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
