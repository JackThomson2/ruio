//! Datagram receive streams and their batched packet reader.

use std::collections::VecDeque;
use std::fmt;
use std::io;
use std::mem::MaybeUninit;
use std::net::SocketAddr;
use std::ops::{Deref, DerefMut};
use std::os::fd::{AsFd, AsRawFd};
#[cfg(feature = "futures")]
use std::pin::Pin;
use std::ptr;
use std::task::{Context, Poll};

use super::{Input, Receive, Receiver, Registration};
use crate::buf::{BufBundle, BufLease, BufPool, IoBufMut};
use crate::net::udp::backend;
use crate::net::udp_batch::decode_inet_storage;
use crate::net::udp_message::{self, taken, unbatched};
use crate::net::{MAX_BYTES, UdpMessage, writable};

/// Maximum number of datagrams drained in a single call by
/// [`crate::net::RecvStream`] and [`RecvFromStream`].
pub(super) const RECV_BATCH: usize = 32;

/// `kevent64_s.data` (`sb_cc`) threshold above which a cold UDP receive stream
/// starts directly in batched mode instead of probing singly.
#[cfg(ruio_kqueue)]
const UDP_COLD_BURST_BYTES: usize = 2048;

/// The datagrams and their sender addresses arriving on a UDP socket,
/// received into a [`BufPool`]. Made by
/// [`UdpSocket::recv_from_stream`](crate::net::UdpSocket::recv_from_stream).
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
    pub(in crate::net) fn new(
        input: Input<'a>,
        pool: &BufPool,
        local: SocketAddr,
    ) -> io::Result<Self> {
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
    pub(in crate::net) fn new(input: Input<'a>, pool: &BufPool) -> Self {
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

pub(super) fn recv_batch(
    socket: &Registration,
    leases: &mut [Option<BufLease>],
    buffered: &mut VecDeque<io::Result<BufBundle>>,
) -> io::Result<BufBundle> {
    let count = leases.len().min(RECV_BATCH);
    let mut caps = [0usize; RECV_BATCH];
    let mut overflow = [MaybeUninit::<u8>::uninit(); RECV_BATCH];
    let mut iovs = [MaybeUninit::<libc::iovec>::uninit(); RECV_BATCH];
    let mut msgs = [MaybeUninit::<backend::Message>::uninit(); RECV_BATCH];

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
        msgs[i].write(backend::Message::new(ptr::from_mut(iov_ptr), 1));
    }

    // SAFETY: `msgs[..count]` was initialized in the loop above.
    let msgs = unsafe { msgs[..count].assume_init_mut() };
    // SAFETY: `socket` is live and each entry points to distinct writable
    // lease or stack storage valid for this nonblocking call.
    let received = unsafe { backend::recv(socket.as_fd().as_raw_fd(), msgs) }?.get();
    for slot in &mut leases[received..count] {
        drop(slot.take());
    }

    let mut first = None;
    for i in 0..received {
        let mut lease = leases[i].take().expect("lease present for received packet");
        let copied = msgs[i].data_len().min(caps[i]);
        // SAFETY: the receive initialized the first `copied` bytes of `lease`.
        unsafe { lease.set_init(copied) };
        let item = BufBundle::of(lease);
        if i == 0 {
            first = Some(item);
        } else {
            buffered.push_back(Ok(item));
        }
    }
    Ok(first.expect("a receive fills at least one"))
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
    ) -> io::Result<Datagram> {
        let count = leases.len().min(RECV_BATCH);
        let mut froms = [MaybeUninit::<libc::sockaddr_storage>::uninit(); RECV_BATCH];
        let mut caps = [0usize; RECV_BATCH];
        let mut overflow = [MaybeUninit::<u8>::uninit(); RECV_BATCH];
        let mut iovs = [[MaybeUninit::<libc::iovec>::uninit(); 2]; RECV_BATCH];
        let mut msgs = [MaybeUninit::<backend::Message>::uninit(); RECV_BATCH];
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
            msgs[i].write(
                backend::Message::new(iovs[i].as_mut_ptr().cast(), iovlen)
                    .name(froms[i].as_mut_ptr().cast(), addr_cap as _),
            );
        }

        // SAFETY: `msgs[..count]` was initialized in the loop above.
        let msgs = unsafe { msgs[..count].assume_init_mut() };
        // SAFETY: `socket` is live and each entry points to distinct writable
        // lease or stack storage valid for this nonblocking call.
        let received = unsafe { backend::recv(socket.as_fd().as_raw_fd(), msgs) }?.get();
        for slot in &mut leases[received..count] {
            drop(slot.take());
        }

        let mut first = None;
        for i in 0..received {
            let mut lease = leases[i].take().expect("lease present for received packet");
            let msg = &msgs[i];
            // SAFETY: the receive wrote `msg.name_len()` bytes of peer address into `froms[i]`.
            let item = unsafe { decode_inet_storage(&froms[i], msg.name_len()) }.map(|from| {
                let (copied, truncated) = taken(msg.data_len(), caps[i], msg.flags());
                // SAFETY: the receive initialized `copied` bytes of `lease`.
                unsafe { lease.set_init(copied) };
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
        first.expect("a receive fills at least one")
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
    ) -> io::Result<UdpMessage> {
        udp_message::recv_batch(socket, leases, buffered)
    }
}

impl<R: Receive> Receiver<'_, R> {
    /// The batch that a stream taking one datagram at a time goes to, once
    /// it has reason to expect several. Kqueue reports the bytes queued
    /// behind a wake, and takes a receive that found a datagram for a
    /// reason as well.
    #[cfg(ruio_kqueue)]
    fn warm(&self, registration: &Registration) -> Option<u8> {
        let avail = registration.read_available();
        (self.run >= 1 || avail > UDP_COLD_BURST_BYTES).then_some(if avail > 8192 { 16 } else { 8 })
    }

    /// The batch that a stream taking one datagram at a time goes to, once
    /// it has reason to expect several. Epoll reports nothing of what is
    /// queued, and one datagram says nothing of a second: a batch asked for
    /// after each that comes alone claims its leases to hand them back. Two
    /// receives in a row that found one are the reason.
    #[cfg(ruio_epoll)]
    fn warm(&self, _: &Registration) -> Option<u8> {
        (self.run >= 2).then_some(8)
    }

    pub(super) fn recv_packets(
        &mut self,
        registration: &Registration,
        first: BufLease,
    ) -> io::Result<Option<R::Item>> {
        if !backend::recv_available() {
            return self.receive.recv(self.input, first);
        }
        if self.batch_limit == 1
            && let Some(target) = self.warm(registration)
        {
            self.batch_limit = target.min(R::MAX_BATCH as u8);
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
        match self
            .receive
            .recv_batch(registration, &mut leases[..count], &mut self.buffered)
        {
            Ok(item) => {
                let got = 1 + (self.buffered.len() - before);
                if got == count {
                    self.batch_limit = self.batch_limit.saturating_mul(2).min(R::MAX_BATCH as u8);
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
            Err(err) if unbatched(&err) => {
                let lease = leases[0].take().expect("first lease present");
                for slot in &mut leases[1..count] {
                    drop(slot.take());
                }
                self.batch_limit = 1;
                self.receive.recv(self.input, lease)
            }
            Err(err) => Err(err),
        }
    }
}
