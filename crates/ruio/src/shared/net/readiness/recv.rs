use std::collections::VecDeque;
use std::future::poll_fn;
use std::io;
#[cfg(ruio_epoll)]
use std::mem;
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, AsRawFd};
use std::pin::Pin;
use std::task::{Context, Poll, Waker, ready};

use ruio_buf::pool::Claim;

use super::datagram::Input;
use super::engine::{Interest, Readiness, Registration};
use super::{MAX_BYTES, writable};
use crate::buf::{BufBundle, BufLease, BufPool, IoBufMut};

#[path = "packets.rs"]
mod packets;
pub use packets::{Datagram, RecvFromStream, RecvMsgStream};

/// Maximum number of pool buffers filled in a single `readv` call by a
/// byte-stream [`RecvStream`] during a burst.
const STREAM_READV_MAX: usize = 16;

/// Data arriving on a TCP or Unix stream, or datagrams arriving on a UDP
/// or Unix datagram socket, received into a [`BufPool`].
///
/// For byte streams, a receive may fill multiple pool buffers in one
/// [`BufBundle`]. Kqueue reports how much data is queued; epoll starts
/// with one buffer, grows the batch on full reads and, under load, sizes
/// the next burst's first read for the preceding burst.
/// For datagrams, each item is one message (possibly empty), and a tail
/// that does not fit is discarded. A byte stream ends at EOF; either kind
/// ends after yielding an error.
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
    ///
    /// On epoll a byte stream has none the first time it is asked after an
    /// item, while the thread waits on one peer at a time: the task answers
    /// what it has, and what else has arrived is there the next time it
    /// asks, or waits. Under load the items come as long as there is data.
    pub fn next_ready(&mut self) -> Option<io::Result<BufBundle>> {
        self.0.next_ready()
    }

    /// Whether the stream has reached EOF or yielded an error.
    pub fn is_ended(&self) -> bool {
        self.0.ended
    }
}

trait Receive {
    type Item;

    /// Upper bound on datagrams received in one call for this mode.
    const MAX_BATCH: usize = packets::RECV_BATCH;

    /// Receives into a lease without waiting. Only byte-stream EOF is `None`.
    fn recv(&self, input: Input<'_>, lease: BufLease) -> io::Result<Option<Self::Item>>;

    /// Receives up to `leases.len()` datagrams in one call on a native
    /// packet socket, returning the first item, which a call that succeeds
    /// always has, and pushing the rest into `buffered`. Unused leases are
    /// dropped before returning.
    fn recv_batch(
        &self,
        socket: &Registration,
        leases: &mut [Option<BufLease>],
        buffered: &mut VecDeque<io::Result<Self::Item>>,
    ) -> io::Result<Self::Item>;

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

    /// Pool buffers filled to capacity by a byte-stream read.
    #[cfg(ruio_epoll)]
    fn full_buffers(_item: &Self::Item) -> u8 {
        0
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

    #[cfg(ruio_epoll)]
    fn full_buffers(item: &BufBundle) -> u8 {
        // Only the last lease can be short.
        let last = item.into_iter().next_back();
        item.buffers() as u8 - u8::from(last.is_some_and(|lease| lease.len() < lease.capacity()))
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
    ) -> io::Result<BufBundle> {
        packets::recv_batch(socket, leases, buffered)
    }
}

/// How far the caller has looked past a full byte-stream read.
#[cfg(ruio_epoll)]
#[derive(Debug, Default)]
enum Probe {
    #[default]
    None,
    /// The caller has the item and has not probed for more.
    Handed,
    /// The first probe left the caller to answer a lone peer.
    HeldBack,
}

/// A reader either waits for socket readiness or queues a pool claim,
/// never both. It only holds a checked-out lease during a synchronous read
/// (plus any datagrams already drained by a batched receive).
#[derive(Debug)]
struct Receiver<'a, R: Receive> {
    input: Input<'a>,
    claim: Claim,
    wait: Option<Readiness>,
    receive: R,
    buffered: VecDeque<io::Result<R::Item>>,
    /// Start with one lease. Grow the batch only when reads fill it.
    batch_limit: u8,
    /// Upper bound on pool buffers combined into a single byte-stream `readv`
    /// bundle (at most half the pool, capped at [`STREAM_READV_MAX`]).
    max_stream_bufs: u8,
    /// The receives in a row that have found data, since one last would
    /// block.
    run: u8,
    /// Full buffers read from a byte stream since the last drain.
    #[cfg(ruio_epoll)]
    filled: u8,
    #[cfg(ruio_epoll)]
    probe: Probe,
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
            run: 0,
            #[cfg(ruio_epoll)]
            filled: 0,
            #[cfg(ruio_epoll)]
            probe: Probe::None,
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
                #[cfg(ruio_kqueue)]
                let want = registration
                    .read_available()
                    .div_ceil(first.capacity())
                    .min(max_bufs);
                #[cfg(ruio_epoll)]
                let want = {
                    // Waiting after a probe held back starts small again:
                    // the caller can reply while its peer is still writing.
                    // A second probe clears HeldBack and keeps the batch.
                    if matches!(self.probe, Probe::HeldBack) {
                        self.batch_limit = 1;
                    }
                    usize::from(self.batch_limit).min(max_bufs)
                };
                if want > 1 {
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
            Input::Packet(registration) => self.recv_packets(registration, first),
            #[cfg(ruio_kqueue)]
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
                    self.run = 0;
                    #[cfg(ruio_epoll)]
                    if let Input::Stream(registration) = self.input {
                        self.burst_ended(registration);
                    }
                    let registration = self.input.registration();
                    registration.clear_ready(Interest::Readable);
                    if cx.is_none() {
                        return Poll::Pending;
                    }
                    self.wait = Some(registration.ready(Interest::Readable));
                }
                Ok(Some(item)) => {
                    #[cfg(ruio_epoll)]
                    if let Input::Stream(registration) = self.input {
                        self.filled = self.filled.saturating_add(R::full_buffers(&item));
                        if registration.is_ready(Interest::Readable) {
                            self.batch_limit = (self.batch_limit * 2).min(self.max_stream_bufs);
                            self.probe = Probe::Handed;
                        } else {
                            self.burst_ended(registration);
                        }
                    }
                    self.run = self.run.saturating_add(1);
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

    /// Ask for one more buffer than the last burst filled. A repeat then
    /// fits in one short read even on a buffer boundary, without a second
    /// call to discover WouldBlock. Keep the first read small for a lone
    /// peer, so it can be answered before reading on.
    #[cfg(ruio_epoll)]
    fn burst_ended(&mut self, registration: &Registration) {
        self.probe = Probe::None;
        let filled = mem::take(&mut self.filled);
        // A short first buffer needs no lookup of the engine's load.
        self.batch_limit = if filled != 0 && registration.reported_several_last_turn() {
            filled.saturating_add(1).min(self.max_stream_bufs)
        } else {
            1
        };
    }

    /// Whether a probe leaves a byte stream's socket alone, as the first
    /// after an item does while the thread waits on one peer at a time,
    /// which the engine's last turn reporting one descriptor tells. The
    /// task then has what the item brought to answer with before it comes
    /// for more: its peer, which waits for the answer, receives the first
    /// of it while the rest of the message is read, and no read that would
    /// block is made ahead of an answer that is whole. Under load the
    /// probe gathers what has arrived, for one answer to take all of it:
    /// each send costs the kernel a transmit and the peer a wake-up, which
    /// pay only while the thread would otherwise wait for the peer.
    ///
    /// Kqueue, whose filter says how much is queued, reads a message whole
    /// where it fits a batch, and has no parts of it to hold back between.
    #[cfg(ruio_epoll)]
    fn holds_back(&mut self) -> bool {
        if matches!(mem::take(&mut self.probe), Probe::Handed)
            && !self.input.registration().reported_several_last_turn()
        {
            self.probe = Probe::HeldBack;
            return true;
        }
        false
    }

    fn next_ready(&mut self) -> Option<io::Result<R::Item>> {
        #[cfg(ruio_epoll)]
        if self.holds_back() {
            return None;
        }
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
