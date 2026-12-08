//! Buffer ownership for reads through `Compat`. The adapter supplies the
//! operation to start; a pending read and any unread leases stay here.

use std::future::Future;
use std::io;
use std::mem;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use ruio::buf::{BufBundle, BufLease, BufResult};
#[cfg(ruio_compat_generic)]
type RecvStream = ruio::net::RecvStream<'static>;
#[cfg(ruio_compat_ring)]
use ruio::uring::ops::RecvStream;

use crate::{Adaptable, Compat};

pub(super) const DEFAULT_CAPACITY: usize = 16 << 10;

pub(super) enum Reader<R, P> {
    Buffer(Buffer<R>),
    Pool(P),
}

/// One owned buffer, lent to the read while it is in flight.
pub(super) struct Buffer<R> {
    read: Option<R>,
    buf: Vec<u8>,
    pos: usize,
    capacity: usize,
}

impl<R: Future<Output = BufResult<usize, Vec<u8>>> + Unpin> Buffer<R> {
    pub(super) fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "a read buffer holds at least one byte");
        Self {
            read: None,
            buf: Vec::new(),
            pos: 0,
            capacity,
        }
    }

    pub(super) fn poll_fill(
        &mut self,
        cx: &mut Context<'_>,
        start: impl FnOnce(Vec<u8>) -> R,
    ) -> Poll<io::Result<()>> {
        if self.pos < self.buf.len() {
            return Poll::Ready(Ok(()));
        }
        let read = self.read.get_or_insert_with(|| {
            let mut buf = mem::take(&mut self.buf);
            buf.clear();
            buf.reserve(self.capacity);
            self.pos = 0;
            start(buf)
        });
        let (result, buf) = ready!(Pin::new(read).poll(cx));
        self.read = None;
        self.buf = buf;
        Poll::Ready(result.map(drop))
    }
}

/// `source` identifies the pool to start receiving from on the first
/// read. Once armed, the same receive handles every subsequent poll.
pub(super) struct Pooled<P> {
    recv: Option<RecvStream>,
    source: P,
    lease: Option<BufLease>,
    pos: usize,
    rest: Option<<BufBundle as IntoIterator>::IntoIter>,
    /// An error found after copying bytes; the next read reports it.
    error: Option<io::Error>,
}

impl<P> Pooled<P> {
    pub(super) fn new(source: P) -> Self {
        Self {
            recv: None,
            source,
            lease: None,
            pos: 0,
            rest: None,
            error: None,
        }
    }

    pub(super) fn poll_fill(
        &mut self,
        cx: &mut Context<'_>,
        start: impl FnOnce(&P) -> RecvStream,
    ) -> Poll<io::Result<()>> {
        if self.lease.is_none() {
            if let Some(err) = self.error.take() {
                return Poll::Ready(Err(err));
            }
            let recv = self.recv.get_or_insert_with(|| start(&self.source));
            if let Some(bundle) = ready!(recv.poll_next(cx)) {
                self.take_in(bundle?);
            }
        }
        Poll::Ready(Ok(()))
    }

    fn take_in(&mut self, bundle: BufBundle) {
        let mut leases = bundle.into_iter();
        self.lease = leases.next();
        self.pos = 0;
        self.rest = Some(leases);
    }

    fn fill_ready(&mut self) {
        if self.lease.is_none() && self.error.is_none() {
            match self.recv.as_mut().and_then(RecvStream::next_ready) {
                Some(Ok(bundle)) => self.take_in(bundle),
                Some(Err(err)) => self.error = Some(err),
                None => {}
            }
        }
    }

    fn consume(&mut self, amount: usize) {
        if let Some(lease) = &self.lease {
            self.pos += amount.min(lease.len() - self.pos);
            if self.pos == lease.len() {
                // Recycle the lease now, even if the caller never polls again.
                self.lease = self.rest.as_mut().and_then(Iterator::next);
                self.pos = 0;
                if self.lease.is_none() {
                    self.rest = None;
                }
            }
        }
    }
}

impl<S: Adaptable> Compat<S> {
    /// The data received and not yet read, as far as it lies in one buffer:
    /// all of it, unless the adapter receives into a pool, whose later
    /// buffers may hold more.
    pub fn buffer(&self) -> &[u8] {
        match &self.reader {
            Reader::Buffer(r) => &r.buf[r.pos..],
            Reader::Pool(r) => r.lease.as_deref().map_or(&[], |lease| &lease[r.pos..]),
        }
    }

    pub(crate) fn consume(&mut self, amount: usize) {
        match &mut self.reader {
            Reader::Buffer(r) => r.pos += amount.min(r.buf.len() - r.pos),
            Reader::Pool(r) => r.consume(amount),
        }
    }

    /// Waits for the first bytes, then copies only what is already ready.
    pub(crate) fn poll_copy(
        &mut self,
        cx: &mut Context<'_>,
        room: usize,
        mut put: impl FnMut(&[u8]),
    ) -> Poll<io::Result<usize>> {
        if room == 0 {
            return Poll::Ready(Ok(0));
        }
        ready!(self.poll_fill_buf(cx))?;
        let mut copied = 0;
        while copied < room {
            if let Reader::Pool(pool) = &mut self.reader {
                pool.fill_ready();
            }
            let data = self.buffer();
            let len = data.len().min(room - copied);
            if len == 0 {
                break;
            }
            put(&data[..len]);
            self.consume(len);
            copied += len;
        }
        Poll::Ready(Ok(copied))
    }

    #[cfg(feature = "futures-io")]
    pub(crate) fn poll_read(
        &mut self,
        cx: &mut Context<'_>,
        dst: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let mut filled = 0;
        self.poll_copy(cx, dst.len(), |data| {
            dst[filled..filled + data.len()].copy_from_slice(data);
            filled += data.len();
        })
    }
}
