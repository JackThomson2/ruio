//! Buffered output on owned-buffer writers.

use std::cell::{RefCell, RefMut};
use std::fmt;
use std::io;
use std::mem;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, ready};

use super::{AsyncRead, AsyncWrite, BufReader, BufferedRead, DEFAULT_CAPACITY, LineBatch, Lines};
use crate::buf::{BufResult, IoBuf, IoBufMut};

/// Collects small writes and sends large owned buffers directly, after
/// draining any older bytes. **Flush before dropping**: neither drop nor
/// [`into_inner`](Self::into_inner) can perform asynchronous I/O.
///
/// One owned write may be in flight at a time. A second returns
/// `AlreadyExists`. As with an unbuffered write, cancelling a submission
/// can leave its outcome unknown: retrying may duplicate bytes. Reads pass
/// through and do not implicitly flush.
#[derive(Debug)]
pub struct BufWriter<W> {
    inner: W,
    batch: RefCell<Batch>,
}

// Only submissions clone the Rc. Dropping a pending operation must not
// free memory the kernel still holds, or lose the writer's pending bytes.
#[derive(Clone, Debug)]
struct Batch {
    // Bytes before `sent` were acknowledged. Only [sent, end) belongs
    // to the next submission. Publishing a record means advancing end.
    bytes: Rc<[u8]>,
    sent: usize,
    end: usize,
}

impl Batch {
    fn pending(&self) -> &[u8] {
        &self.bytes[self.sent..self.end]
    }

    #[inline]
    fn room(&self) -> usize {
        self.bytes.len() - self.end
    }

    #[inline]
    fn append(&mut self, bytes: &[u8]) {
        let end = self.end + bytes.len();
        Rc::make_mut(&mut self.bytes)[self.end..end].copy_from_slice(bytes);
        self.end = end;
    }
}

// SAFETY: each submission owns a reference to an immutable allocation.
// All bytes after sent through len are initialized. Mutating the writer's
// own copy requires unique ownership.
unsafe impl IoBuf for Batch {
    fn stable_ptr(&self) -> *const u8 {
        self.pending().as_ptr()
    }

    fn bytes_init(&self) -> usize {
        self.pending().len()
    }

    fn bytes_total(&self) -> usize {
        self.bytes_init()
    }
}

impl<W> BufWriter<W> {
    /// Buffers up to 8 KiB.
    pub fn new(inner: W) -> Self {
        Self::with_capacity(DEFAULT_CAPACITY, inner)
    }

    /// Buffers up to `capacity` bytes (at least one).
    pub fn with_capacity(capacity: usize, inner: W) -> Self {
        Self {
            inner,
            batch: RefCell::new(Batch {
                bytes: vec![0; capacity.max(1)].into(),
                end: 0,
                sent: 0,
            }),
        }
    }

    /// The sink. Writing directly may reorder bytes.
    pub fn get_ref(&self) -> &W {
        &self.inner
    }

    /// The sink, with exclusive access.
    pub fn get_mut(&mut self) -> &mut W {
        &mut self.inner
    }

    /// Returns the sink, discarding any unflushed bytes.
    pub fn into_inner(self) -> W {
        self.inner
    }

    /// Bytes not yet acknowledged by the sink.
    pub fn buffer(&mut self) -> &[u8] {
        self.batch.get_mut().pending()
    }

    /// Size of the write buffer in bytes.
    pub fn capacity(&mut self) -> usize {
        self.batch.get_mut().bytes.len()
    }
}

impl<W: AsyncWrite> BufWriter<W> {
    /// Encodes exactly `len` bytes directly into a zeroed slice of the
    /// buffer. If necessary, flushes older bytes before invoking `encode`.
    /// An encoder error or panic discards just the new record. Records
    /// larger than the capacity return `InvalidInput` without flushing.
    #[inline]
    pub async fn write_record(
        &mut self,
        len: usize,
        encode: impl FnOnce(&mut [u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        let batch = self.batch.get_mut();
        if len > batch.bytes.len() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        if len > batch.room() {
            Flush::new(&self.inner, &mut *batch).await?;
        }
        let end = batch.end + len;
        let dst = &mut Rc::make_mut(&mut batch.bytes)[batch.end..end];
        dst.fill(0);
        encode(dst)?;
        batch.end = end;
        Ok(())
    }

    /// Writes a borrowed slice, bypassing the buffer for large inputs
    /// when the sink supports direct borrowed writes. On error or
    /// cancellation, a prefix may have been buffered or sent. For large writes
    /// prefer [`AsyncWrite::write_all`] to avoid the copy.
    #[inline]
    pub async fn write_bytes(&mut self, bytes: &[u8]) -> io::Result<()> {
        let batch = self.batch.get_mut();
        if bytes.len() < batch.room() {
            batch.append(bytes);
            return Ok(());
        }
        self.write_overflow(bytes).await
    }

    #[inline(never)]
    async fn write_overflow(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        let batch = self.batch.get_mut();
        if bytes.len() >= batch.bytes.len() {
            if !batch.pending().is_empty() {
                Flush::new(&self.inner, &mut *batch).await?;
            }
            while bytes.len() >= batch.bytes.len() {
                let Some(result) = self.inner.write_borrowed(bytes).await else {
                    break;
                };
                let n = result?;
                if n == 0 {
                    return Err(io::ErrorKind::WriteZero.into());
                }
                bytes = bytes.get(n..).ok_or(io::ErrorKind::InvalidData)?;
            }
        }
        while bytes.len() > batch.room() {
            let (head, tail) = bytes.split_at(batch.room());
            batch.append(head);
            Flush::new(&self.inner, &mut *batch).await?;
            bytes = tail;
        }
        batch.append(bytes);
        Ok(())
    }

    /// Writes all pending bytes to the inner writer (not a disk sync).
    /// On an I/O error the next flush resumes at the unwritten suffix.
    pub async fn flush(&mut self) -> io::Result<()> {
        Flush::new(&self.inner, self.batch.get_mut()).await
    }
}

// The same drain loop serves explicit flush, borrowed writes and owned
// writes that need more room. Only `op` is structurally pinned.
struct Flush<'a, W: AsyncWrite, G> {
    inner: &'a W,
    batch: Option<G>,
    op: Option<W::Write<'a, Batch>>,
}

impl<'a, W: AsyncWrite, G> Flush<'a, W, G> {
    fn new(inner: &'a W, batch: G) -> Self {
        Self {
            inner,
            batch: Some(batch),
            op: None,
        }
    }
}

impl<W: AsyncWrite, G: std::ops::DerefMut<Target = Batch>> Future for Flush<'_, W, G> {
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: op is only assigned in place or polled through a pin.
        let this = unsafe { self.get_unchecked_mut() };
        let batch = this.batch.as_deref_mut().expect("one flush");
        while !batch.pending().is_empty() {
            let op = this
                .op
                .get_or_insert_with(|| this.inner.write(batch.clone()));
            // SAFETY: the operation stays in place until assignment below.
            let (result, _) = ready!(unsafe { Pin::new_unchecked(op) }.poll(cx));
            this.op = None;
            let n = result?;
            if n == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            if n > batch.pending().len() {
                return Poll::Ready(Err(io::ErrorKind::InvalidData.into()));
            }
            batch.sent += n;
        }
        batch.end = 0;
        batch.sent = 0;
        Poll::Ready(Ok(()))
    }
}

impl<W: AsyncRead> AsyncRead for BufWriter<W> {
    type Read<'a, B: IoBufMut>
        = W::Read<'a, B>
    where
        Self: 'a;

    #[inline]
    fn read<B: IoBufMut>(&self, buf: B) -> Self::Read<'_, B> {
        self.inner.read(buf)
    }
}

impl<W: AsyncWrite> AsyncWrite for BufWriter<W> {
    type Write<'a, B: IoBuf>
        = BufferedWrite<'a, W, B>
    where
        Self: 'a;

    #[inline]
    fn write<B: IoBuf>(&self, buf: B) -> Self::Write<'_, B> {
        BufferedWrite(Write::Start(self, buf))
    }
}

/// An owned write through a [`BufWriter`].
#[must_use = "a write does nothing until polled"]
pub struct BufferedWrite<'a, W: AsyncWrite, B: IoBuf>(Write<'a, W, B>);

enum Write<'a, W: AsyncWrite, B: IoBuf> {
    Start(&'a BufWriter<W>, B),
    Drain(Flush<'a, W, RefMut<'a, Batch>>, Option<B>),
    Direct(W::Write<'a, B>, RefMut<'a, Batch>),
    Done,
}

impl<W: AsyncWrite, B: IoBuf> fmt::Debug for BufferedWrite<'_, W, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BufferedWrite").finish_non_exhaustive()
    }
}

impl<W: AsyncWrite, B: IoBuf> Future for BufferedWrite<'_, W, B> {
    type Output = BufResult<usize, B>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: the flush and direct write are the only pinned fields.
        // Neither moves; assignment drops them in place.
        let state = &mut unsafe { self.get_unchecked_mut() }.0;
        if matches!(state, Write::Start(..)) {
            let Write::Start(writer, buf) = mem::replace(state, Write::Done) else {
                unreachable!()
            };
            let Ok(mut batch) = writer.batch.try_borrow_mut() else {
                return Poll::Ready((Err(io::ErrorKind::AlreadyExists.into()), buf));
            };
            if buf.bytes_init() < batch.bytes.len() && buf.bytes_init() <= batch.room() {
                return Poll::Ready(copy_into(&mut batch, buf));
            }
            *state = Write::Drain(Flush::new(&writer.inner, batch), Some(buf));
        }
        if let Write::Drain(flush, input) = state {
            // SAFETY: the flush stays in place until assignment.
            let result = ready!(unsafe { Pin::new_unchecked(&mut *flush) }.poll(cx));
            let buf = input.take().expect("one write result");
            if let Err(err) = result {
                *state = Write::Done;
                return Poll::Ready((Err(err), buf));
            }
            let mut guard = flush.batch.take().expect("writer held while flushing");
            if buf.bytes_init() < guard.bytes.len() {
                let output = copy_into(&mut guard, buf);
                *state = Write::Done;
                return Poll::Ready(output);
            }
            let future = flush.inner.write(buf);
            *state = Write::Direct(future, guard);
        }
        let Write::Direct(future, _guard) = state else {
            panic!("`BufferedWrite` polled after completion");
        };
        // SAFETY: the direct write stays in place until assignment.
        let result = ready!(unsafe { Pin::new_unchecked(future) }.poll(cx));
        *state = Write::Done;
        Poll::Ready(result)
    }
}

#[inline]
fn copy_into<B: IoBuf>(batch: &mut Batch, buf: B) -> BufResult<usize, B> {
    let n = buf.bytes_init();
    if n != 0 {
        // SAFETY: IoBuf keeps n initialized bytes stable while held here.
        let src = unsafe { std::slice::from_raw_parts(buf.stable_ptr(), n) };
        batch.append(src);
    }
    (Ok(n), buf)
}

/// A duplex stream with independent read and write buffers. Flush before
/// waiting for a reply; reads do not flush pending output.
#[derive(Debug)]
pub struct BufStream<S>(BufReader<BufWriter<S>>);

impl<S> BufStream<S> {
    /// Buffers up to 8 KiB in each direction.
    pub fn new(stream: S) -> Self {
        Self::with_capacity(DEFAULT_CAPACITY, DEFAULT_CAPACITY, stream)
    }

    /// Sets the read and write buffer sizes separately.
    pub fn with_capacity(read: usize, write: usize, stream: S) -> Self {
        Self(BufReader::with_capacity(
            read,
            BufWriter::with_capacity(write, stream),
        ))
    }

    /// The underlying stream. Direct I/O bypasses both buffers.
    pub fn get_ref(&self) -> &S {
        self.0.get_ref().get_ref()
    }

    /// The underlying stream, with exclusive access.
    pub fn get_mut(&mut self) -> &mut S {
        self.0.get_mut().get_mut()
    }

    /// Returns the stream, discarding both unread and unflushed bytes.
    pub fn into_inner(self) -> S {
        self.0.into_inner().into_inner()
    }

    /// Unread input.
    pub fn read_buffer(&mut self) -> &[u8] {
        self.0.buffer()
    }

    /// Output not yet acknowledged by the stream.
    pub fn write_buffer(&mut self) -> &[u8] {
        self.0.get_mut().buffer()
    }

    /// Consumes up to `amount` bytes from the read buffer.
    pub fn consume(&mut self, amount: usize) {
        self.0.consume(amount);
    }

    /// Reads lines without their LF or CRLF terminators. Flush any
    /// outstanding writes before consuming the stream.
    pub fn lines(self) -> Lines<BufWriter<S>> {
        self.0.lines()
    }
}

impl<S: AsyncRead> BufStream<S> {
    /// Fills the read buffer if empty.
    #[inline]
    pub fn fill_buf(&mut self) -> impl Future<Output = io::Result<&[u8]>> {
        self.0.fill_buf()
    }

    /// Appends through `delimiter` or EOF.
    #[inline]
    pub fn read_until(
        &mut self,
        delimiter: u8,
        dst: &mut Vec<u8>,
    ) -> impl Future<Output = io::Result<usize>> {
        self.0.read_until(delimiter, dst)
    }

    /// Appends a UTF-8 line including the newline.
    #[inline]
    pub fn read_line(&mut self, dst: &mut String) -> impl Future<Output = io::Result<usize>> {
        self.0.read_line(dst)
    }

    /// Borrows a batch of complete lines, consuming the whole batch.
    #[inline]
    pub fn read_lines(&mut self) -> impl Future<Output = io::Result<Option<LineBatch<'_>>>> {
        self.0.read_lines()
    }

    /// Borrows a UTF-8 line including the newline.
    #[inline]
    pub fn read_line_ref(&mut self) -> impl Future<Output = io::Result<&str>> {
        self.0.read_line_ref()
    }
}

impl<S: AsyncWrite> BufStream<S> {
    /// Encodes one fixed-size record. See [`BufWriter::write_record`].
    #[inline]
    pub fn write_record(
        &mut self,
        len: usize,
        encode: impl FnOnce(&mut [u8]) -> io::Result<()>,
    ) -> impl Future<Output = io::Result<()>> {
        self.0.get_mut().write_record(len, encode)
    }

    /// Buffers all of a borrowed slice.
    #[inline]
    pub fn write_bytes(&mut self, bytes: &[u8]) -> impl Future<Output = io::Result<()>> {
        self.0.get_mut().write_bytes(bytes)
    }

    /// Sends all pending output to the stream.
    pub fn flush(&mut self) -> impl Future<Output = io::Result<()>> {
        self.0.get_mut().flush()
    }
}

impl<S: AsyncRead> AsyncRead for BufStream<S> {
    type Read<'a, B: IoBufMut>
        = BufferedRead<'a, BufWriter<S>, B>
    where
        Self: 'a;

    #[inline]
    fn read<B: IoBufMut>(&self, buf: B) -> Self::Read<'_, B> {
        self.0.read(buf)
    }
}

impl<S: AsyncWrite> AsyncWrite for BufStream<S> {
    type Write<'a, B: IoBuf>
        = BufferedWrite<'a, S, B>
    where
        Self: 'a;

    #[inline]
    fn write<B: IoBuf>(&self, buf: B) -> Self::Write<'_, B> {
        self.0.write(buf)
    }
}
