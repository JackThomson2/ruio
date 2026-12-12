//! One read-ahead window for both borrowed and owned reads.

use std::cell::{RefCell, RefMut};
use std::fmt;
use std::io;
use std::mem;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use memchr::memchr;

use super::{AsyncRead, AsyncWrite, DEFAULT_CAPACITY};
use crate::buf::{BufResult, IoBuf, IoBufMut};

/// Reads ahead on small reads. A read at least as large as the window
/// goes straight to the source if there are no buffered bytes.
///
/// Use [`fill_buf`](Self::fill_buf) and [`consume`](Self::consume) to
/// parse without copying. Like other owned reads, a pending read can lose
/// data if cancelled after submission. Overlapping reads fail with
/// [`AlreadyExists`](io::ErrorKind::AlreadyExists). Writes pass through.
#[derive(Debug)]
pub struct BufReader<R> {
    inner: R,
    capacity: usize,
    // Owned reads have only &self. Borrowed reads use get_mut, with
    // neither a dynamic borrow nor a guard on the parsing path.
    window: RefCell<Window>,
    spill: Vec<u8>,
}

#[derive(Debug, Default)]
struct Window {
    bytes: Vec<u8>,
    pos: usize,
    ascii: Option<bool>,
}

impl Window {
    #[inline]
    fn unread(&self) -> &[u8] {
        &self.bytes[self.pos..]
    }

    // While a refill owns the allocation the window is empty. If the
    // refill is dropped, the next one allocates a replacement.
    fn take(&mut self, capacity: usize) -> Vec<u8> {
        self.pos = 0;
        self.ascii = None;
        let mut bytes = mem::take(&mut self.bytes);
        bytes.clear();
        bytes.reserve_exact(capacity);
        bytes
    }

    fn restore(&mut self, (result, mut bytes): BufResult<usize, Vec<u8>>) -> io::Result<()> {
        bytes.truncate(result.as_ref().copied().unwrap_or(0));
        self.bytes = bytes;
        result.map(|_| ())
    }

    #[inline]
    fn copy_to<B: IoBufMut>(&mut self, mut dst: B) -> BufResult<usize, B> {
        let src = self.unread();
        let n = src.len().min(dst.bytes_total());
        if n != 0 {
            // SAFETY: dst owns writable space for n bytes, distinct from
            // the private window, whose first n unread bytes are initialized.
            unsafe {
                dst.stable_mut_ptr()
                    .copy_from_nonoverlapping(src.as_ptr(), n)
            };
            // SAFETY: the copy initialized those n bytes.
            unsafe { dst.set_init(n) };
            self.pos += n;
        }
        (Ok(n), dst)
    }

    // None means we must save the prefix before refilling. An empty
    // window just after a refill is EOF, represented by the empty line.
    #[inline]
    fn line_len(&self) -> Option<usize> {
        if self.unread().is_empty() {
            Some(0)
        } else {
            memchr(b'\n', self.unread()).map(|i| i + 1)
        }
    }

    #[inline]
    fn take_text(&mut self, len: usize) -> io::Result<&str> {
        let start = self.pos;
        self.pos += len;
        let line = &self.bytes[start..self.pos];
        if *self.ascii.get_or_insert_with(|| ascii(&self.bytes)) {
            // SAFETY: the entire window is ASCII and immutable until
            // take resets the flag before refill.
            return Ok(unsafe { str::from_utf8_unchecked(line) });
        }
        utf8(line)
    }

    async fn finish_line<R: AsyncRead>(
        &mut self,
        inner: &R,
        capacity: usize,
        dst: &mut Vec<u8>,
    ) -> io::Result<()> {
        dst.extend_from_slice(self.unread());
        self.pos = self.bytes.len();
        self.append_until(inner, capacity, b'\n', dst).await
    }

    #[inline]
    async fn ensure_data<R: AsyncRead>(&mut self, inner: &R, capacity: usize) -> io::Result<()> {
        if self.unread().is_empty() {
            let bytes = self.take(capacity);
            self.restore(inner.read(bytes).await)?;
        }
        Ok(())
    }

    #[inline]
    async fn append_until<R: AsyncRead>(
        &mut self,
        inner: &R,
        capacity: usize,
        delimiter: u8,
        dst: &mut Vec<u8>,
    ) -> io::Result<()> {
        loop {
            self.ensure_data(inner, capacity).await?;
            let bytes = self.unread();
            if let Some(i) = memchr(delimiter, bytes) {
                dst.extend_from_slice(&bytes[..=i]);
                self.pos += i + 1;
                return Ok(());
            }
            if bytes.is_empty() {
                return Ok(());
            }
            dst.extend_from_slice(bytes);
            self.pos = self.bytes.len();
        }
    }
}

impl<R> BufReader<R> {
    /// Reads ahead 8 KiB at a time.
    pub fn new(inner: R) -> Self {
        Self::with_capacity(DEFAULT_CAPACITY, inner)
    }

    /// Reads ahead `capacity` bytes at a time (at least one).
    pub fn with_capacity(capacity: usize, inner: R) -> Self {
        Self {
            inner,
            capacity: capacity.max(1),
            window: RefCell::default(),
            spill: Vec::new(),
        }
    }

    /// Size of the read-ahead window in bytes.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// The source. Reading it directly skips any unread bytes.
    pub fn get_ref(&self) -> &R {
        &self.inner
    }

    /// The source, with exclusive access.
    pub fn get_mut(&mut self) -> &mut R {
        &mut self.inner
    }

    /// Returns the source, discarding any unread bytes in the window.
    pub fn into_inner(self) -> R {
        self.inner
    }

    /// Bytes available now, without reading.
    #[inline]
    pub fn buffer(&mut self) -> &[u8] {
        self.window.get_mut().unread()
    }

    /// Discards up to `amount` bytes from the current window.
    #[inline]
    pub fn consume(&mut self, amount: usize) {
        let window = self.window.get_mut();
        window.pos += amount.min(window.unread().len());
    }

    /// Reads lines without their LF or CRLF terminators.
    pub fn lines(self) -> Lines<R> {
        Lines {
            reader: self,
            partial: Vec::new(),
        }
    }
}

impl<R: AsyncRead> BufReader<R> {
    /// Returns the current window, reading only when empty. An empty
    /// slice means EOF. Call [`consume`](Self::consume) to advance.
    #[inline]
    pub async fn fill_buf(&mut self) -> io::Result<&[u8]> {
        let window = self.window.get_mut();
        window.ensure_data(&self.inner, self.capacity).await?;
        Ok(window.unread())
    }

    /// Appends bytes through `delimiter` (inclusive) or EOF, returning
    /// the number appended. On error or cancellation bytes already
    /// consumed from the window remain in `dst`.
    #[inline]
    pub async fn read_until(&mut self, delimiter: u8, dst: &mut Vec<u8>) -> io::Result<usize> {
        let start = dst.len();
        self.window
            .get_mut()
            .append_until(&self.inner, self.capacity, delimiter, dst)
            .await?;
        Ok(dst.len() - start)
    }

    /// Borrows one or more complete lines, including their terminators.
    /// Returns `None` at EOF. A final unterminated line is included.
    ///
    /// The entire batch is consumed even if iteration stops early. The
    /// iterator never waits for more input. Only a line that crosses a
    /// window needs scratch space. As with [`read_line_ref`](Self::read_line_ref),
    /// cancellation can discard a partial line.
    #[inline]
    pub async fn read_lines(&mut self) -> io::Result<Option<LineBatch<'_>>> {
        let window = self.window.get_mut();
        window.ensure_data(&self.inner, self.capacity).await?;
        let bytes = window.unread();
        if bytes.is_empty() {
            return Ok(None);
        }
        if let Some(end) = memchr::memrchr(b'\n', bytes) {
            let n = end + 1;
            window.pos += n;
            return Ok(Some(LineBatch::new(
                &window.bytes[window.pos - n..window.pos],
            )));
        }
        self.spill.clear();
        window
            .finish_line(&self.inner, self.capacity, &mut self.spill)
            .await?;
        Ok(Some(LineBatch::new(&self.spill)))
    }

    /// Borrows a UTF-8 line, including its newline if present, or `""`
    /// at EOF. Only lines spanning windows need a copy. Invalid UTF-8
    /// consumes the line and returns `InvalidData`. On error or
    /// cancellation a partial line may be lost; use [`Lines`] to retain it.
    #[inline]
    pub async fn read_line_ref(&mut self) -> io::Result<&str> {
        let window = self.window.get_mut();
        window.ensure_data(&self.inner, self.capacity).await?;
        if let Some(n) = window.line_len() {
            return window.take_text(n);
        }
        self.spill.clear();
        window
            .finish_line(&self.inner, self.capacity, &mut self.spill)
            .await?;
        utf8(&self.spill)
    }

    /// Appends a UTF-8 line, including the newline, returning how many
    /// bytes were appended (0 at EOF). On error `dst` is unchanged.
    /// Cancellation has the same effect as for [`read_line_ref`](Self::read_line_ref).
    #[inline]
    pub async fn read_line(&mut self, dst: &mut String) -> io::Result<usize> {
        let window = self.window.get_mut();
        window.ensure_data(&self.inner, self.capacity).await?;
        if let Some(n) = window.line_len() {
            dst.push_str(window.take_text(n)?);
            return Ok(n);
        }

        // The window ends inside the record, possibly in the middle of
        // a code point. Accumulate directly in the caller's allocation.
        let mut append = Append::new(dst);
        window
            .finish_line(&self.inner, self.capacity, &mut append.bytes)
            .await?;
        append.commit()
    }
}

// Keep an incomplete suffix out of the String even if the future is
// forgotten. Drop rolls back to the last valid prefix on cancellation,
// a read error, or invalid UTF-8.
struct Append<'a> {
    dst: &'a mut String,
    bytes: Vec<u8>,
    valid: usize,
}

impl<'a> Append<'a> {
    fn new(dst: &'a mut String) -> Self {
        let bytes = mem::take(dst).into_bytes();
        Self {
            dst,
            valid: bytes.len(),
            bytes,
        }
    }

    fn commit(mut self) -> io::Result<usize> {
        let n = utf8(&self.bytes[self.valid..])?.len();
        self.valid += n;
        Ok(n)
    }
}

impl Drop for Append<'_> {
    fn drop(&mut self) {
        self.bytes.truncate(self.valid);
        // SAFETY: only appended bytes can be invalid and commit advances
        // valid only after checking the entire suffix.
        *self.dst = unsafe { String::from_utf8_unchecked(mem::take(&mut self.bytes)) };
    }
}

// Fold blocks without a branch per word, then check the high bits once.
#[inline]
fn ascii(bytes: &[u8]) -> bool {
    let (blocks, tail) = bytes.as_chunks::<16>();
    let bits = blocks
        .iter()
        .fold(0u128, |bits, block| bits | u128::from_ne_bytes(*block));
    bits & u128::from_ne_bytes([0x80; 16]) == 0 && tail.is_ascii()
}

#[inline]
fn utf8(bytes: &[u8]) -> io::Result<&str> {
    str::from_utf8(bytes).map_err(|_| io::ErrorKind::InvalidData.into())
}

/// Complete records borrowed from [`BufReader::read_lines`].
/// Lines include the newline if present. Invalid UTF-8 gives `InvalidData`
/// for just that line; iteration can continue with the next one.
#[derive(Debug)]
pub struct LineBatch<'a> {
    rest: &'a [u8],
}

impl<'a> LineBatch<'a> {
    fn new(rest: &'a [u8]) -> Self {
        Self { rest }
    }
}

impl<'a> Iterator for LineBatch<'a> {
    type Item = io::Result<&'a str>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.rest.is_empty() {
            return None;
        }
        if let Some((n, line)) = first_line(self.rest) {
            self.rest = &self.rest[n..];
            Some(line)
        } else {
            Some(utf8(mem::take(&mut self.rest)))
        }
    }
}

#[cfg(all(
    target_arch = "aarch64",
    target_feature = "neon",
    target_endian = "little"
))]
#[inline]
#[target_feature(enable = "neon")]
fn scan_short(bytes: &[u8]) -> Option<(usize, bool)> {
    use std::arch::aarch64::*;
    // Fuse the scans for short lines. For long lines memchr's
    // unrolled search and a separate reduction win.
    let mut high = vdupq_n_u8(0);
    for (i, block) in bytes.as_chunks::<16>().0.iter().take(16).enumerate() {
        // SAFETY: block is exactly 16 readable bytes; the load accepts
        // unaligned input and NEON is enabled at compile time.
        let v = unsafe { vld1q_u8(block.as_ptr()) };
        high = vorrq_u8(high, v);
        let eq = vceqq_u8(v, vdupq_n_u8(b'\n'));
        // Pack adjacent comparison bytes into a pair of nibbles.
        // On little endian, byte zero occupies the lowest nibble.
        let pairs = vshrn_n_u16::<4>(vreinterpretq_u16_u8(eq));
        let mask = vget_lane_u64::<0>(vreinterpret_u64_u8(pairs));
        if mask != 0 {
            let len = 16 * i + mask.trailing_zeros() as usize / 4 + 1;
            return Some((len, vmaxvq_u8(high) < 128));
        }
    }
    None
}

// Find the first LF and prove whether its entire prefix is ASCII.
// A false negative (a high byte after LF in the same block) merely
// sends the line through the ordinary UTF-8 check.
#[inline]
fn scan(bytes: &[u8]) -> Option<(usize, bool)> {
    #[cfg(all(
        target_arch = "aarch64",
        target_feature = "neon",
        target_endian = "little"
    ))]
    // SAFETY: NEON is enabled at compile time.
    if let Some(found) = unsafe { scan_short(bytes) } {
        return Some(found);
    }
    let n = memchr(b'\n', bytes)? + 1;
    Some((n, ascii(&bytes[..n])))
}

#[inline]
fn first_line(bytes: &[u8]) -> Option<(usize, io::Result<&str>)> {
    let (n, is_ascii) = scan(bytes)?;
    let line = &bytes[..n];
    let text = if is_ascii {
        // SAFETY: scan checked every byte of the prefix, including LF.
        Ok(unsafe { str::from_utf8_unchecked(line) })
    } else {
        utf8(line)
    };
    Some((n, text))
}

/// UTF-8 lines from [`BufReader::lines`].
#[derive(Debug)]
pub struct Lines<R> {
    reader: BufReader<R>,
    partial: Vec<u8>,
}

impl<R: AsyncRead> Lines<R> {
    /// Returns the next line, omitting LF or CRLF, or `None` at EOF.
    /// A prefix already consumed from the window survives cancellation
    /// or an I/O error. Invalid UTF-8 consumes just the offending line.
    pub async fn next_line(&mut self) -> io::Result<Option<String>> {
        self.reader.read_until(b'\n', &mut self.partial).await?;
        let mut bytes = mem::take(&mut self.partial);
        if bytes.is_empty() {
            return Ok(None);
        }
        if bytes.last() == Some(&b'\n') {
            bytes.pop();
            if bytes.last() == Some(&b'\r') {
                bytes.pop();
            }
        }
        String::from_utf8(bytes)
            .map(Some)
            .map_err(|_| io::ErrorKind::InvalidData.into())
    }
}

impl<R: AsyncRead> AsyncRead for BufReader<R> {
    type Read<'a, B: IoBufMut>
        = BufferedRead<'a, R, B>
    where
        Self: 'a;

    #[inline]
    fn read<B: IoBufMut>(&self, buf: B) -> Self::Read<'_, B> {
        BufferedRead(Read::Start(self, buf))
    }
}

impl<R: AsyncWrite> AsyncWrite for BufReader<R> {
    type Write<'a, B: IoBuf>
        = R::Write<'a, B>
    where
        Self: 'a;

    #[inline]
    fn write<B: IoBuf>(&self, buf: B) -> Self::Write<'_, B> {
        self.inner.write(buf)
    }
}

/// An owned read through a [`BufReader`].
#[must_use = "a read does nothing until polled"]
pub struct BufferedRead<'a, R: AsyncRead, B: IoBufMut>(Read<'a, R, B>);

enum Read<'a, R: AsyncRead, B: IoBufMut> {
    Start(&'a BufReader<R>, B),
    Direct(R::Read<'a, B>, RefMut<'a, Window>),
    Refill(R::Read<'a, Vec<u8>>, RefMut<'a, Window>, Option<B>),
    Done,
}

impl<R: AsyncRead, B: IoBufMut> fmt::Debug for BufferedRead<'_, R, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BufferedRead").finish_non_exhaustive()
    }
}

impl<R: AsyncRead, B: IoBufMut> Future for BufferedRead<'_, R, B> {
    type Output = BufResult<usize, B>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: only the two inner futures are pinned. We replace their
        // variants by assignment (dropping in place), never by moving them.
        let state = &mut unsafe { self.get_unchecked_mut() }.0;
        if matches!(state, Read::Start(..)) {
            let Read::Start(reader, buf) = mem::replace(state, Read::Done) else {
                unreachable!()
            };
            let Ok(mut window) = reader.window.try_borrow_mut() else {
                return Poll::Ready((Err(io::ErrorKind::AlreadyExists.into()), buf));
            };
            if !window.unread().is_empty() || buf.bytes_total() == 0 {
                return Poll::Ready(window.copy_to(buf));
            }
            *state = if buf.bytes_total() >= reader.capacity {
                Read::Direct(reader.inner.read(buf), window)
            } else {
                let bytes = window.take(reader.capacity);
                Read::Refill(reader.inner.read(bytes), window, Some(buf))
            };
        }
        let output = match state {
            Read::Direct(future, _guard) => {
                // SAFETY: the future stays in place as above.
                ready!(unsafe { Pin::new_unchecked(future) }.poll(cx))
            }
            Read::Refill(future, window, dst) => {
                // SAFETY: as above.
                let result = ready!(unsafe { Pin::new_unchecked(future) }.poll(cx));
                let restored = window.restore(result);
                let dst = dst.take().expect("one read result");
                match restored {
                    Ok(()) => window.copy_to(dst),
                    Err(err) => (Err(err), dst),
                }
            }
            _ => panic!("`BufferedRead` polled after completion"),
        };
        *state = Read::Done;
        Poll::Ready(output)
    }
}
