use std::io;
use std::ops::Range;

use ruio_sys as sys;

use crate::buf::{BufResult, FixedBuf, IoBuf, IoBufMut, IoBufs};
use crate::ops::CURRENT_POSITION;
use crate::{Completion, Fd, Operation, Probe};

#[derive(Debug)]
struct Vectors {
    entries: Vec<libc::iovec>,
    bytes: usize,
}

impl Vectors {
    fn new(count: usize) -> io::Result<Self> {
        if count > libc::UIO_MAXIOV as usize {
            return Err(invalid("too many file I/O vectors"));
        }
        Ok(Self {
            entries: Vec::with_capacity(count),
            bytes: 0,
        })
    }

    fn push(&mut self, ptr: *mut u8, len: usize) -> io::Result<()> {
        self.bytes = self
            .bytes
            .checked_add(len)
            .filter(|&bytes| bytes <= i32::MAX as usize)
            .ok_or_else(|| invalid("file I/O vectors exceed the signed CQE byte count"))?;
        self.entries.push(libc::iovec {
            iov_base: ptr.cast(),
            iov_len: len,
        });
        Ok(())
    }

    fn check_disjoint(&self) -> io::Result<()> {
        // Keep the submission order, which is also the order of completion.
        let mut ranges = self
            .entries
            .iter()
            .filter(|entry| entry.iov_len != 0)
            .map(|entry| {
                let start = entry.iov_base.addr();
                let end = start
                    .checked_add(entry.iov_len)
                    .ok_or_else(|| invalid("file I/O vector address overflows"))?;
                Ok((start, end))
            })
            .collect::<io::Result<Vec<_>>>()?;
        ranges.sort_unstable();
        if ranges.windows(2).any(|pair| pair[0].1 > pair[1].0) {
            return Err(invalid("file read vectors overlap"));
        }
        Ok(())
    }

    fn result(&self, completion: Completion) -> io::Result<usize> {
        let bytes = completion.result()? as usize;
        if bytes > self.bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "vectored completion exceeds the submitted byte count",
            ));
        }
        Ok(bytes)
    }

    fn filled(&self, mut bytes: usize) -> impl Iterator<Item = (&libc::iovec, usize)> {
        self.entries.iter().map_while(move |entry| {
            if bytes == 0 {
                return None;
            }
            let filled = bytes.min(entry.iov_len);
            bytes -= filled;
            Some((entry, filled))
        })
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[derive(Debug)]
struct Vectored<B> {
    fd: Fd,
    buf: B,
    vectors: Vectors,
    offset: u64,
    polled: bool,
}

impl<B> Vectored<B> {
    fn new(
        fd: impl Into<Fd>,
        buf: B,
        vectors: io::Result<Vectors>,
        offset: u64,
    ) -> Result<Self, (io::Error, B)> {
        match vectors {
            Ok(vectors) => Ok(Self {
                fd: fd.into(),
                buf,
                vectors,
                offset,
                polled: false,
            }),
            Err(err) => Err((err, buf)),
        }
    }

    fn prepare(&self, sqe: &mut sys::io_uring_sqe, opcode: u8) {
        sqe.opcode = opcode;
        self.fd.apply(sqe);
        sqe.off = self.offset;
        sqe.addr = self.vectors.entries.as_ptr().expose_provenance() as u64;
        sqe.len = self.vectors.entries.len() as u32;
    }

    fn complete_write(self, completion: Completion) -> BufResult<usize, B> {
        (self.vectors.result(completion), self.buf)
    }
}

/// Scatters one read across owned buffers, like `readv(2)`.
///
/// In order, each buffer is filled from its start up to its capacity. The
/// completion initializes only the prefix read into each buffer, without
/// shrinking existing data; the vector comes back even on error.
#[derive(Debug)]
pub struct ReadV<B>(Vectored<Vec<B>>);

impl<B: IoBufMut> ReadV<B> {
    /// Reads at the file position, advancing it.
    ///
    /// # Errors
    ///
    /// As for [`Self::at`].
    pub fn new(fd: impl Into<Fd>, bufs: Vec<B>) -> Result<Self, (io::Error, Vec<B>)> {
        Self::at(fd, bufs, CURRENT_POSITION)
    }

    /// Reads at `offset`, leaving the file position alone.
    ///
    /// # Errors
    ///
    /// `InvalidInput` if the writable regions overlap, there are more than
    /// `UIO_MAXIOV` buffers, or their total capacity exceeds `i32::MAX`.
    pub fn at(
        fd: impl Into<Fd>,
        mut bufs: Vec<B>,
        offset: u64,
    ) -> Result<Self, (io::Error, Vec<B>)> {
        let vectors = (|| {
            let mut vectors = Vectors::new(bufs.len())?;
            for buf in &mut bufs {
                let ptr = buf.stable_mut_ptr();
                vectors.push(ptr, buf.bytes_total())?;
            }
            vectors.check_disjoint()?;
            Ok(vectors)
        })();
        Vectored::new(fd, bufs, vectors, offset).map(Self)
    }

    /// Runs on the driver's polled ring; see [`Read::polled`](crate::ops::Read::polled).
    pub fn polled(mut self, polled: bool) -> Self {
        self.0.polled = polled;
        self
    }
}

// SAFETY: the operation owns both the iovec array and the buffers. The
// array never reallocates and each disjoint region stays writable and in
// place as `IoBufMut` promises. READV posts one completion.
unsafe impl<B: IoBufMut> Operation for ReadV<B> {
    type Output = BufResult<usize, Vec<B>>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        self.0.prepare(sqe, sys::IORING_OP_READV);
    }

    fn complete(self, completion: Completion) -> Self::Output {
        let Vectored {
            buf: mut bufs,
            vectors,
            ..
        } = self.0;
        let result = vectors.result(completion);
        if let Ok(bytes) = result {
            for (buf, (_, filled)) in bufs.iter_mut().zip(vectors.filled(bytes)) {
                if filled != 0 {
                    // SAFETY: the kernel filled this prefix in iovec order,
                    // and it is within the buffer's submitted capacity.
                    unsafe { buf.set_init(filled) };
                }
            }
        }
        (result, bufs)
    }

    fn polled(&self) -> bool {
        self.0.polled
    }
}

/// Gathers the initialized bytes of owned buffers into one write, like
/// `writev(2)`. The buffers come back with the result.
#[derive(Debug)]
pub struct WriteV<B>(Vectored<B>);

impl<B: IoBufs> WriteV<B> {
    /// Writes at the file position, advancing it.
    ///
    /// # Errors
    ///
    /// As for [`Self::at`].
    pub fn new(fd: impl Into<Fd>, bufs: B) -> Result<Self, (io::Error, B)> {
        Self::at(fd, bufs, CURRENT_POSITION)
    }

    /// Writes at `offset`, leaving the file position alone.
    ///
    /// # Errors
    ///
    /// `InvalidInput` if there are more than `UIO_MAXIOV` buffers or their
    /// total initialized length exceeds `i32::MAX`.
    pub fn at(fd: impl Into<Fd>, bufs: B, offset: u64) -> Result<Self, (io::Error, B)> {
        let vectors = (|| {
            let count = bufs.buf_count();
            let mut vectors = Vectors::new(count)?;
            for index in 0..count {
                let (ptr, len) = bufs.buf(index);
                vectors.push(ptr.cast_mut(), len)?;
            }
            Ok(vectors)
        })();
        Vectored::new(fd, bufs, vectors, offset).map(Self)
    }

    /// Runs on the driver's polled ring; see [`Read::polled`](crate::ops::Read::polled).
    pub fn polled(mut self, polled: bool) -> Self {
        self.0.polled = polled;
        self
    }
}

// SAFETY: the operation owns the stable iovec array and `IoBufs` keeps
// each referenced region in place and unchanged. WRITEV posts one completion.
unsafe impl<B: IoBufs> Operation for WriteV<B> {
    type Output = BufResult<usize, B>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        self.0.prepare(sqe, sys::IORING_OP_WRITEV);
    }

    fn complete(self, completion: Completion) -> Self::Output {
        self.0.complete_write(completion)
    }

    fn polled(&self) -> bool {
        self.0.polled
    }
}

fn fixed_vectors(
    base: *mut u8,
    limit: usize,
    ranges: &[Range<usize>],
    opcode: u8,
) -> io::Result<Vectors> {
    let mut vectors = Vectors::new(ranges.len())?;
    if ranges.is_empty() {
        return Err(invalid("fixed vectored I/O needs at least one range"));
    }
    for range in ranges {
        if range.is_empty() || range.end > limit {
            return Err(invalid(
                "empty, reversed or out-of-bounds fixed buffer range",
            ));
        }
        vectors.push(base.wrapping_add(range.start), range.len())?;
    }
    // Unlike READV/WRITEV, the fixed opcodes reject rather than truncate a
    // transfer above MAX_RW_COUNT, which Linux rounds down to a page.
    // SAFETY: querying the page size does not take any pointers.
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if page_size <= 0 {
        return Err(io::Error::last_os_error());
    }
    let page_size = page_size as usize;
    let max = (i32::MAX as usize / page_size) * page_size;
    if vectors.bytes > max {
        return Err(invalid(
            "fixed file I/O vectors exceed Linux's MAX_RW_COUNT",
        ));
    }
    if opcode == sys::IORING_OP_READV_FIXED {
        vectors.check_disjoint()?;
    }
    if !Probe::current()?.supports_opcode(opcode) {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "the kernel does not support this fixed vectored I/O operation",
        ));
    }
    Ok(vectors)
}

/// Scatters one read into subranges of **one** registered buffer, using
/// `IORING_OP_READV_FIXED` when the kernel supports it.
///
/// A successful read extends the buffer length to cover the furthest byte
/// read, without shrinking it. Any gaps keep their previous contents:
/// [`FixedBuf`]'s entire allocation is already initialized. The buffer
/// comes back with the result, with its length unchanged on error.
#[derive(Debug)]
pub struct ReadVFixed(Vectored<FixedBuf>);

impl ReadVFixed {
    /// Reads at the file position, advancing it.
    ///
    /// # Errors
    ///
    /// As for [`Self::at`].
    pub fn new(
        fd: impl Into<Fd>,
        buf: FixedBuf,
        ranges: &[Range<usize>],
    ) -> Result<Self, (io::Error, FixedBuf)> {
        Self::at(fd, buf, ranges, CURRENT_POSITION)
    }

    /// Reads into `ranges` in their given order, starting at file `offset`.
    /// The buffer must belong to the submitting driver's registered set.
    ///
    /// # Errors
    ///
    /// `InvalidInput` for an empty list, empty or overlapping ranges,
    /// ranges outside the buffer's capacity, more than `UIO_MAXIOV` ranges,
    /// or more than Linux's page-rounded `MAX_RW_COUNT` bytes (`i32::MAX`
    /// rounded down to a page). `Unsupported` if the opcode is not
    /// available, or any error from detecting kernel support.
    pub fn at(
        fd: impl Into<Fd>,
        mut buf: FixedBuf,
        ranges: &[Range<usize>],
        offset: u64,
    ) -> Result<Self, (io::Error, FixedBuf)> {
        let capacity = buf.capacity();
        let vectors = fixed_vectors(
            buf.stable_mut_ptr(),
            capacity,
            ranges,
            sys::IORING_OP_READV_FIXED,
        );
        Vectored::new(fd, buf, vectors, offset).map(Self)
    }

    /// Runs on the driver's polled ring; see [`ReadFixed::polled`](crate::ops::ReadFixed::polled).
    pub fn polled(mut self, polled: bool) -> Self {
        self.0.polled = polled;
        self
    }
}

// SAFETY: the operation owns the stable iovec array and its one fixed buffer,
// which retains the mapping. The checked ranges are disjoint and inside the
// buffer. READV_FIXED posts one completion.
unsafe impl Operation for ReadVFixed {
    type Output = BufResult<usize, FixedBuf>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        self.0.prepare(sqe, sys::IORING_OP_READV_FIXED);
        sqe.buf_index = self.0.buf.index();
    }

    fn complete(self, completion: Completion) -> Self::Output {
        let Vectored {
            mut buf, vectors, ..
        } = self.0;
        let result = vectors.result(completion);
        if let Ok(bytes) = result {
            let base = buf.stable_ptr().addr();
            let end = vectors
                .filled(bytes)
                .map(|(entry, filled)| entry.iov_base.addr() - base + filled)
                .max()
                .unwrap_or(0);
            buf.set_len(buf.len().max(end));
        }
        (result, buf)
    }

    fn polled(&self) -> bool {
        self.0.polled
    }
}

/// Gathers subranges of **one** registered buffer into one write, using
/// `IORING_OP_WRITEV_FIXED` when the kernel supports it. The buffer comes
/// back with the result.
#[derive(Debug)]
pub struct WriteVFixed(Vectored<FixedBuf>);

impl WriteVFixed {
    /// Writes at the file position, advancing it.
    ///
    /// # Errors
    ///
    /// As for [`Self::at`].
    pub fn new(
        fd: impl Into<Fd>,
        buf: FixedBuf,
        ranges: &[Range<usize>],
    ) -> Result<Self, (io::Error, FixedBuf)> {
        Self::at(fd, buf, ranges, CURRENT_POSITION)
    }

    /// Writes `ranges` in their given order, starting at file `offset`.
    /// The buffer must belong to the submitting driver's registered set.
    ///
    /// # Errors
    ///
    /// `InvalidInput` for an empty list, empty ranges, ranges outside the
    /// buffer's initialized length, more than `UIO_MAXIOV` ranges, or more
    /// than Linux's page-rounded `MAX_RW_COUNT` bytes; see [`ReadVFixed::at`].
    /// `Unsupported` if the opcode is not available, or any error from
    /// detecting kernel support.
    pub fn at(
        fd: impl Into<Fd>,
        buf: FixedBuf,
        ranges: &[Range<usize>],
        offset: u64,
    ) -> Result<Self, (io::Error, FixedBuf)> {
        let vectors = fixed_vectors(
            buf.stable_ptr().cast_mut(),
            buf.len(),
            ranges,
            sys::IORING_OP_WRITEV_FIXED,
        );
        Vectored::new(fd, buf, vectors, offset).map(Self)
    }

    /// Runs on the driver's polled ring; see [`ReadFixed::polled`](crate::ops::ReadFixed::polled).
    pub fn polled(mut self, polled: bool) -> Self {
        self.0.polled = polled;
        self
    }
}

// SAFETY: the operation owns the stable iovec array and the fixed buffer,
// which retains the mapping. Every range is inside its initialized prefix.
// WRITEV_FIXED posts one completion.
unsafe impl Operation for WriteVFixed {
    type Output = BufResult<usize, FixedBuf>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        self.0.prepare(sqe, sys::IORING_OP_WRITEV_FIXED);
        sqe.buf_index = self.0.buf.index();
    }

    fn complete(self, completion: Completion) -> Self::Output {
        self.0.complete_write(completion)
    }

    fn polled(&self) -> bool {
        self.0.polled
    }
}
