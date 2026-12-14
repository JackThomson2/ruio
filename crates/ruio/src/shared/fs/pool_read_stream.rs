//! Pooled reads at the descriptor's shared position.

use std::collections::VecDeque;
use std::fmt;
use std::fs;
use std::future::poll_fn;
use std::io::{self, IoSliceMut, Read};
use std::mem::{self, MaybeUninit};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker, ready};

use ruio_buf::pool::Claim;
use ruio_executor::blocking::BlockingHandle;

use super::File;
use crate::buf::{BufLease, BufPool};

/// The most buffers one read fills ahead of the items taken.
const AHEAD_BUFFERS: usize = 4;

/// The most bytes one read takes ahead of the items taken, which bounds
/// what a stream of large buffers holds beside its pool.
const AHEAD_BYTES: usize = 1 << 20;

/// Fixed-capacity inline list of up to [`AHEAD_BUFFERS`] staging buffers,
/// avoiding heap allocations when handing buffers to and from blocking workers.
#[derive(Default)]
struct StagingBufs {
    bufs: [Option<Box<[u8]>>; AHEAD_BUFFERS],
    len: usize,
}

impl StagingBufs {
    fn push(&mut self, buf: Box<[u8]>) {
        debug_assert!(self.len < AHEAD_BUFFERS);
        self.bufs[self.len] = Some(buf);
        self.len += 1;
    }

    fn fill_to(&mut self, count: usize, size: usize) {
        while self.len < count {
            self.push(vec![0; size].into_boxed_slice());
        }
    }
}

impl File {
    /// Reads from the file's shared position into buffers of `pool`; see
    /// [`ReadStream`].
    ///
    /// Each read advances the descriptor's cursor on the worker, by up to
    /// four buffers ahead of the items yielded. Do not overlap the stream
    /// with other operations at the cursor. Before switching from buffered
    /// poll reads, finish pending operations and seek to the reader's
    /// logical position.
    pub fn read_stream(&self, pool: &BufPool) -> ReadStream<'_> {
        ReadStream {
            file: self,
            claim: Claim::new(pool),
            size: pool.buffer_size(),
            ahead: VecDeque::with_capacity(AHEAD_BUFFERS),
            spare: StagingBufs::default(),
            state: State::Idle,
        }
    }
}

/// The file's data in buffers of a [`BufPool`], made by [`File::read_stream`].
///
/// The stream reads ahead: one read on the blocking pool fills up to four
/// buffers, at most 1 MiB, with one system call, and the stream yields
/// what it read one buffer per item, each once the pool has a buffer for
/// it, starting the next read as it yields the last it holds. The stream
/// ends at EOF or after yielding an error. Dropping a pending
/// [`next`](Self::next) wait preserves the read and its data for the next
/// wait.
///
/// The worker fills staging allocations of the stream's own, which it holds
/// beside the pool. As an item is yielded, its allocation swaps with the
/// lease's, without copying the payload, and the lease's old storage is
/// read into next. Dropping the stream drops what it read ahead. A
/// submitted read keeps the file open and may still advance the cursor,
/// but touches only the stream's staging allocations.
pub struct ReadStream<'a> {
    file: &'a File,
    claim: Claim,
    /// The pool's buffer size, which every staging allocation has.
    size: usize,
    /// What the last read took and the stream has not yielded, oldest first.
    ahead: VecDeque<Chunk>,
    /// Staging allocations for the next read.
    spare: StagingBufs,
    state: State,
}

/// Where the stream's reading is. A read runs only while nothing is read
/// ahead, so that the stream yields its data in the order it was read.
enum State {
    Idle,
    Reading(BlockingHandle<io::Result<Batch>>),
    /// At EOF, or past an error the stream has yielded.
    Ended,
}

/// A staging allocation and the length of the data at its start.
struct Chunk {
    data: Box<[u8]>,
    len: usize,
}

/// The staging allocations of one read, in order, and the bytes read into
/// them.
struct Batch {
    bufs: StagingBufs,
    read: usize,
}

impl fmt::Debug for ReadStream<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadStream")
            .field("ended", &self.is_ended())
            .finish_non_exhaustive()
    }
}

impl ReadStream<'_> {
    /// The next data, or `None` at EOF or once an error has been yielded.
    pub fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<io::Result<BufLease>>> {
        if self.ahead.is_empty() {
            if let State::Idle = self.state {
                self.start_read();
            }
            if let Err(err) = ready!(self.poll_read(cx)) {
                return Poll::Ready(Some(Err(err)));
            }
            if self.ahead.is_empty() {
                return Poll::Ready(None);
            }
        }
        let lease = ready!(self.claim.poll_take(cx));
        let item = self.yield_chunk(lease);
        if self.ahead.is_empty() && matches!(self.state, State::Idle) {
            self.start_read();
        }
        Poll::Ready(item)
    }

    /// The next data; see [`poll_next`](Self::poll_next).
    pub async fn next(&mut self) -> Option<io::Result<BufLease>> {
        poll_fn(|cx| self.poll_next(cx)).await
    }

    /// The next data if it can be taken immediately, or `None`, without
    /// starting a read or changing the waker of a pending wait.
    pub fn next_ready(&mut self) -> Option<io::Result<BufLease>> {
        if self.ahead.is_empty() {
            if !matches!(&self.state, State::Reading(job) if job.is_finished()) {
                return None;
            }
            // Once complete, polling the handle does not register a waker.
            let read = self.poll_read(&mut Context::from_waker(Waker::noop()));
            if let Poll::Ready(Err(err)) = read {
                return Some(Err(err));
            }
            if self.ahead.is_empty() {
                return None;
            }
        }
        let lease = self.claim.take()?;
        self.yield_chunk(lease)
    }

    /// Whether the stream has observed EOF or yielded an error.
    pub fn is_ended(&self) -> bool {
        matches!(self.state, State::Ended)
    }

    /// Starts reading into the staging allocations, as many as one read
    /// fills, made the first time.
    fn start_read(&mut self) {
        let size = self.size;
        let mut bufs = mem::take(&mut self.spare);
        bufs.fill_to((AHEAD_BYTES / size).clamp(1, AHEAD_BUFFERS), size);
        let file = Arc::clone(&self.file.inner);
        self.state = State::Reading(crate::spawn_blocking(move || read_chunks(&file, bufs)));
    }

    /// Waits for the read in flight, if there is one, and keeps what it
    /// read to yield.
    fn poll_read(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let State::Reading(job) = &mut self.state else {
            return Poll::Ready(Ok(()));
        };
        let result = ready!(Pin::new(job).poll(cx));
        self.state = State::Ended;
        let Batch { mut bufs, read } = result.map_err(io::Error::other)??;
        if read > 0 {
            self.state = State::Idle;
        }
        let mut left = read;
        for slot in &mut bufs.bufs[..bufs.len] {
            let Some(data) = slot.take() else {
                continue;
            };
            let len = left.min(data.len());
            left -= len;
            if len == 0 {
                self.spare.push(data);
            } else {
                self.ahead.push_back(Chunk { data, len });
            }
        }
        Poll::Ready(Ok(()))
    }

    /// Yields the oldest chunk read ahead, if there is one, in `lease`.
    fn yield_chunk(&mut self, mut lease: BufLease) -> Option<io::Result<BufLease>> {
        let mut chunk = self.ahead.pop_front()?;
        if let Err(err) = lease.swap_filled(&mut chunk.data, chunk.len) {
            self.ahead.clear();
            self.state = State::Ended;
            return Some(Err(err));
        }
        self.spare.push(chunk.data);
        Some(Ok(lease))
    }
}

/// Fills `bufs`, in order, with one call.
fn read_chunks(mut file: &fs::File, mut bufs: StagingBufs) -> io::Result<Batch> {
    let count = bufs.len;
    let read = if count == 1 {
        let dst = bufs.bufs[0].as_deref_mut().expect("populated staging slot");
        loop {
            match file.read(dst) {
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                result => break result?,
            }
        }
    } else {
        let mut slices = [const { MaybeUninit::<IoSliceMut<'_>>::uninit() }; AHEAD_BUFFERS];
        for (dst, slot) in slices[..count].iter_mut().zip(&mut bufs.bufs[..count]) {
            let buf = slot.as_deref_mut().expect("populated staging slot");
            dst.write(IoSliceMut::new(buf));
        }
        // SAFETY: the loop initialized the first `count` elements of `slices`.
        let slices = unsafe {
            std::slice::from_raw_parts_mut(slices.as_mut_ptr().cast::<IoSliceMut<'_>>(), count)
        };
        loop {
            match file.read_vectored(slices) {
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                result => break result?,
            }
        }
    };
    Ok(Batch { bufs, read })
}
