//! Pooled reads at the descriptor's shared position.

use std::fmt;
use std::fs;
use std::future::poll_fn;
use std::io::{self, Read};
use std::mem;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker, ready};

use ruio_buf::pool::Claim;
use ruio_executor::blocking::BlockingHandle;

use super::File;
use crate::buf::{BufLease, BufPool};

impl File {
    /// Reads from the file's shared position into buffers of `pool`,
    /// one buffer per read; see [`ReadStream`].
    ///
    /// Each read advances the descriptor's cursor on the worker, before
    /// the item is yielded. Do not overlap the stream with other operations
    /// at the cursor. Before switching from buffered poll reads, finish
    /// pending operations and seek to the reader's logical position.
    pub fn read_stream(&self, pool: &BufPool) -> ReadStream<'_> {
        ReadStream {
            file: self,
            claim: Claim::new(pool),
            state: State::Idle(None),
        }
    }
}

/// The file's data in buffers of a [`BufPool`], made by [`File::read_stream`].
///
/// Polling starts one read on the blocking pool after a buffer is available.
/// The stream ends at EOF or after yielding an error. Dropping a pending
/// [`next`](Self::next) wait preserves the read and its data for the next wait.
///
/// The worker fills a staging buffer. On completion its allocation swaps
/// with the lease's: the next read reuses the old storage without copying
/// the payload. Dropping the stream returns its lease. A submitted read
/// keeps the file open and may still advance the cursor, but touches only
/// the worker's buffer.
pub struct ReadStream<'a> {
    file: &'a File,
    claim: Claim,
    state: State,
}

enum State {
    /// Reuse the allocation exchanged with the last completed read.
    Idle(Option<Box<[u8]>>),
    /// One lease reserves capacity until the staged read is delivered.
    Reading {
        job: BlockingHandle<io::Result<Chunk>>,
        lease: BufLease,
    },
    Ended,
}

struct Chunk {
    data: Box<[u8]>,
    len: usize,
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
        if let State::Idle(spare) = &mut self.state {
            let lease = ready!(self.claim.poll_take(cx));
            let len = lease.capacity();
            let file = Arc::clone(&self.file.inner);
            let spare = spare.take();
            let job = crate::spawn_blocking(move || {
                let buf = spare.unwrap_or_else(|| vec![0; len].into_boxed_slice());
                read_chunk(&file, buf)
            });
            self.state = State::Reading { job, lease };
        }
        self.poll_read(cx)
    }

    /// The next data; see [`poll_next`](Self::poll_next).
    pub async fn next(&mut self) -> Option<io::Result<BufLease>> {
        poll_fn(|cx| self.poll_next(cx)).await
    }

    /// The next data if it can be taken immediately, or `None`, without
    /// starting a read or changing the waker of a pending wait.
    pub fn next_ready(&mut self) -> Option<io::Result<BufLease>> {
        // Once complete, polling the handle does not register a waker.
        if matches!(&self.state, State::Reading { job, .. } if job.is_finished())
            && let Poll::Ready(item) = self.poll_read(&mut Context::from_waker(Waker::noop()))
        {
            return item;
        }
        None
    }

    /// Whether the stream has observed EOF or yielded an error.
    pub fn is_ended(&self) -> bool {
        matches!(self.state, State::Ended)
    }

    fn poll_read(&mut self, cx: &mut Context<'_>) -> Poll<Option<io::Result<BufLease>>> {
        let State::Reading { mut job, mut lease } = mem::replace(&mut self.state, State::Ended)
        else {
            return Poll::Ready(None);
        };
        let Poll::Ready(result) = Pin::new(&mut job).poll(cx) else {
            self.state = State::Reading { job, lease };
            return Poll::Pending;
        };
        let mut chunk = result.map_err(io::Error::other)??;
        if chunk.len == 0 {
            return Poll::Ready(None);
        }
        lease.swap_filled(&mut chunk.data, chunk.len)?;
        self.state = State::Idle(Some(chunk.data));
        Poll::Ready(Some(Ok(lease)))
    }
}

fn read_chunk(mut file: &fs::File, mut data: Box<[u8]>) -> io::Result<Chunk> {
    loop {
        match file.read(&mut data) {
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            result => return Ok(Chunk { len: result?, data }),
        }
    }
}
