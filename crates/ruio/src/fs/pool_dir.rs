//! Directory iteration for engines that use the blocking pool.

use std::collections::VecDeque;
use std::fmt;
use std::future::poll_fn;
use std::io;
use std::mem;
use std::path::Path;
use std::pin::Pin;
use std::task::{Context, Poll};

use ruio_executor::blocking::BlockingHandle;

use super::{DirEntry, pooled};

/// How many entries of a directory one job of the blocking pool reads.
const BATCH: usize = 64;

/// The entries of the directory at `path`, which [`ReadDir`] reads.
///
/// # Errors
///
/// What the system reports, such as `NotFound`, or `NotADirectory` for a
/// path that names something else.
pub async fn read_dir(path: impl AsRef<Path>) -> io::Result<ReadDir> {
    let path = path.as_ref().to_owned();
    let dir = pooled(move || std::fs::read_dir(path)).await?;
    Ok(ReadDir {
        entries: VecDeque::new(),
        state: DirState::Idle(Box::new(dir)),
    })
}

/// The entries of a directory, in the directory's order, without `.` and
/// `..`. Made by [`read_dir`].
///
/// The blocking pool reads the entries a batch at a time, as the standard
/// library's reader hands them out, each batch once the one before it has
/// been taken. An error ends the reading.
///
/// ```
/// fn assert_send<T: Send + Sync>() {}
///
/// assert_send::<ruio::fs::ReadDir>();
/// assert_send::<ruio::fs::DirEntry>();
/// ```
pub struct ReadDir {
    entries: VecDeque<io::Result<std::fs::DirEntry>>,
    state: DirState,
}

enum DirState {
    /// Boxed because the standard library's Windows reader is large.
    Idle(Box<std::fs::ReadDir>),
    Reading(BlockingHandle<Batch>),
    Ended,
}

/// The directory for the next read (if any), and the entries just read.
type Batch = (
    Option<Box<std::fs::ReadDir>>,
    VecDeque<io::Result<std::fs::DirEntry>>,
);

fn read_batch(mut dir: Box<std::fs::ReadDir>) -> Batch {
    let mut entries = VecDeque::with_capacity(BATCH);
    while entries.len() < BATCH {
        let Some(entry) = dir.next() else {
            return (None, entries);
        };
        let failed = entry.is_err();
        entries.push_back(entry);
        if failed {
            return (None, entries);
        }
    }
    (Some(dir), entries)
}

impl ReadDir {
    /// The next entry, or `None` once there are no more. Dropping a pending
    /// wait does not discard entries: the reader keeps the in-flight batch.
    ///
    /// # Errors
    ///
    /// What reading the directory reports.
    pub async fn next_entry(&mut self) -> io::Result<Option<DirEntry>> {
        poll_fn(|cx| self.poll_next_entry(cx)).await
    }

    /// The next entry, or `None` once there are no more; a batch the pool
    /// has not read yet is waited for.
    ///
    /// # Errors
    ///
    /// As for [`next_entry`](ReadDir::next_entry).
    pub fn poll_next_entry(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Option<DirEntry>>> {
        loop {
            if let Some(entry) = self.entries.pop_front() {
                return Poll::Ready(entry.map(|entry| Some(DirEntry::from_std(entry))));
            }
            match mem::replace(&mut self.state, DirState::Ended) {
                DirState::Idle(dir) => {
                    let job = ruio_executor::spawn_blocking(move || read_batch(dir));
                    self.state = DirState::Reading(job);
                }
                DirState::Reading(mut job) => {
                    let Poll::Ready(batch) = Pin::new(&mut job).poll(cx) else {
                        self.state = DirState::Reading(job);
                        return Poll::Pending;
                    };
                    let (dir, entries) = batch.map_err(io::Error::other)?;
                    self.entries = entries;
                    if let Some(dir) = dir {
                        self.state = DirState::Idle(dir);
                    }
                }
                DirState::Ended => return Poll::Ready(Ok(None)),
            }
        }
    }
}

impl fmt::Debug for ReadDir {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadDir")
            .field("read", &self.entries.len())
            .finish_non_exhaustive()
    }
}

/// Each item is an entry, or the error that stopped the reading.
#[cfg(feature = "futures")]
impl futures_core::Stream for ReadDir {
    type Item = io::Result<DirEntry>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().poll_next_entry(cx).map(Result::transpose)
    }
}

#[cfg(feature = "futures")]
impl futures_core::stream::FusedStream for ReadDir {
    fn is_terminated(&self) -> bool {
        self.entries.is_empty() && matches!(self.state, DirState::Ended)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::task::Waker;

    #[test]
    fn cancelling_a_wait_preserves_the_batch_and_reports_its_error_once() {
        let (release, gate) = mpsc::channel();
        let job = ruio_executor::spawn_blocking(move || {
            gate.recv().unwrap();
            (
                None,
                VecDeque::from([Err(io::ErrorKind::PermissionDenied.into())]),
            )
        });
        let mut reader = ReadDir {
            entries: VecDeque::new(),
            state: DirState::Reading(job),
        };
        {
            let mut wait = std::pin::pin!(reader.next_entry());
            assert!(
                wait.as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }
        release.send(()).unwrap();
        futures_executor::block_on(async {
            assert_eq!(
                reader.next_entry().await.unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
            assert!(reader.next_entry().await.unwrap().is_none());
        });
    }
}
