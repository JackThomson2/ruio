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
    Reader::open(path).await.map(ReadDir)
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
pub struct ReadDir(Reader<std::fs::DirEntry>);

// Each reader fixes its batch item at open. The plain reader stores just
// the standard entries; only the typed reader has room for type results.
struct Reader<T> {
    entries: VecDeque<io::Result<T>>,
    state: DirState<T>,
}

enum DirState<T> {
    /// Boxed because the standard library's Windows reader is large.
    Idle(Box<std::fs::ReadDir>),
    Reading(BlockingHandle<Batch<T>>),
    Ended,
}

/// The directory for the next read (if any), and the entries just read.
type Batch<T> = (Option<Box<std::fs::ReadDir>>, VecDeque<io::Result<T>>);

fn read_batch<T>(
    mut dir: Box<std::fs::ReadDir>,
    collect: impl Fn(std::fs::DirEntry) -> T,
) -> Batch<T> {
    let mut entries = VecDeque::with_capacity(BATCH);
    while entries.len() < BATCH {
        let Some(entry) = dir.next() else {
            return (None, entries);
        };
        let failed = entry.is_err();
        entries.push_back(entry.map(&collect));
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
        self.0
            .poll_next(cx, std::convert::identity)
            .map_ok(|entry| entry.map(DirEntry::from_std))
    }
}

impl<T: Send + 'static> Reader<T> {
    async fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_owned();
        let dir = pooled(move || std::fs::read_dir(path)).await?;
        Ok(Self {
            entries: VecDeque::new(),
            state: DirState::Idle(Box::new(dir)),
        })
    }

    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        collect: impl Fn(std::fs::DirEntry) -> T + Copy + Send + 'static,
    ) -> Poll<io::Result<Option<T>>> {
        loop {
            if let Some(entry) = self.entries.pop_front() {
                return Poll::Ready(entry.map(Some));
            }
            match mem::replace(&mut self.state, DirState::Ended) {
                DirState::Idle(dir) => {
                    let job = ruio_executor::spawn_blocking(move || read_batch(dir, collect));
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

    #[cfg(feature = "futures")]
    fn is_terminated(&self) -> bool {
        self.entries.is_empty() && matches!(self.state, DirState::Ended)
    }
}

impl fmt::Debug for ReadDir {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadDir")
            .field("read", &self.0.entries.len())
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
        self.0.is_terminated()
    }
}

#[cfg(ruio_kqueue)]
pub use with_file_type::{DirEntryWithFileType, ReadDirWithFileType, read_dir_with_file_type};

#[cfg(ruio_kqueue)]
mod with_file_type {
    use super::super::FileType;
    use super::*;

    /// Opens a directory like [`read_dir`], collecting each entry's type
    /// on the blocking worker that refills the batch.
    ///
    /// Types do not follow symbolic links. Each type or lookup error is a
    /// snapshot collected during the refill; accessing it submits no job. Use
    /// [`DirEntry::metadata`] for a fresh lookup. Prefer [`read_dir`] for
    /// names alone: on a filesystem without directory-supplied types, a
    /// typed refill can do a batch of lookups before yielding its first entry.
    ///
    /// ```no_run
    /// # async fn run(path: &std::path::Path) -> std::io::Result<()> {
    /// let mut dir = ruio::fs::read_dir_with_file_type(path).await?;
    /// while let Some(item) = dir.next_entry().await? {
    ///     if item.file_type?.is_dir() {
    ///         println!("{}", item.entry.path().display());
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// As for [`read_dir`].
    pub async fn read_dir_with_file_type(
        path: impl AsRef<Path>,
    ) -> io::Result<ReadDirWithFileType> {
        Reader::open(path).await.map(ReadDirWithFileType)
    }

    /// An entry and its non-following type snapshot from a batch refill.
    #[derive(Debug)]
    pub struct DirEntryWithFileType {
        /// The ordinary entry, which keeps the directory handle alive.
        pub entry: DirEntry,
        /// The type or lookup error. A type error does not stop iteration.
        pub file_type: io::Result<FileType>,
    }

    /// A directory reader made by [`read_dir_with_file_type`].
    ///
    /// Like [`ReadDir`], this reads one batch at a time in directory order.
    /// An error reading the directory ends iteration; a type lookup error
    /// is returned with its entry instead.
    pub struct ReadDirWithFileType(Reader<(std::fs::DirEntry, io::Result<FileType>)>);

    impl ReadDirWithFileType {
        /// The next entry and its type snapshot, or `None` at the end.
        /// Dropping a pending wait leaves the in-flight batch in the reader.
        ///
        /// # Errors
        ///
        /// What reading the directory reports.
        pub async fn next_entry(&mut self) -> io::Result<Option<DirEntryWithFileType>> {
            poll_fn(|cx| self.poll_next_entry(cx)).await
        }

        /// Polls for the next entry and its type snapshot.
        ///
        /// # Errors
        ///
        /// As for [`Self::next_entry`].
        pub fn poll_next_entry(
            &mut self,
            cx: &mut Context<'_>,
        ) -> Poll<io::Result<Option<DirEntryWithFileType>>> {
            self.0
                .poll_next(cx, |entry| {
                    let file_type = entry.file_type().map(FileType);
                    (entry, file_type)
                })
                .map_ok(|entry| {
                    entry.map(|(entry, file_type)| DirEntryWithFileType {
                        entry: DirEntry::from_std(entry),
                        file_type,
                    })
                })
        }
    }

    impl fmt::Debug for ReadDirWithFileType {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("ReadDirWithFileType")
                .field("read", &self.0.entries.len())
                .finish_non_exhaustive()
        }
    }

    #[cfg(feature = "futures")]
    impl futures_core::Stream for ReadDirWithFileType {
        type Item = io::Result<DirEntryWithFileType>;

        fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.get_mut().poll_next_entry(cx).map(Result::transpose)
        }
    }

    #[cfg(feature = "futures")]
    impl futures_core::stream::FusedStream for ReadDirWithFileType {
        fn is_terminated(&self) -> bool {
            self.0.is_terminated()
        }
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
        let mut reader = ReadDir(Reader {
            entries: VecDeque::new(),
            state: DirState::Reading(job),
        });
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
