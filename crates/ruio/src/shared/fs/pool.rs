#![cfg_attr(
    ruio_kqueue,
    doc = "Basic file I/O on macOS, iOS and watchOS, using the executor's blocking
pool."
)]
#![cfg_attr(
    ruio_epoll,
    doc = "File I/O on Linux with the epoll engine, using the executor's blocking
pool: an epoll instance watches no regular file, which is always ready,
so every call that may wait for the disk is a job there. A read that the
kernel can make without waiting, of what the page cache holds, is made
on the thread that polls it instead, with `preadv2(2)` and `RWF_NOWAIT`,
and spends a step of the task's budget ([`coop`](crate::coop)). A file
that cannot say whether a read would wait, as one on tmpfs cannot, has
every read made as a job."
)]
//!
//! Dropping a future after it submits its job does not cancel the job. A
//! write can still modify the file, and sequential I/O can still advance
//! its position. Each job keeps the file open and uses its own staging
//! bytes; it never accesses the caller's buffer.

use std::ffi::OsString;
use std::fmt;
use std::fs;
use std::io;
use std::mem::{self, MaybeUninit};
use std::num::NonZeroUsize;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, IntoRawFd, RawFd};
use std::os::unix::fs::{DirEntryExt, FileExt, FileTypeExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};

use crate::buf::{BufResult, IoBuf, IoBufMut};

// The system's half: the calls on an open file that a system makes in its
// own way, or that it alone has.
#[cfg_attr(ruio_epoll, path = "../../epoll/fs/backend.rs")]
#[cfg_attr(ruio_kqueue, path = "../../kqueue/fs/backend.rs")]
mod backend;
#[cfg(ruio_kqueue)]
use backend::barrier;
use backend::{Nowait, allocate, pread};
#[path = "pool_read_stream.rs"]
mod pool_read_stream;
pub use pool_read_stream::ReadStream;
#[path = "pool_transfer.rs"]
mod pool_transfer;
pub use pool_transfer::{Read, Write};
#[path = "pool_call.rs"]
mod pool_call;
use pool_call::Call;
#[cfg(ruio_kqueue)]
pub use pool_call::SyncBarrier;
pub use pool_call::{FileCall, SetLen, SyncAll, SyncData};
#[path = "pool_dir.rs"]
mod pool_dir;
pub use pool_dir::with_file_type::{
    DirEntryWithFileType, ReadDirWithFileType, read_dir_with_file_type,
};
pub use pool_dir::{ReadDir, read_dir};
#[path = "path_jobs.rs"]
mod path_jobs;
use path_jobs::pooled;
pub use path_jobs::{canonicalize, copy, read_link, remove_dir_all, set_permissions};
#[path = "pool_path.rs"]
mod pool_path;
pub use pool_path::*;
#[path = "pool_poll.rs"]
mod pool_poll;
use pool_poll::Polling;

/// File I/O that can move between threads. No engine registers a regular
/// file here, so this module re-exports [`crate::fs::File`]. Untimed
/// operations need no ruio runtime.
/// Operation futures are `Send` when their inputs are; buffers used only
/// on one thread need not be `Send`.
///
/// Poll-based reads, writes and seeks share the open file's cursor. Finish
/// pending operations and seek to the logical position before switching
/// from buffered reads to sequential I/O through another interface.
pub mod portable {
    #[cfg(ruio_kqueue)]
    pub use super::SyncBarrier;
    pub use super::{Allocate, File, Read, SetLen, SyncAll, SyncData, Write};
}

/// The future of [`File::allocate`], which is `Send`.
pub type Allocate<'a> = FileCall<'a>;

/// Reads up to `len` bytes into the spare capacity of `buf`, at `offset` or
/// at the file's position, and returns how many it read, which now end
/// `buf`. The capacity is not initialized first: zeroes the kernel is about
/// to overwrite are wasted, and macOS's allocator clears a zeroed
/// allocation of a staging buffer's size by `madvise` on every request.
fn read_into_spare(
    file: &fs::File,
    buf: &mut Vec<u8>,
    len: usize,
    offset: Option<u64>,
) -> io::Result<usize> {
    buf.reserve(len);
    let spare = buf.spare_capacity_mut()[..len].as_mut_ptr().cast();
    let fd = file.as_raw_fd();
    let read = match offset {
        Some(at) => {
            let at = i64::try_from(at).map_err(|_| io::ErrorKind::InvalidInput)?;
            // SAFETY: the kernel writes at most `len` bytes to `spare`, the
            // capacity `buf` reserved, which it owns throughout the call.
            unsafe { pread(fd, spare, len, at) }
        }
        None => {
            // SAFETY: as for `pread`.
            unsafe { libc::read(fd, spare, len) }
        }
    };
    let n = usize::try_from(read).map_err(|_| io::Error::last_os_error())?;
    // SAFETY: the call initialized the first `n` bytes of the spare capacity.
    unsafe { buf.set_len(buf.len() + n) };
    Ok(n)
}

/// An open file. Sequential operations share its position; await each in
/// turn if their order matters.
pub struct File {
    inner: Arc<fs::File>,
    /// Whether the kernel is asked to make the file's reads without
    /// waiting, on the thread that polls them.
    nowait: Nowait,
    /// Reusable staging allocation for owned-buffer transfers, avoiding a
    /// large `malloc`/`free` and macOS `madvise` page-fault cycle per chunk.
    staging: Mutex<Vec<u8>>,
    polling: Polling,
}

impl fmt::Debug for File {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("File")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl File {
    /// Opens an existing file for reading.
    pub async fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::options().read(true).open(path).await
    }

    /// Opens a file for writing, creating it or truncating its contents.
    pub async fn create(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::options()
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)
            .await
    }

    /// Options for opening a file.
    pub fn options() -> OpenOptions {
        OpenOptions::new()
    }

    /// Takes ownership of a standard file without reopening it or seeking.
    #[cfg_attr(
        ruio_epoll,
        doc = "
A file open for direct I/O (`O_DIRECT`) has every read made as a job: a
read of it waits for its device, whatever it is asked. The flag is looked
at here and not again, so one set later through the descriptor has reads
wait for the device on the thread that polls them."
    )]
    pub fn from_std(file: fs::File) -> Self {
        Self {
            nowait: Nowait::of(&file),
            inner: Arc::new(file),
            staging: Mutex::new(Vec::new()),
            polling: Polling::default(),
        }
    }

    /// Makes a read into `bufs`, in their order, at `offset` or at the
    /// file's position, on the thread that polls it, if the system can
    /// make it without waiting, and returns how many bytes it took;
    /// `None` leaves the read to a job. See the backend's `Nowait`.
    fn poll_read_now<'a>(
        &self,
        cx: &mut Context<'_>,
        bufs: impl IntoIterator<Item = &'a mut [MaybeUninit<u8>]>,
        offset: Option<u64>,
    ) -> Poll<Option<NonZeroUsize>> {
        self.nowait.poll_read(&self.inner, cx, bufs, offset)
    }

    pub(super) fn take_staging(&self, cap: usize) -> Vec<u8> {
        let mut buf = mem::take(&mut *self.staging.lock().unwrap_or_else(PoisonError::into_inner));
        buf.clear();
        if buf.capacity() < cap {
            buf.reserve(cap);
        }
        buf
    }

    pub(super) fn stage_bytes<B: IoBuf>(&self, buf: &B, limit: usize) -> Vec<u8> {
        let len = buf.bytes_init().min(limit);
        if len == 0 {
            return Vec::new();
        }
        let mut staged = self.take_staging(len);
        // SAFETY: IoBuf provides `len` initialized bytes for this borrow.
        let src = unsafe { std::slice::from_raw_parts(buf.stable_ptr(), len) };
        staged.extend_from_slice(src);
        staged
    }

    pub(super) fn return_staging(&self, mut buf: Vec<u8>) {
        if buf.capacity() == 0 || buf.capacity() > pool_poll::MAX_BUF {
            return;
        }
        buf.clear();
        let mut slot = self.staging.lock().unwrap_or_else(PoisonError::into_inner);
        if buf.capacity() >= slot.capacity() {
            *slot = buf;
        }
    }

    /// Borrows the standard file. Its sequential operations share the
    /// position with this handle and with any outstanding pool jobs.
    pub fn as_std(&self) -> io::Result<&fs::File> {
        Ok(&self.inner)
    }

    /// Reads from `offset` into the start of `buf`, up to its capacity,
    /// without changing the file position.
    pub fn read_at<B: IoBufMut>(&self, buf: B, offset: u64) -> Read<'_, B> {
        Read::new(self, buf, Some(offset))
    }

    /// Fills the spare capacity of `buf` from `offset`, preserving its
    /// initialized prefix and the file's position. On error, including
    /// `UnexpectedEof`, the returned buffer holds the bytes read so far.
    pub async fn read_exact_at<B: IoBufMut>(&self, mut buf: B, offset: u64) -> BufResult<(), B> {
        let start = buf.bytes_init();
        while buf.bytes_init() < buf.bytes_total() {
            let filled = buf.bytes_init();
            let Some(at) = offset.checked_add((filled - start) as u64) else {
                return (Err(io::ErrorKind::InvalidInput.into()), buf);
            };
            let (read, rest) = self.read_at(buf.slice(filled..), at).await;
            buf = rest.into_inner();
            match read {
                Ok(0) => return (Err(io::ErrorKind::UnexpectedEof.into()), buf),
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return (Err(err), buf),
                Ok(_) => {}
            }
        }
        (Ok(()), buf)
    }

    /// Reads into `buf` at the file position and advances it.
    pub fn read<B: IoBufMut>(&self, buf: B) -> Read<'_, B> {
        Read::new(self, buf, None)
    }

    /// Writes `buf`'s initialized bytes at `offset` without advancing the
    /// file position. The write may be short.
    pub fn write_at<B: IoBuf>(&self, buf: B, offset: u64) -> Write<'_, B> {
        Write::new(self, buf, Some(offset))
    }

    /// Writes all initialized bytes from `offset`, returning the original
    /// buffer even on error. Once submitted, the worker can finish the
    /// entire write after the future is dropped.
    pub async fn write_all_at<B: IoBuf>(&self, buf: B, offset: u64) -> BufResult<(), B> {
        if buf.bytes_init() == 0 {
            return (Ok(()), buf);
        }
        let file = self.inner.clone();
        let bytes = self.stage_bytes(&buf, buf.bytes_init());
        let result = pooled(move || {
            let mut done = 0;
            while done < bytes.len() {
                let at = offset
                    .checked_add(done as u64)
                    .ok_or(io::ErrorKind::InvalidInput)?;
                match file.write_at(&bytes[done..], at) {
                    Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                    Ok(n) => done += n,
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                    Err(err) => return Err(err),
                }
            }
            Ok(bytes)
        })
        .await;
        match result {
            Ok(bytes) => {
                self.return_staging(bytes);
                (Ok(()), buf)
            }
            Err(err) => (Err(err), buf),
        }
    }

    /// Writes `buf`'s initialized bytes at the file position and advances it.
    pub fn write<B: IoBuf>(&self, buf: B) -> Write<'_, B> {
        Write::new(self, buf, None)
    }

    #[cfg_attr(
        ruio_kqueue,
        doc = "Flushes the file's data and metadata to its device, and has the
device flush its cache, with `fcntl(F_FULLFSYNC)`, as the standard
library does. That drains the device's whole queue, which costs time
and, on a phone, energy and wear: writes that need only reach the
device in order take [`Self::sync_barrier`] instead."
    )]
    #[cfg_attr(
        ruio_epoll,
        doc = "Flushes the file's data and metadata to its device, as `fsync(2)`
does."
    )]
    pub fn sync_all(&self) -> SyncAll<'_> {
        FileCall::new(self.inner.clone(), Call::SyncAll)
    }

    #[cfg_attr(
        ruio_kqueue,
        doc = "Flushes the file's data and the metadata needed to retrieve it, as
[`Self::sync_all`] does: `fcntl(F_FULLFSYNC)` flushes both."
    )]
    #[cfg_attr(
        ruio_epoll,
        doc = "Flushes the file's data, and only the metadata needed to read it
back, as `fdatasync(2)` does."
    )]
    pub fn sync_data(&self) -> SyncData<'_> {
        FileCall::new(self.inner.clone(), Call::SyncData)
    }

    /// Flushes the file's writes to its device, and has the device keep them,
    /// and those of every file flushed before on it, ahead of every write
    /// that follows, with `fcntl(F_BARRIERFSYNC)`. It does not wait for the
    /// writes to be durable: when it returns, nothing is known of which
    /// are. Writes that need only land in order, a journal's before the
    /// change it records, say, take this rather than [`Self::sync_all`],
    /// whose flush of the device's cache costs far more, as Apple has iOS
    /// apps do unless they need their data durable.
    #[cfg(ruio_kqueue)]
    pub fn sync_barrier(&self) -> SyncBarrier<'_> {
        FileCall::new(self.inner.clone(), Call::SyncBarrier)
    }

    /// Truncates or extends this file without changing its position.
    pub fn set_len(&self, len: u64) -> SetLen<'_> {
        FileCall::new(self.inner.clone(), Call::SetLen(len))
    }

    /// Reserves space for `len` bytes from `offset` in a regular file open
    /// for writing. If the range reaches past EOF, reserves space from EOF
    /// to the end of the range and extends the file with zeros. It does not
    /// overwrite existing bytes, shrink the file or change its position.
    #[cfg_attr(
        ruio_kqueue,
        doc = "
On macOS, iOS and watchOS, this only accepts existing ranges that the
filesystem can show are backed. It can return `Unsupported` for interior
holes or filesystems that cannot fully reserve or report the backing. It
is not equivalent to Linux `fallocate`: physical backing does not
guarantee that a later write needs no more space (for example, with
copy-on-write).

Serialize this operation with writes, truncation and other changes
to the file's size or extents, including through [`Self::as_std`]
and other opens. Darwin has no atomic grow-only truncate. The worker
can continue after drop or timeout, and an error can leave space
reserved or the file extended.

A zero length returns `InvalidInput`; a range ending beyond the
largest signed file offset returns `FileTooLarge`."
    )]
    #[cfg_attr(
        ruio_epoll,
        doc = "
On Linux this is `fallocate(2)`, which fills the holes of the range as
well: a write there then finds its blocks, and cannot run out of space.
A file system without the call returns `Unsupported`. The worker can
continue after drop or timeout.

A zero length returns `InvalidInput`, as does an offset or a length
beyond the largest signed file offset; a range ending beyond it returns
`FileTooLarge`."
    )]
    pub fn allocate(&self, offset: u64, len: u64) -> Allocate<'_> {
        FileCall::new(self.inner.clone(), Call::Allocate(offset, len))
    }

    /// Returns metadata for this open file, even after it is renamed or unlinked.
    pub async fn metadata(&self) -> io::Result<Metadata> {
        let file = self.inner.clone();
        pooled(move || file.metadata().map(Metadata)).await
    }

    /// Changes the permissions of this open file.
    pub async fn set_permissions(&self, perm: fs::Permissions) -> io::Result<()> {
        let file = self.inner.clone();
        pooled(move || file.set_permissions(perm)).await
    }

    /// Waits for poll I/O and releases the file on the blocking pool. Reports
    /// a deferred write failure or, if no other job holds it, a `close(2)`
    /// error. Jobs left by dropped owned-buffer futures are not awaited.
    /// Flush before [`Self::sync_all`] to request durability for poll writes.
    pub async fn close(mut self) -> io::Result<()> {
        let flushed = std::future::poll_fn(|cx| self.poll_flush(cx)).await;
        let closed = pooled(move || {
            if let Some(file) = Arc::into_inner(self.inner) {
                let fd = file.into_raw_fd();
                // SAFETY: ownership of the descriptor was transferred out
                // of File, and no job holds it. Close it exactly once.
                if unsafe { libc::close(fd) } == -1 {
                    return Err(io::Error::last_os_error());
                }
            }
            Ok(())
        })
        .await;
        flushed.and(closed)
    }
}

impl AsFd for File {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.inner.as_fd()
    }
}

impl AsRawFd for File {
    fn as_raw_fd(&self) -> RawFd {
        self.inner.as_raw_fd()
    }
}

/// Options for opening a file with [`OpenOptions::open`].
#[derive(Clone, Debug)]
pub struct OpenOptions(fs::OpenOptions);

impl Default for OpenOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl OpenOptions {
    /// Starts with no access mode selected.
    pub fn new() -> Self {
        Self(fs::OpenOptions::new())
    }

    /// Opens the file for reading.
    pub fn read(&mut self, read: bool) -> &mut Self {
        self.0.read(read);
        self
    }

    /// Opens the file for writing.
    pub fn write(&mut self, write: bool) -> &mut Self {
        self.0.write(write);
        self
    }

    /// Appends sequential writes to the end of the file.
    pub fn append(&mut self, append: bool) -> &mut Self {
        self.0.append(append);
        self
    }

    /// Empties an existing file when opening it for writing.
    pub fn truncate(&mut self, truncate: bool) -> &mut Self {
        self.0.truncate(truncate);
        self
    }

    /// Creates the file if it does not exist.
    pub fn create(&mut self, create: bool) -> &mut Self {
        self.0.create(create);
        self
    }

    /// Creates a new file, failing if it already exists.
    pub fn create_new(&mut self, create_new: bool) -> &mut Self {
        self.0.create_new(create_new);
        self
    }

    /// Sets the permissions of a file the open creates, before the umask:
    /// `0o666` unless set. Does not change the permissions of an existing file.
    pub fn mode(&mut self, mode: u32) -> &mut Self {
        self.0.mode(mode);
        self
    }

    /// Opens `path` with these options on the blocking pool.
    pub async fn open(&self, path: impl AsRef<Path>) -> io::Result<File> {
        let options = self.0.clone();
        let path = path.as_ref().to_owned();
        pooled(move || options.open(path).map(File::from_std)).await
    }

    /// Opens a [`portable::File`] with these options, which here is the same
    /// as [`open`](Self::open).
    pub async fn open_portable(&self, path: impl AsRef<Path>) -> io::Result<portable::File> {
        self.open(path).await
    }
}

/// Creates a symbolic link containing `original` as given, even if it does
/// not exist. A relative target is interpreted relative to the link.
pub async fn symlink(original: impl AsRef<Path>, link: impl AsRef<Path>) -> io::Result<()> {
    let (original, link) = (original.as_ref().to_owned(), link.as_ref().to_owned());
    pooled(move || std::os::unix::fs::symlink(original, link)).await
}

/// An entry returned by [`ReadDir`]. It keeps the directory handle alive
/// for lookups even after the reader is dropped.
#[derive(Debug)]
pub struct DirEntry(Arc<fs::DirEntry>);

impl DirEntry {
    fn from_std(entry: fs::DirEntry) -> Self {
        Self(Arc::new(entry))
    }

    /// The directory path as opened, joined with the entry's name.
    pub fn path(&self) -> PathBuf {
        self.0.path()
    }

    /// The entry's name in the directory.
    pub fn file_name(&self) -> OsString {
        self.0.file_name()
    }

    /// The inode number recorded in the directory.
    pub fn ino(&self) -> u64 {
        self.0.ino()
    }

    /// The entry's type, without following symbolic links. Run on the
    /// pool since a directory need not supply the type with the name.
    pub async fn file_type(&self) -> io::Result<FileType> {
        let entry = self.0.clone();
        pooled(move || entry.file_type().map(FileType)).await
    }

    /// Metadata for the entry itself, without following symbolic links.
    pub async fn metadata(&self) -> io::Result<Metadata> {
        let entry = self.0.clone();
        pooled(move || entry.metadata().map(Metadata)).await
    }
}

impl Metadata {
    /// The file's type and permission bits.
    pub fn mode(&self) -> u32 {
        self.0.mode()
    }

    /// The file's inode number.
    pub fn ino(&self) -> u64 {
        self.0.ino()
    }

    /// The device the file is on.
    pub fn dev(&self) -> u64 {
        self.0.dev()
    }

    /// The number of hard links to the file.
    pub fn nlink(&self) -> u64 {
        self.0.nlink()
    }

    /// The user that owns the file.
    pub fn uid(&self) -> u32 {
        self.0.uid()
    }

    /// The group that owns the file.
    pub fn gid(&self) -> u32 {
        self.0.gid()
    }

    /// The preferred block size for I/O.
    pub fn blksize(&self) -> u64 {
        self.0.blksize()
    }

    /// The number of 512-byte blocks allocated to this file.
    pub fn blocks(&self) -> u64 {
        self.0.blocks()
    }
}

impl FileType {
    /// Whether it is a block device.
    pub fn is_block_device(self) -> bool {
        self.0.is_block_device()
    }

    /// Whether it is a character device.
    pub fn is_char_device(self) -> bool {
        self.0.is_char_device()
    }

    /// Whether it is a named pipe.
    pub fn is_fifo(self) -> bool {
        self.0.is_fifo()
    }

    /// Whether it is a Unix socket.
    pub fn is_socket(self) -> bool {
        self.0.is_socket()
    }
}
