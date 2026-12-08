//! Basic file I/O on macOS, using the executor's blocking pool.
//!
//! Dropping a future after it submits its job does not cancel the job. A
//! write can still modify the file, and sequential I/O can still advance
//! its position. Each job keeps the file open and uses its own staging
//! bytes; it never accesses the caller's buffer.

use std::ffi::OsString;
use std::fmt;
use std::fs;
use std::io::{self, Read, Write};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, IntoRawFd, RawFd};
use std::os::unix::fs::{DirEntryExt, FileExt, FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::buf::{BufResult, IoBuf, IoBufMut};

#[path = "kqueue_allocate.rs"]
mod kqueue_allocate;
use kqueue_allocate::allocate;
#[path = "kqueue_read_stream.rs"]
mod kqueue_read_stream;
pub use kqueue_read_stream::ReadStream;
#[path = "pool_call.rs"]
mod pool_call;
use pool_call::Call;
pub use pool_call::{FileCall, SetLen, SyncAll, SyncData};
#[path = "pool_dir.rs"]
mod pool_dir;
pub use pool_dir::{ReadDir, read_dir};
#[path = "pool_path.rs"]
mod pool_path;
pub use pool_path::*;
#[path = "pool_poll.rs"]
mod pool_poll;
use pool_poll::Polling;

/// File I/O that can move between threads. On macOS regular
/// files are not registered with a kqueue: this module re-exports
/// [`crate::fs::File`]. Untimed operations need no ruio runtime.
/// Operation futures are `Send` when their inputs are; buffers used only
/// on one thread need not be `Send`.
///
/// Poll-based reads, writes and seeks share the open file's cursor. Finish
/// pending operations and seek to the logical position before switching
/// from buffered reads to sequential I/O through another interface.
pub mod portable {
    pub use super::{Allocate, File, SetLen, SyncAll, SyncData};
}

/// The future of [`File::allocate`], which is `Send`.
pub type Allocate<'a> = FileCall<'a>;

async fn pooled<R: Send + 'static>(
    f: impl FnOnce() -> io::Result<R> + Send + 'static,
) -> io::Result<R> {
    crate::spawn_blocking(f).await.map_err(io::Error::other)?
}

/// An open file. Sequential operations share its position; await each in
/// turn if their order matters.
pub struct File {
    inner: Arc<fs::File>,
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
    pub fn from_std(file: fs::File) -> Self {
        Self {
            inner: Arc::new(file),
            polling: Polling::default(),
        }
    }

    /// Borrows the standard file. Its sequential operations share the
    /// position with this handle and with any outstanding pool jobs.
    pub fn as_std(&self) -> io::Result<&fs::File> {
        Ok(&self.inner)
    }

    /// Reads from `offset` into the start of `buf`, up to its capacity,
    /// without changing the file position.
    pub async fn read_at<B: IoBufMut>(&self, buf: B, offset: u64) -> BufResult<usize, B> {
        self.read_inner(buf, Some(offset)).await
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
    pub async fn read<B: IoBufMut>(&self, buf: B) -> BufResult<usize, B> {
        self.read_inner(buf, None).await
    }

    async fn read_inner<B: IoBufMut>(
        &self,
        mut buf: B,
        offset: Option<u64>,
    ) -> BufResult<usize, B> {
        let file = self.inner.clone();
        let len = buf.bytes_total();
        let result = pooled(move || {
            let mut bytes = vec![0; len];
            let n = match offset {
                Some(offset) => file.read_at(&mut bytes, offset),
                None => (&*file).read(&mut bytes),
            }?;
            bytes.truncate(n);
            Ok(bytes)
        })
        .await
        .map(|bytes| {
            let n = bytes.len();
            if n != 0 {
                // SAFETY: the read returned at most `len` bytes, and IoBufMut
                // provides that much writable space distinct from `bytes`.
                unsafe {
                    buf.stable_mut_ptr()
                        .copy_from_nonoverlapping(bytes.as_ptr(), n)
                };
                // SAFETY: the copy just initialized the first `n` bytes.
                unsafe { buf.set_init(n) };
            }
            n
        });
        (result, buf)
    }

    /// Writes `buf`'s initialized bytes at `offset` without advancing the
    /// file position. The write may be short.
    pub async fn write_at<B: IoBuf>(&self, buf: B, offset: u64) -> BufResult<usize, B> {
        self.write_inner(buf, Some(offset)).await
    }

    /// Writes all initialized bytes from `offset`, returning the original
    /// buffer even on error. Once submitted, the worker can finish the
    /// entire write after the future is dropped.
    pub async fn write_all_at<B: IoBuf>(&self, buf: B, offset: u64) -> BufResult<(), B> {
        if buf.bytes_init() == 0 {
            return (Ok(()), buf);
        }
        let file = self.inner.clone();
        let bytes = pool_path::staged(&buf);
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
            Ok(())
        })
        .await;
        (result, buf)
    }

    /// Writes `buf`'s initialized bytes at the file position and advances it.
    pub async fn write<B: IoBuf>(&self, buf: B) -> BufResult<usize, B> {
        self.write_inner(buf, None).await
    }

    async fn write_inner<B: IoBuf>(&self, buf: B, offset: Option<u64>) -> BufResult<usize, B> {
        let file = self.inner.clone();
        let bytes = pool_path::staged(&buf);
        let result = pooled(move || match offset {
            Some(offset) => file.write_at(&bytes, offset),
            None => (&*file).write(&bytes),
        })
        .await;
        (result, buf)
    }

    /// Flushes the file's data and metadata to its device.
    pub fn sync_all(&self) -> SyncAll<'_> {
        FileCall::new(self.inner.clone(), Call::SyncAll)
    }

    /// Flushes the file's data and the metadata needed to retrieve it.
    pub fn sync_data(&self) -> SyncData<'_> {
        FileCall::new(self.inner.clone(), Call::SyncData)
    }

    /// Truncates or extends this file without changing its position.
    pub fn set_len(&self, len: u64) -> SetLen<'_> {
        FileCall::new(self.inner.clone(), Call::SetLen(len))
    }

    /// Reserves space for `len` bytes from `offset` in a regular file open
    /// for writing. If the range reaches past EOF, reserves space from EOF
    /// to the end of the range and extends the file with zeros. It does not
    /// overwrite existing bytes, shrink the file or change its position.
    ///
    /// On macOS, this only accepts existing ranges that the filesystem can
    /// show are backed. It can return `Unsupported` for interior holes or
    /// filesystems that cannot fully reserve or report the backing. It is
    /// not equivalent to Linux `fallocate`: physical backing does not
    /// guarantee that a later write needs no more space (for example, with
    /// copy-on-write).
    ///
    /// Serialize this operation with writes, truncation and other changes
    /// to the file's size or extents, including through [`Self::as_std`]
    /// and other opens. Darwin has no atomic grow-only truncate. The worker
    /// can continue after drop or timeout, and an error can leave space
    /// reserved or the file extended.
    ///
    /// A zero length returns `InvalidInput`; a range ending beyond the
    /// largest signed file offset returns `FileTooLarge`.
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

    /// Opens `path` with these options on the blocking pool.
    pub async fn open(&self, path: impl AsRef<Path>) -> io::Result<File> {
        let options = self.0.clone();
        let path = path.as_ref().to_owned();
        pooled(move || options.open(path).map(File::from_std)).await
    }

    /// Opens a [`portable::File`] with these options. On macOS this is
    /// the same as [`open`](Self::open).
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
