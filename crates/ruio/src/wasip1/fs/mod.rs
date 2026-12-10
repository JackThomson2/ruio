//! File I/O on WASI Preview 1 over preopened directories.
//!
//! On single-threaded `wasm32-wasip1`, WASI Preview 1 file operations execute
//! directly against the host filesystem descriptors. On `wasm32-wasip1-threads`,
//! blocking operations offload onto `spawn_blocking`.

use std::fmt;
use std::fs;
use std::future::Future;
use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, RawFd};
use std::path::Path;
use std::pin::Pin;
#[cfg(ruio_wasm_threads)]
use std::sync::Arc;
use std::task::{Context, Poll};

use ruio_wasip1::sys;

use crate::buf::{BufResult, IoBuf, IoBufMut};
use crate::io::{AsyncRead, AsyncWrite};

#[cfg(ruio_wasm_threads)]
async fn run_fs<R: Send + 'static>(
    f: impl FnOnce() -> io::Result<R> + Send + 'static,
) -> io::Result<R> {
    crate::spawn_blocking(f).await.map_err(io::Error::other)?
}

#[cfg(not(ruio_wasm_threads))]
async fn run_fs<R>(f: impl FnOnce() -> io::Result<R>) -> io::Result<R> {
    f()
}

/// An open file in a WASI Preview 1 preopened directory.
pub struct File {
    #[cfg(ruio_wasm_threads)]
    inner: Arc<fs::File>,
    #[cfg(not(ruio_wasm_threads))]
    inner: fs::File,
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

    /// Opens a file for writing, creating or truncating it.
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

    /// Wraps an already open [`std::fs::File`].
    pub fn from_std(file: fs::File) -> Self {
        #[cfg(ruio_wasm_threads)]
        let inner = Arc::new(file);
        #[cfg(not(ruio_wasm_threads))]
        let inner = file;
        Self { inner }
    }

    /// Borrows the underlying standard file.
    pub fn as_std(&self) -> io::Result<&fs::File> {
        Ok(&self.inner)
    }

    /// Reads into `buf` at the current file position.
    pub fn read<B: IoBufMut>(&self, buf: B) -> Read<'_, B> {
        Read {
            file: self,
            buf: Some(buf),
            offset: None,
        }
    }

    /// Reads into `buf` starting at `offset` without changing the file position.
    pub fn read_at<B: IoBufMut>(&self, buf: B, offset: u64) -> Read<'_, B> {
        Read {
            file: self,
            buf: Some(buf),
            offset: Some(offset),
        }
    }

    /// Writes `buf`'s initialized bytes at the current file position.
    pub fn write<B: IoBuf>(&self, buf: B) -> Write<'_, B> {
        Write {
            file: self,
            buf: Some(buf),
            offset: None,
        }
    }

    /// Writes `buf`'s initialized bytes at `offset` without changing the file position.
    pub fn write_at<B: IoBuf>(&self, buf: B, offset: u64) -> Write<'_, B> {
        Write {
            file: self,
            buf: Some(buf),
            offset: Some(offset),
        }
    }

    /// Flushes the file's data and metadata to the host.
    pub async fn sync_all(&self) -> io::Result<()> {
        #[cfg(ruio_wasm_threads)]
        {
            let file = Arc::clone(&self.inner);
            run_fs(move || file.sync_all()).await
        }
        #[cfg(not(ruio_wasm_threads))]
        {
            self.inner.sync_all()
        }
    }

    /// Flushes the file's data to the host.
    pub async fn sync_data(&self) -> io::Result<()> {
        #[cfg(ruio_wasm_threads)]
        {
            let file = Arc::clone(&self.inner);
            run_fs(move || file.sync_data()).await
        }
        #[cfg(not(ruio_wasm_threads))]
        {
            self.inner.sync_data()
        }
    }

    /// Truncates or extends the file to `len` bytes.
    pub async fn set_len(&self, len: u64) -> io::Result<()> {
        #[cfg(ruio_wasm_threads)]
        {
            let file = Arc::clone(&self.inner);
            run_fs(move || file.set_len(len)).await
        }
        #[cfg(not(ruio_wasm_threads))]
        {
            self.inner.set_len(len)
        }
    }

    /// Returns metadata for the open file.
    pub async fn metadata(&self) -> io::Result<fs::Metadata> {
        #[cfg(ruio_wasm_threads)]
        {
            let file = Arc::clone(&self.inner);
            run_fs(move || file.metadata()).await
        }
        #[cfg(not(ruio_wasm_threads))]
        {
            self.inner.metadata()
        }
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

/// Owned-buffer read future for [`File`].
#[must_use = "a read does nothing until polled"]
pub struct Read<'a, B> {
    file: &'a File,
    buf: Option<B>,
    offset: Option<u64>,
}

impl<B> Unpin for Read<'_, B> {}

impl<B: IoBufMut> Future for Read<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let mut buf = this.buf.take().expect("Read polled after completion");
        let total = buf.bytes_total();
        if total == 0 {
            return Poll::Ready((Ok(0), buf));
        }
        let fd = this.file.as_raw_fd() as u32;
        let res = match this.offset {
            Some(offset) => {
                // SAFETY: `IoBufMut::stable_mut_ptr` provides `total` writable bytes.
                unsafe { sys::raw_fd_pread(fd, buf.stable_mut_ptr(), total, offset) }
            }
            None => {
                // SAFETY: `IoBufMut::stable_mut_ptr` provides `total` writable bytes.
                unsafe { sys::raw_fd_read(fd, buf.stable_mut_ptr(), total) }
            }
        };
        if let Ok(n) = res {
            // SAFETY: the WASI call initialized the first `n` bytes.
            unsafe { buf.set_init(n) };
        }
        Poll::Ready((res, buf))
    }
}

impl<B> fmt::Debug for Read<'_, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Read")
            .field("offset", &self.offset)
            .finish_non_exhaustive()
    }
}

/// Owned-buffer write future for [`File`].
#[must_use = "a write does nothing until polled"]
pub struct Write<'a, B> {
    file: &'a File,
    buf: Option<B>,
    offset: Option<u64>,
}

impl<B> Unpin for Write<'_, B> {}

impl<B: IoBuf> Future for Write<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let buf = this.buf.take().expect("Write polled after completion");
        let init = buf.bytes_init();
        if init == 0 {
            return Poll::Ready((Ok(0), buf));
        }
        let fd = this.file.as_raw_fd() as u32;
        // SAFETY: `IoBuf::stable_ptr` provides `init` initialized bytes.
        let slice = unsafe { std::slice::from_raw_parts(buf.stable_ptr(), init) };
        let res = match this.offset {
            Some(offset) => sys::raw_fd_pwrite(fd, slice, offset),
            None => sys::raw_fd_write(fd, slice),
        };
        Poll::Ready((res, buf))
    }
}

impl<B> fmt::Debug for Write<'_, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Write")
            .field("offset", &self.offset)
            .finish_non_exhaustive()
    }
}

impl AsyncRead for File {
    type Read<'a, B: IoBufMut>
        = Read<'a, B>
    where
        Self: 'a;

    fn read<B: IoBufMut>(&self, buf: B) -> Self::Read<'_, B> {
        File::read(self, buf)
    }
}

impl AsyncWrite for File {
    type Write<'a, B: IoBuf>
        = Write<'a, B>
    where
        Self: 'a;

    fn write<B: IoBuf>(&self, buf: B) -> Self::Write<'_, B> {
        File::write(self, buf)
    }
}

/// Options for opening a [`File`].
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

    /// Truncates an existing file when opened for writing.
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

    /// Opens `path` with these options.
    pub async fn open(&self, path: impl AsRef<Path>) -> io::Result<File> {
        let options = self.0.clone();
        let path = path.as_ref().to_owned();
        run_fs(move || options.open(path).map(File::from_std)).await
    }
}

/// Reads the entire contents of a file into a byte vector.
pub async fn read(path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
    let path = path.as_ref().to_owned();
    run_fs(move || fs::read(path)).await
}

/// Writes `contents` to `path`, creating or truncating it.
pub async fn write(path: impl AsRef<Path>, contents: impl AsRef<[u8]>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    let contents = contents.as_ref().to_vec();
    run_fs(move || fs::write(path, contents)).await
}

/// Returns metadata for `path`.
pub async fn metadata(path: impl AsRef<Path>) -> io::Result<fs::Metadata> {
    let path = path.as_ref().to_owned();
    run_fs(move || fs::metadata(path)).await
}

/// Removes a file from the filesystem.
pub async fn remove_file(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    run_fs(move || fs::remove_file(path)).await
}

/// Creates a new, empty directory at `path`.
pub async fn create_dir(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    run_fs(move || fs::create_dir(path)).await
}

/// Recursively creates a directory and all of its missing parents.
pub async fn create_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    run_fs(move || fs::create_dir_all(path)).await
}

/// Removes an empty directory.
pub async fn remove_dir(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    run_fs(move || fs::remove_dir(path)).await
}

/// Removes a directory and all of its contents.
pub async fn remove_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    run_fs(move || fs::remove_dir_all(path)).await
}

/// Renames a file or directory.
pub async fn rename(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    let from = from.as_ref().to_owned();
    let to = to.as_ref().to_owned();
    run_fs(move || fs::rename(from, to)).await
}

/// Copies a file from `from` to `to`.
pub async fn copy(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<u64> {
    let from = from.as_ref().to_owned();
    let to = to.as_ref().to_owned();
    run_fs(move || fs::copy(from, to)).await
}
