//! File I/O on WASI Preview 2 over preopened directories.

use std::fmt;
use std::fs;
use std::future::Future;
use std::io::{self, Read as _, Seek as _, SeekFrom, Write as _};
use std::path::Path;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::buf::{BufResult, IoBuf, IoBufMut};
use crate::io::{AsyncRead, AsyncWrite};

/// An open file in a WASI Preview 2 preopened directory.
pub struct File {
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
        Self { inner: file }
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
        self.inner.sync_all()
    }

    /// Flushes the file's data to the host.
    pub async fn sync_data(&self) -> io::Result<()> {
        self.inner.sync_data()
    }

    /// Truncates or extends the file to `len` bytes.
    pub async fn set_len(&self, len: u64) -> io::Result<()> {
        self.inner.set_len(len)
    }

    /// Returns metadata for the open file.
    pub async fn metadata(&self) -> io::Result<fs::Metadata> {
        self.inner.metadata()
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
        let mut tmp = vec![0u8; total];
        let res = match this.offset {
            Some(offset) => {
                let mut f = &this.file.inner;
                let saved = f.stream_position();
                match saved {
                    Ok(pos) => {
                        let out = f
                            .seek(SeekFrom::Start(offset))
                            .and_then(|_| f.read(&mut tmp));
                        let _ = f.seek(SeekFrom::Start(pos));
                        out
                    }
                    Err(err) => Err(err),
                }
            }
            None => (&this.file.inner).read(&mut tmp),
        };
        if let Ok(n) = res {
            // SAFETY: `IoBufMut::stable_mut_ptr` provides `total >= n` writable bytes.
            unsafe {
                std::ptr::copy_nonoverlapping(tmp.as_ptr(), buf.stable_mut_ptr(), n);
            }
            // SAFETY: the first `n` bytes were just initialized above.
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
        // SAFETY: `IoBuf::stable_ptr` provides `init` initialized bytes.
        let slice = unsafe { std::slice::from_raw_parts(buf.stable_ptr(), init) };
        let res = match this.offset {
            Some(offset) => {
                let mut f = &this.file.inner;
                let saved = f.stream_position();
                match saved {
                    Ok(pos) => {
                        let out = f.seek(SeekFrom::Start(offset)).and_then(|_| f.write(slice));
                        let _ = f.seek(SeekFrom::Start(pos));
                        out
                    }
                    Err(err) => Err(err),
                }
            }
            None => (&this.file.inner).write(slice),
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
        self.0.open(path).map(File::from_std)
    }
}

/// Reads the entire contents of a file into a byte vector.
pub async fn read(path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
    fs::read(path)
}

/// Writes `contents` to `path`, creating or truncating it.
pub async fn write(path: impl AsRef<Path>, contents: impl AsRef<[u8]>) -> io::Result<()> {
    fs::write(path, contents)
}

/// Returns metadata for `path`.
pub async fn metadata(path: impl AsRef<Path>) -> io::Result<fs::Metadata> {
    fs::metadata(path)
}

/// Removes a file from the filesystem.
pub async fn remove_file(path: impl AsRef<Path>) -> io::Result<()> {
    fs::remove_file(path)
}

/// Creates a new, empty directory at `path`.
pub async fn create_dir(path: impl AsRef<Path>) -> io::Result<()> {
    fs::create_dir(path)
}

/// Recursively creates a directory and all of its missing parents.
pub async fn create_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    fs::create_dir_all(path)
}

/// Removes an empty directory.
pub async fn remove_dir(path: impl AsRef<Path>) -> io::Result<()> {
    fs::remove_dir(path)
}

/// Removes a directory and all of its contents.
pub async fn remove_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    fs::remove_dir_all(path)
}

/// Renames a file or directory.
pub async fn rename(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    fs::rename(from, to)
}

/// Copies a file from `from` to `to`.
pub async fn copy(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<u64> {
    fs::copy(from, to)
}
