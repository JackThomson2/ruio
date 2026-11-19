//! Basic file I/O on macOS, using the executor's blocking pool.
//!
//! Dropping a future after it submits its job does not cancel the job. A
//! write can still modify the file, and sequential I/O can still advance
//! its position. Each job keeps the file open and uses its own staging
//! bytes; it never accesses the caller's buffer.

use std::fs;
use std::io::{self, Read, Write};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

use crate::buf::{BufResult, IoBuf, IoBufMut};

async fn on_pool<R: Send + 'static>(
    f: impl FnOnce() -> io::Result<R> + Send + 'static,
) -> io::Result<R> {
    crate::spawn_blocking(f).await.map_err(io::Error::other)?
}

/// An open file. Sequential operations share its position; await each in
/// turn if their order matters.
#[derive(Debug)]
pub struct File(Arc<fs::File>);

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

    /// Reads from `offset` into the start of `buf`, up to its capacity,
    /// without changing the file position.
    pub async fn read_at<B: IoBufMut>(&self, buf: B, offset: u64) -> BufResult<usize, B> {
        self.read_inner(buf, Some(offset)).await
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
        let file = self.0.clone();
        let len = buf.bytes_total();
        let result = on_pool(move || {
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

    /// Writes `buf`'s initialized bytes at the file position and advances it.
    pub async fn write<B: IoBuf>(&self, buf: B) -> BufResult<usize, B> {
        self.write_inner(buf, None).await
    }

    async fn write_inner<B: IoBuf>(&self, buf: B, offset: Option<u64>) -> BufResult<usize, B> {
        let file = self.0.clone();
        let len = buf.bytes_init();
        let bytes = if len == 0 {
            Vec::new()
        } else {
            // SAFETY: IoBuf guarantees `len` initialized bytes at this pointer.
            unsafe { std::slice::from_raw_parts(buf.stable_ptr(), len) }.to_vec()
        };
        let result = on_pool(move || match offset {
            Some(offset) => file.write_at(&bytes, offset),
            None => (&*file).write(&bytes),
        })
        .await;
        (result, buf)
    }

    /// Flushes the file's data and metadata to its device.
    pub async fn sync_all(&self) -> io::Result<()> {
        let file = self.0.clone();
        on_pool(move || file.sync_all()).await
    }

    /// Flushes the file's data and the metadata needed to retrieve it.
    pub async fn sync_data(&self) -> io::Result<()> {
        let file = self.0.clone();
        on_pool(move || file.sync_data()).await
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
        on_pool(move || options.open(path).map(|file| File(Arc::new(file)))).await
    }
}
