//! Path operations implemented by the standard library on the blocking pool.

use std::io;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use super::pooled;
use crate::buf::IoBuf;

/// A file's status, as the standard library reports it.
#[derive(Clone, Debug)]
pub struct Metadata(pub(super) std::fs::Metadata);

impl Metadata {
    /// The file's type.
    pub fn file_type(&self) -> FileType {
        FileType(self.0.file_type())
    }

    /// Whether the file is a regular file.
    pub fn is_file(&self) -> bool {
        self.0.is_file()
    }

    /// Whether the file is a directory.
    pub fn is_dir(&self) -> bool {
        self.0.is_dir()
    }

    /// Whether the file is a symbolic link, which a status reports only
    /// when asked not to follow it, as [`symlink_metadata`] does.
    pub fn is_symlink(&self) -> bool {
        self.0.is_symlink()
    }

    /// The file's size in bytes.
    #[expect(
        clippy::len_without_is_empty,
        reason = "as the standard library's `Metadata`, whose size is a length"
    )]
    pub fn len(&self) -> u64 {
        self.0.len()
    }

    /// The file's permissions.
    pub fn permissions(&self) -> std::fs::Permissions {
        self.0.permissions()
    }

    /// When the file was last modified.
    ///
    /// # Errors
    ///
    /// What the standard library reports if the system did not say.
    pub fn modified(&self) -> io::Result<SystemTime> {
        self.0.modified()
    }

    /// When the file was last read.
    ///
    /// # Errors
    ///
    /// As for [`modified`](Metadata::modified).
    pub fn accessed(&self) -> io::Result<SystemTime> {
        self.0.accessed()
    }

    /// When the file was made.
    ///
    /// # Errors
    ///
    /// As for [`modified`](Metadata::modified).
    pub fn created(&self) -> io::Result<SystemTime> {
        self.0.created()
    }
}

/// A file's type. Made by [`Metadata::file_type`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileType(pub(super) std::fs::FileType);

impl FileType {
    /// Whether it is a regular file.
    pub fn is_file(self) -> bool {
        self.0.is_file()
    }

    /// Whether it is a directory.
    pub fn is_dir(self) -> bool {
        self.0.is_dir()
    }

    /// Whether it is a symbolic link.
    pub fn is_symlink(self) -> bool {
        self.0.is_symlink()
    }
}

/// Follows symlinks and returns the target's metadata.
pub async fn metadata(path: impl AsRef<Path>) -> io::Result<Metadata> {
    let path = path.as_ref().to_owned();
    pooled(move || std::fs::metadata(path).map(Metadata)).await
}

/// Returns metadata for the link itself when `path` is a symlink.
pub async fn symlink_metadata(path: impl AsRef<Path>) -> io::Result<Metadata> {
    let path = path.as_ref().to_owned();
    pooled(move || std::fs::symlink_metadata(path).map(Metadata)).await
}

/// Reports whether `path` exists. Errors other than absence are propagated.
pub async fn try_exists(path: impl AsRef<Path>) -> io::Result<bool> {
    let path = path.as_ref().to_owned();
    pooled(move || path.try_exists()).await
}

/// Returns the target stored in a symbolic link, without resolving it.
pub async fn read_link(path: impl AsRef<Path>) -> io::Result<PathBuf> {
    let path = path.as_ref().to_owned();
    pooled(move || std::fs::read_link(path)).await
}

/// Resolves symbolic links and returns the absolute path.
pub async fn canonicalize(path: impl AsRef<Path>) -> io::Result<PathBuf> {
    let path = path.as_ref().to_owned();
    pooled(move || std::fs::canonicalize(path)).await
}

/// Sets the permissions of the file at `path`.
pub async fn set_permissions(path: impl AsRef<Path>, perm: std::fs::Permissions) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    pooled(move || std::fs::set_permissions(path, perm)).await
}

/// Reads a whole file into a new buffer.
pub async fn read(path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
    let path = path.as_ref().to_owned();
    pooled(move || std::fs::read(path)).await
}

/// Reads a whole UTF-8 file; invalid data is an error.
pub async fn read_to_string(path: impl AsRef<Path>) -> io::Result<String> {
    let path = path.as_ref().to_owned();
    pooled(move || std::fs::read_to_string(path)).await
}

/// Copies only initialized bytes; even a thread-local buffer can be written.
pub(super) fn staged<B: IoBuf>(buf: &B, limit: usize) -> Vec<u8> {
    match buf.bytes_init().min(limit) {
        0 => Vec::new(),
        // SAFETY: IoBuf provides len initialized bytes for this borrow.
        len => unsafe { std::slice::from_raw_parts(buf.stable_ptr(), len) }.to_vec(),
    }
}

/// Replaces the contents of `path`, creating the file if necessary.
pub async fn write<B: IoBuf>(path: impl AsRef<Path>, contents: B) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    let bytes = staged(&contents, contents.bytes_init());
    drop(contents);
    pooled(move || std::fs::write(path, bytes)).await
}

/// Removes a file or a symbolic link.
pub async fn remove_file(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    pooled(move || std::fs::remove_file(path)).await
}

/// Removes an empty directory.
pub async fn remove_dir(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    pooled(move || std::fs::remove_dir(path)).await
}

/// Creates a new directory in an existing parent directory.
pub async fn create_dir(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    pooled(move || std::fs::create_dir(path)).await
}

/// Creates a directory, including any missing parents.
pub async fn create_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    pooled(move || std::fs::create_dir_all(path)).await
}

/// Renames `from` to `to`.
pub async fn rename(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    let (from, to) = (from.as_ref().to_owned(), to.as_ref().to_owned());
    pooled(move || std::fs::rename(from, to)).await
}

/// Creates a second name for an existing file.
pub async fn hard_link(original: impl AsRef<Path>, link: impl AsRef<Path>) -> io::Result<()> {
    let (original, link) = (original.as_ref().to_owned(), link.as_ref().to_owned());
    pooled(move || std::fs::hard_link(original, link)).await
}

/// Copies a file and returns the number of bytes copied.
pub async fn copy(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<u64> {
    let (from, to) = (from.as_ref().to_owned(), to.as_ref().to_owned());
    pooled(move || std::fs::copy(from, to)).await
}

/// Removes a directory tree without following symlinks in it.
pub async fn remove_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    pooled(move || std::fs::remove_dir_all(path)).await
}
