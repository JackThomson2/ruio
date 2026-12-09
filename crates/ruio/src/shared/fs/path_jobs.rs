//! Path operations that use the blocking pool on every I/O backend.

use std::io;
use std::path::{Path, PathBuf};

/// Runs one job on the blocking pool. The job's I/O error passes through;
/// a join error, such as a panic in the job, becomes `ErrorKind::Other`.
pub(super) async fn pooled<R: Send + 'static>(
    f: impl FnOnce() -> io::Result<R> + Send + 'static,
) -> io::Result<R> {
    crate::spawn_blocking(f).await.map_err(io::Error::other)?
}

/// Reads where the symbolic link at `path` points, without resolving its
/// target, on the blocking pool.
///
/// # Errors
///
/// What [`std::fs::read_link`] reports.
#[cfg_attr(
    ruio_uring,
    doc = "On Linux this is what `readlink(2)` reports, including `InvalidInput`
if the file is not a symbolic link."
)]
pub async fn read_link(path: impl AsRef<Path>) -> io::Result<PathBuf> {
    let path = path.as_ref().to_owned();
    pooled(move || std::fs::read_link(path)).await
}

/// Returns the absolute path of the file at `path`, with symbolic links
/// followed and `.` and `..` normalized, on the blocking pool.
///
/// # Errors
///
/// What [`std::fs::canonicalize`] reports, such as `NotFound`.
#[cfg_attr(ruio_uring, doc = "On Linux this uses `realpath(3)`.")]
pub async fn canonicalize(path: impl AsRef<Path>) -> io::Result<PathBuf> {
    let path = path.as_ref().to_owned();
    pooled(move || std::fs::canonicalize(path)).await
}

/// Sets the permissions of the file at `path`, on the blocking pool.
/// [`File::set_permissions`](crate::fs::File::set_permissions) sets an
/// open file's.
///
/// # Errors
///
/// What [`std::fs::set_permissions`] reports.
#[cfg_attr(ruio_uring, doc = "On Linux this uses `chmod(2)`.")]
pub async fn set_permissions(path: impl AsRef<Path>, perm: std::fs::Permissions) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    pooled(move || std::fs::set_permissions(path, perm)).await
}

/// Copies the contents and permissions of the file at `from` to `to`,
/// creating or truncating it, on the blocking pool. Returns the number
/// of bytes copied.
#[cfg_attr(
    ruio_uring,
    doc = "
On Linux, `std::fs::copy` can use `copy_file_range(2)`, which lets the
file system share or move the blocks rather than copy them."
)]
///
/// # Errors
///
/// What [`std::fs::copy`] reports.
pub async fn copy(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<u64> {
    let (from, to) = (from.as_ref().to_owned(), to.as_ref().to_owned());
    pooled(move || std::fs::copy(from, to)).await
}

/// Removes the directory at `path` and everything in it, without following
/// symbolic links, in one job on the blocking pool.
#[cfg_attr(
    ruio_uring,
    doc = "
On Linux, the standard library opens each directory by its name in its
parent, so that a link swapped in meanwhile cannot lead the removal out
of the tree. One job walks the whole tree, which is cheaper than an
io-wq hand-off for each of its entries' statx and unlink."
)]
///
/// # Errors
///
/// What [`std::fs::remove_dir_all`] reports, such as `NotFound`.
#[cfg_attr(
    ruio_uring,
    doc = "On Linux this uses `openat(2)`, `getdents64(2)` and `unlinkat(2)`."
)]
pub async fn remove_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    pooled(move || std::fs::remove_dir_all(path)).await
}
