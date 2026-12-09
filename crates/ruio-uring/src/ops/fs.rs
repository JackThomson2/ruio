//! File and file-system operations.
//!
//! The kernel copies a path when it takes the entry, and resolves paths
//! against plain descriptors only: none of these take a direct descriptor
//! for a directory. Most run in an io-wq worker, since the calls they stand
//! for can block: open when a lookup needs I/O; statx, fsync, fallocate,
//! ftruncate, unlink, rename, mkdir, link, symlink and sync_file_range
//! always; and fadvise when the advice is about the pages of a range, which
//! it reads or drops there, rather than about how the file will be read.

use std::ffi::CString;
use std::io;
use std::mem;
use std::os::fd::{IntoRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::Arc;

use ruio_sys as sys;

use super::{Install, Read};
use crate::buf::{BufResult, IoBufMut};
use crate::{Completion, Descriptor, DirectFd, Driver, Fd, Operation, PolledFd};

mod vectored;

pub use vectored::{ReadV, ReadVFixed, WriteV, WriteVFixed};

/// A path as the kernel reads it, ending in a nul byte.
fn c_path(path: &Path) -> io::Result<CString> {
    CString::new(path.as_os_str().as_bytes()).map_err(|_| path_nul_error())
}

fn path_nul_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "a path cannot contain a nul byte",
    )
}

/// Where the kernel reads a path from.
fn path_addr(path: &CString) -> u64 {
    path.as_ptr().expose_provenance() as u64
}

// SAFETY: an all-zero open_how asks for a read-only open with normal lookup.
static READ_ONLY: libc::open_how = unsafe { mem::zeroed() };
static READ_CLOEXEC: libc::open_how = {
    let mut how = READ_ONLY;
    how.flags = libc::O_CLOEXEC as u64;
    how
};

/// Reusable pathname storage for [`OpenAt`] requests.
///
/// A request keeps its pathname alive even if this storage is reused or
/// dropped. An overlapping request, or a name too long for the kernel,
/// gets private storage rather than growing or overwriting the lent buffer.
#[derive(Debug, Default)]
pub struct OpenPath {
    buf: Arc<Vec<u8>>,
}

impl OpenPath {
    /// Creates empty pathname storage that grows as needed.
    pub fn new() -> Self {
        Self::default()
    }

    /// Makes a read-only open as in [`OpenAt::new`], reusing storage if free.
    ///
    /// # Errors
    ///
    /// `InvalidInput` if the path contains a nul byte, or `OutOfMemory` if
    /// the reusable buffer cannot grow.
    pub fn open(&mut self, path: impl AsRef<Path>) -> io::Result<OpenAt> {
        self.at(libc::AT_FDCWD, path)
    }

    /// Makes a read-only open as in [`OpenAt::at`], reusing storage if free.
    ///
    /// # Errors
    ///
    /// As for [`OpenPath::open`].
    pub fn at(&mut self, dir: RawFd, path: impl AsRef<Path>) -> io::Result<OpenAt> {
        let path = path.as_ref();
        let bytes = path.as_os_str().as_bytes();
        if bytes.len() < libc::PATH_MAX as usize
            && let Some(buf) = Arc::get_mut(&mut self.buf)
        {
            if bytes.contains(&0) {
                return Err(path_nul_error());
            }
            buf.clear();
            buf.try_reserve(bytes.len() + 1)
                .map_err(|_| io::ErrorKind::OutOfMemory)?;
            buf.extend_from_slice(bytes);
            buf.push(0);
            let name = OpenName::Shared(Arc::clone(&self.buf));
            return Ok(OpenAt::with_path(dir, name));
        }
        OpenAt::at(dir, path)
    }
}

#[derive(Debug)]
enum OpenName {
    Owned(CString),
    // Terminated once, with no interior nul. Only OpenPath can write it,
    // and only while no request holds it.
    Shared(Arc<Vec<u8>>),
}

/// Opens a file, like `openat2(2)`.
///
/// The file is a plain descriptor, closed on `exec`, unless
/// [`direct`](OpenAt::direct) asks for a direct descriptor.
#[derive(Debug)]
pub struct OpenAt {
    dir: RawFd,
    // Kept until the final flags say whether the open can create a file.
    mode: u32,
    path: OpenName,
    // None uses the static read-only arguments. Custom arguments are boxed:
    // the SQE must not point into the movable operation.
    how: Option<Box<libc::open_how>>,
    install: Install,
}

impl OpenAt {
    /// Opens `path` for reading, relative to the working directory if it is
    /// relative.
    ///
    /// # Errors
    ///
    /// `InvalidInput` if the path contains a nul byte.
    pub fn new(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::at(libc::AT_FDCWD, path)
    }

    /// Opens `path` for reading, relative to the directory open as `dir`, a
    /// plain descriptor, if it is relative.
    ///
    /// # Errors
    ///
    /// As for [`OpenAt::new`].
    pub fn at(dir: RawFd, path: impl AsRef<Path>) -> io::Result<Self> {
        let path = c_path(path.as_ref())?;
        Ok(Self::with_path(dir, OpenName::Owned(path)))
    }

    fn with_path(dir: RawFd, path: OpenName) -> Self {
        Self {
            dir,
            mode: 0,
            path,
            how: None,
            install: Install::Plain,
        }
    }

    fn custom_how(&mut self) -> &mut libc::open_how {
        self.how.get_or_insert_with(|| Box::new(READ_ONLY))
    }

    /// Sets the `open(2)` flags, such as `O_RDWR | O_CREAT` or `O_DIRECT`.
    /// `O_CLOEXEC` is added for a plain descriptor and ignored for a direct one.
    pub fn flags(mut self, flags: i32) -> Self {
        let flags = flags & !libc::O_CLOEXEC;
        if flags != libc::O_RDONLY || self.how.is_some() {
            self.custom_how().flags = u64::from(flags.cast_unsigned());
        }
        self
    }

    /// Sets the permissions of a file the open creates, before the umask.
    /// An open that cannot create a file, without `O_CREAT` or `O_TMPFILE`,
    /// ignores them, as `openat(2)` does; `openat2(2)` would refuse them.
    pub fn mode(mut self, mode: u32) -> Self {
        self.mode = mode;
        self
    }

    /// Sets how the path resolves, with `RESOLVE_*` flags such as
    /// `RESOLVE_BENEATH`.
    pub fn resolve(mut self, resolve: u64) -> Self {
        if resolve != 0 || self.how.is_some() {
            self.custom_how().resolve = resolve;
        }
        self
    }

    /// Makes the file a direct descriptor, in a free slot of the registered
    /// file table of `driver`'s ring; see [`Socket::direct`](super::Socket::direct).
    pub fn direct(mut self, driver: &Driver) -> Self {
        self.install = Install::Direct(driver.id());
        self
    }

    /// Opens the file in place of `slot` and reads its start into `buf`.
    /// The open and read are linked on the slot's own ring. The kernel
    /// releases the old file as it installs the new one; there is no
    /// intervening close request or wait to learn the descriptor number.
    ///
    /// Returns the same slot, now owning the new file, and the number of
    /// bytes read. As for [`Read`], the buffer comes back on error too.
    ///
    /// # Errors
    ///
    /// What the open or read reports, or `EBADF` if the slot's ring is gone.
    /// A failed open cancels the read; it never reads the previous file.
    /// Error and cancellation leave closing the slot to the usual
    /// best-effort drop of a [`DirectFd`].
    pub async fn replace_and_read<B: IoBufMut>(
        self,
        slot: DirectFd,
        buf: B,
    ) -> BufResult<(DirectFd, usize), B> {
        let Some(driver) = slot.driver() else {
            return (Err(io::Error::from_raw_os_error(libc::EBADF)), buf);
        };
        let open = OpenInSlot {
            open: self,
            index: slot.slot(),
        };
        let read = SlotRead {
            read: Read::at(slot.fd(), buf, 0),
            slot,
        };
        // IORING_FEAT_LINKED_FILE is part of the baseline: the read looks
        // up its fixed file when it issues, not when the SQEs are submitted.
        let (opened, (slot, (read, buf))) = driver.op(open).link(driver.op(read)).await;
        (opened.and(read).map(|n| (slot, n)), buf)
    }

    fn arguments(&mut self, plain: bool) -> &libc::open_how {
        let Some(how) = self.how.as_deref_mut() else {
            return if plain { &READ_CLOEXEC } else { &READ_ONLY };
        };
        if plain {
            how.flags |= libc::O_CLOEXEC as u64;
        } else {
            how.flags &= !(libc::O_CLOEXEC as u64);
        }
        let tmpfile = libc::O_TMPFILE as u64;
        let creates = how.flags & libc::O_CREAT as u64 != 0 || how.flags & tmpfile == tmpfile;
        how.mode = if creates { u64::from(self.mode) } else { 0 };
        how
    }

    fn prepare_open(&mut self, sqe: &mut sys::io_uring_sqe, file_index: u32) {
        sqe.opcode = sys::IORING_OP_OPENAT2;
        sqe.fd = self.dir;
        sqe.addr = match &self.path {
            OpenName::Owned(path) => path_addr(path),
            OpenName::Shared(path) => path.as_ptr().expose_provenance() as u64,
        };
        sqe.off = std::ptr::from_ref(self.arguments(file_index == 0)).expose_provenance() as u64;
        sqe.len = mem::size_of::<libc::open_how>() as u32;
        sqe.file_index = file_index;
    }
}

// SAFETY: this operation keeps the pathname and any custom open_how alive
// and in place until the open's one completion. A lent pathname cannot be
// changed while held by the operation, and a shared open_how is static.
unsafe impl Operation for OpenAt {
    type Output = io::Result<Descriptor>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        self.prepare_open(sqe, self.install.file_index());
    }

    fn complete(self, completion: Completion) -> Self::Output {
        completion.result().map(|res| self.install.descriptor(res))
    }
}

/// The destination is already owned by the linked read. A successful
/// open in a specific slot returns zero, not a newly allocated descriptor.
struct OpenInSlot {
    open: OpenAt,
    index: u32,
}

// SAFETY: as for `OpenAt`; only the destination index differs.
unsafe impl Operation for OpenInSlot {
    type Output = io::Result<()>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        self.open.prepare_open(sqe, self.index + 1);
    }

    fn complete(self, completion: Completion) -> Self::Output {
        completion.result().map(drop)
    }
}

/// Keep the slot in the last member of the link: even if the future is
/// dropped, the slot cannot be reused while the kernel can still read it.
struct SlotRead<B> {
    read: Read<B>,
    slot: DirectFd,
}

// SAFETY: `Read` owns the buffer and prepares and completes the only SQE.
unsafe impl<B: IoBufMut> Operation for SlotRead<B> {
    type Output = (DirectFd, BufResult<usize, B>);

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        self.read.prepare(sqe);
    }

    fn complete(self, completion: Completion) -> Self::Output {
        (self.slot, self.read.complete(completion))
    }
}

/// Reads a file's status, like `statx(2)`: by path, or of an open file.
///
/// The kernel takes only plain descriptors, for the file as for a
/// directory.
#[derive(Debug)]
pub struct Statx {
    dir: RawFd,
    path: CString,
    flags: i32,
    mask: u32,
    // Boxed: the kernel writes it when it completes the operation.
    buf: Box<libc::statx>,
}

impl Statx {
    /// The status of the file at `path`, relative to the working directory
    /// if it is relative, following a final symbolic link.
    ///
    /// # Errors
    ///
    /// `InvalidInput` if the path contains a nul byte.
    pub fn new(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::at(libc::AT_FDCWD, path)
    }

    /// The status of the file at `path`, relative to the directory open as
    /// `dir` if it is relative.
    ///
    /// # Errors
    ///
    /// As for [`Statx::new`].
    pub fn at(dir: RawFd, path: impl AsRef<Path>) -> io::Result<Self> {
        Ok(Self::with(dir, c_path(path.as_ref())?, 0))
    }

    /// The status of the file open as `fd`, a plain descriptor.
    pub fn fd(fd: RawFd) -> Self {
        Self::with(fd, CString::default(), libc::AT_EMPTY_PATH)
    }

    fn with(dir: RawFd, path: CString, flags: i32) -> Self {
        Self {
            dir,
            path,
            flags,
            mask: libc::STATX_BASIC_STATS | libc::STATX_BTIME,
            // SAFETY: all zeroes is a valid `statx`.
            buf: Box::new(unsafe { mem::zeroed() }),
        }
    }

    /// Adds `AT_*` flags, such as `AT_SYMLINK_NOFOLLOW`, which reports on a
    /// final symbolic link itself.
    pub fn flags(mut self, flags: i32) -> Self {
        self.flags |= flags;
        self
    }

    /// Asks for the `STATX_*` fields in `mask`, rather than the basic ones
    /// and the birth time. The kernel may fill in more or fewer, and says
    /// which in `stx_mask`.
    pub fn mask(mut self, mask: u32) -> Self {
        self.mask = mask;
        self
    }
}

// SAFETY: the entry points to the path and to the boxed buffer, which the
// operation owns and which stay put when it moves; the kernel writes the
// buffer before completing. A statx posts one completion.
unsafe impl Operation for Statx {
    type Output = io::Result<Box<libc::statx>>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        sqe.opcode = sys::IORING_OP_STATX;
        sqe.fd = self.dir;
        sqe.addr = path_addr(&self.path);
        sqe.off = (&raw mut *self.buf).expose_provenance() as u64;
        sqe.len = self.mask;
        sqe.op_flags = self.flags.cast_unsigned();
    }

    fn complete(self, completion: Completion) -> Self::Output {
        completion.result().map(|_| self.buf)
    }
}

/// Flushes a file to its device, like `fsync(2)`, or `fdatasync(2)` with
/// [`data_only`](Fsync::data_only).
#[derive(Debug)]
pub struct Fsync {
    fd: Fd,
    flags: u32,
}

impl Fsync {
    /// Flushes the data and metadata of the file open as `fd`.
    pub fn new(fd: impl Into<Fd>) -> Self {
        Self {
            fd: fd.into(),
            flags: 0,
        }
    }

    /// Flushes the data and only the metadata needed to read it back, such
    /// as the file's length but not its times.
    pub fn data_only(mut self) -> Self {
        self.flags |= sys::IORING_FSYNC_DATASYNC;
        self
    }
}

// SAFETY: the entry points to no memory, and an fsync posts one completion.
unsafe impl Operation for Fsync {
    type Output = io::Result<()>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        sqe.opcode = sys::IORING_OP_FSYNC;
        self.fd.apply(sqe);
        sqe.op_flags = self.flags;
    }

    fn complete(self, completion: Completion) -> Self::Output {
        completion.result().map(drop)
    }
}

/// Allocates space for a range of a file, like `fallocate(2)`; with a mode,
/// it can also punch holes or zero ranges.
#[derive(Debug)]
pub struct Fallocate {
    fd: Fd,
    mode: i32,
    offset: u64,
    len: u64,
}

impl Fallocate {
    /// Allocates `len` bytes of the file open as `fd` from `offset`,
    /// growing it if they reach past its end.
    pub fn new(fd: impl Into<Fd>, offset: u64, len: u64) -> Self {
        Self {
            fd: fd.into(),
            mode: 0,
            offset,
            len,
        }
    }

    /// Sets the `FALLOC_FL_*` mode, such as `FALLOC_FL_KEEP_SIZE`.
    pub fn mode(mut self, mode: i32) -> Self {
        self.mode = mode;
        self
    }
}

// SAFETY: the entry points to no memory, and a fallocate posts one
// completion.
unsafe impl Operation for Fallocate {
    type Output = io::Result<()>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        sqe.opcode = sys::IORING_OP_FALLOCATE;
        self.fd.apply(sqe);
        sqe.off = self.offset;
        sqe.addr = self.len;
        sqe.len = self.mode.cast_unsigned();
    }

    fn complete(self, completion: Completion) -> Self::Output {
        completion.result().map(drop)
    }
}

/// Sets a file's length, like `ftruncate(2)`, cutting it short or padding it
/// with zeroes.
#[derive(Debug)]
pub struct Ftruncate {
    fd: Fd,
    len: u64,
}

impl Ftruncate {
    /// Makes the file open as `fd` `len` bytes long.
    pub fn new(fd: impl Into<Fd>, len: u64) -> Self {
        Self { fd: fd.into(), len }
    }
}

// SAFETY: the entry points to no memory, and an ftruncate posts one
// completion.
unsafe impl Operation for Ftruncate {
    type Output = io::Result<()>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        sqe.opcode = sys::IORING_OP_FTRUNCATE;
        self.fd.apply(sqe);
        sqe.off = self.len;
    }

    fn complete(self, completion: Completion) -> Self::Output {
        completion.result().map(drop)
    }
}

/// Removes a name from the file system, like `unlinkat(2)`: a file's, or
/// with [`directory`](UnlinkAt::directory) an empty directory's.
#[derive(Debug)]
pub struct UnlinkAt {
    dir: RawFd,
    path: CString,
    flags: i32,
}

impl UnlinkAt {
    /// Removes `path`, relative to the working directory if it is relative.
    ///
    /// # Errors
    ///
    /// `InvalidInput` if the path contains a nul byte.
    pub fn new(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::at(libc::AT_FDCWD, path)
    }

    /// Removes `path`, relative to the directory open as `dir` if it is
    /// relative.
    ///
    /// # Errors
    ///
    /// As for [`UnlinkAt::new`].
    pub fn at(dir: RawFd, path: impl AsRef<Path>) -> io::Result<Self> {
        Ok(Self {
            dir,
            path: c_path(path.as_ref())?,
            flags: 0,
        })
    }

    /// Removes an empty directory rather than a file (`AT_REMOVEDIR`).
    pub fn directory(mut self) -> Self {
        self.flags |= libc::AT_REMOVEDIR;
        self
    }
}

// SAFETY: the entry points to the path, which the operation owns. An unlink
// posts one completion.
unsafe impl Operation for UnlinkAt {
    type Output = io::Result<()>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        sqe.opcode = sys::IORING_OP_UNLINKAT;
        sqe.fd = self.dir;
        sqe.addr = path_addr(&self.path);
        sqe.op_flags = self.flags.cast_unsigned();
    }

    fn complete(self, completion: Completion) -> Self::Output {
        completion.result().map(drop)
    }
}

/// Makes a directory, like `mkdirat(2)`.
#[derive(Debug)]
pub struct MkdirAt {
    dir: RawFd,
    path: CString,
    mode: u32,
}

impl MkdirAt {
    /// Makes a directory at `path`, relative to the working directory if it
    /// is relative, with permissions `0o777` before the umask.
    ///
    /// # Errors
    ///
    /// `InvalidInput` if the path contains a nul byte.
    pub fn new(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::at(libc::AT_FDCWD, path)
    }

    /// Makes a directory at `path`, relative to the directory open as `dir`
    /// if it is relative.
    ///
    /// # Errors
    ///
    /// As for [`MkdirAt::new`].
    pub fn at(dir: RawFd, path: impl AsRef<Path>) -> io::Result<Self> {
        Ok(Self {
            dir,
            path: c_path(path.as_ref())?,
            mode: 0o777,
        })
    }

    /// Sets the directory's permissions, before the umask.
    pub fn mode(mut self, mode: u32) -> Self {
        self.mode = mode;
        self
    }
}

// SAFETY: the entry points to the path, which the operation owns. A mkdir
// posts one completion.
unsafe impl Operation for MkdirAt {
    type Output = io::Result<()>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        sqe.opcode = sys::IORING_OP_MKDIRAT;
        sqe.fd = self.dir;
        sqe.addr = path_addr(&self.path);
        sqe.len = self.mode;
    }

    fn complete(self, completion: Completion) -> Self::Output {
        completion.result().map(drop)
    }
}

/// Renames a file, like `renameat2(2)`, replacing what the new name names
/// unless [`flags`](RenameAt::flags) say otherwise.
#[derive(Debug)]
pub struct RenameAt {
    old_dir: RawFd,
    old: CString,
    new_dir: RawFd,
    new: CString,
    flags: u32,
}

impl RenameAt {
    /// Renames `from` to `to`, each relative to the working directory if it
    /// is relative.
    ///
    /// # Errors
    ///
    /// `InvalidInput` if a path contains a nul byte.
    pub fn new(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<Self> {
        Self::at(libc::AT_FDCWD, from, libc::AT_FDCWD, to)
    }

    /// Renames `from`, relative to the directory open as `old_dir`, to `to`,
    /// relative to `new_dir`, where they are relative.
    ///
    /// # Errors
    ///
    /// As for [`RenameAt::new`].
    pub fn at(
        old_dir: RawFd,
        from: impl AsRef<Path>,
        new_dir: RawFd,
        to: impl AsRef<Path>,
    ) -> io::Result<Self> {
        Ok(Self {
            old_dir,
            old: c_path(from.as_ref())?,
            new_dir,
            new: c_path(to.as_ref())?,
            flags: 0,
        })
    }

    /// Sets the `RENAME_*` flags, such as `RENAME_NOREPLACE`.
    pub fn flags(mut self, flags: u32) -> Self {
        self.flags = flags;
        self
    }
}

// SAFETY: the entry points to the two paths, which the operation owns. A
// rename posts one completion.
unsafe impl Operation for RenameAt {
    type Output = io::Result<()>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        sqe.opcode = sys::IORING_OP_RENAMEAT;
        sqe.fd = self.old_dir;
        sqe.addr = path_addr(&self.old);
        sqe.off = path_addr(&self.new);
        sqe.len = self.new_dir.cast_unsigned();
        sqe.op_flags = self.flags;
    }

    fn complete(self, completion: Completion) -> Self::Output {
        completion.result().map(drop)
    }
}

/// Makes another name for a file, like `linkat(2)`: a hard link.
#[derive(Debug)]
pub struct LinkAt {
    old_dir: RawFd,
    old: CString,
    new_dir: RawFd,
    new: CString,
    flags: i32,
}

impl LinkAt {
    /// Makes `link` a name for the file at `original`, each relative to the
    /// working directory if it is relative. A symbolic link at `original`
    /// is linked itself, not followed, unless [`flags`](LinkAt::flags) say
    /// so.
    ///
    /// # Errors
    ///
    /// `InvalidInput` if a path contains a nul byte.
    pub fn new(original: impl AsRef<Path>, link: impl AsRef<Path>) -> io::Result<Self> {
        Self::at(libc::AT_FDCWD, original, libc::AT_FDCWD, link)
    }

    /// Makes `link`, relative to the directory open as `new_dir`, a name for
    /// the file at `original`, relative to `old_dir`, where they are
    /// relative.
    ///
    /// # Errors
    ///
    /// As for [`LinkAt::new`].
    pub fn at(
        old_dir: RawFd,
        original: impl AsRef<Path>,
        new_dir: RawFd,
        link: impl AsRef<Path>,
    ) -> io::Result<Self> {
        Ok(Self {
            old_dir,
            old: c_path(original.as_ref())?,
            new_dir,
            new: c_path(link.as_ref())?,
            flags: 0,
        })
    }

    /// Sets the `AT_*` flags: `AT_SYMLINK_FOLLOW` links what a symbolic link
    /// at `original` points to.
    pub fn flags(mut self, flags: i32) -> Self {
        self.flags = flags;
        self
    }
}

// SAFETY: the entry points to the two paths, which the operation owns. A
// link posts one completion.
unsafe impl Operation for LinkAt {
    type Output = io::Result<()>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        sqe.opcode = sys::IORING_OP_LINKAT;
        sqe.fd = self.old_dir;
        sqe.addr = path_addr(&self.old);
        sqe.off = path_addr(&self.new);
        sqe.len = self.new_dir.cast_unsigned();
        sqe.op_flags = self.flags.cast_unsigned();
    }

    fn complete(self, completion: Completion) -> Self::Output {
        completion.result().map(drop)
    }
}

/// Makes a symbolic link, like `symlinkat(2)`.
#[derive(Debug)]
pub struct SymlinkAt {
    dir: RawFd,
    target: CString,
    link: CString,
}

impl SymlinkAt {
    /// Makes `link` a symbolic link to `target`, relative to the working
    /// directory if `link` is relative. The link holds `target` as given,
    /// which need not exist.
    ///
    /// # Errors
    ///
    /// `InvalidInput` if a path contains a nul byte.
    pub fn new(target: impl AsRef<Path>, link: impl AsRef<Path>) -> io::Result<Self> {
        Self::at(target, libc::AT_FDCWD, link)
    }

    /// Makes `link`, relative to the directory open as `dir` if it is
    /// relative, a symbolic link to `target`.
    ///
    /// # Errors
    ///
    /// As for [`SymlinkAt::new`].
    pub fn at(target: impl AsRef<Path>, dir: RawFd, link: impl AsRef<Path>) -> io::Result<Self> {
        Ok(Self {
            dir,
            target: c_path(target.as_ref())?,
            link: c_path(link.as_ref())?,
        })
    }
}

// SAFETY: the entry points to the two paths, which the operation owns. A
// symlink posts one completion.
unsafe impl Operation for SymlinkAt {
    type Output = io::Result<()>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        sqe.opcode = sys::IORING_OP_SYMLINKAT;
        sqe.fd = self.dir;
        sqe.addr = path_addr(&self.target);
        sqe.off = path_addr(&self.link);
    }

    fn complete(self, completion: Completion) -> Self::Output {
        completion.result().map(drop)
    }
}

/// Writes back the dirty pages of a range of a file, like
/// `sync_file_range(2)`: the data alone, with nothing said about the file's
/// metadata, so it does not promise the data can be found after a crash as
/// [`Fsync`] does. It is for pacing writes: a file written in bulk fills
/// the page cache until the kernel writes back whatever it chooses, and
/// syncing each range as it is written keeps the dirty pages few.
///
/// It waits for write-back of the range already in flight, starts
/// write-back of its dirty pages, and waits for that to finish, unless
/// [`flags`](SyncFileRange::flags) pick fewer of the three.
#[derive(Debug)]
pub struct SyncFileRange {
    fd: Fd,
    offset: u64,
    len: u32,
    flags: u32,
}

impl SyncFileRange {
    /// Writes back `len` bytes of the file open as `fd` from `offset`, or
    /// through the end of the file if `len` is 0. The kernel takes the
    /// length in 32 bits; a longer range takes more than one operation.
    pub fn new(fd: impl Into<Fd>, offset: u64, len: u32) -> Self {
        Self {
            fd: fd.into(),
            offset,
            len,
            flags: libc::SYNC_FILE_RANGE_WAIT_BEFORE
                | libc::SYNC_FILE_RANGE_WRITE
                | libc::SYNC_FILE_RANGE_WAIT_AFTER,
        }
    }

    /// Sets the `SYNC_FILE_RANGE_*` flags: `WAIT_BEFORE`, `WRITE` and
    /// `WAIT_AFTER`, in any combination. `WRITE` alone starts write-back
    /// without waiting for it.
    pub fn flags(mut self, flags: u32) -> Self {
        self.flags = flags;
        self
    }
}

// SAFETY: the entry points to no memory, and a sync posts one completion.
unsafe impl Operation for SyncFileRange {
    type Output = io::Result<()>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        sqe.opcode = sys::IORING_OP_SYNC_FILE_RANGE;
        self.fd.apply(sqe);
        sqe.off = self.offset;
        sqe.len = self.len;
        sqe.op_flags = self.flags;
    }

    fn complete(self, completion: Completion) -> Self::Output {
        completion.result().map(drop)
    }
}

/// Tells the kernel how a range of a file will be used, like
/// `posix_fadvise(2)`: read in order or at random, soon, or not again.
///
/// `POSIX_FADV_WILLNEED` starts reading the range into the page cache, and
/// `POSIX_FADV_DONTNEED` drops its clean pages from the cache; those two
/// run in an io-wq worker. `NORMAL`, `SEQUENTIAL` and `RANDOM` set how far
/// the kernel reads ahead, on the file rather than the range, and
/// complete on the ring.
#[derive(Debug)]
pub struct Fadvise {
    fd: Fd,
    offset: u64,
    len: u64,
    advice: i32,
}

impl Fadvise {
    /// Gives `advice`, a `POSIX_FADV_*` value, about `len` bytes of the
    /// file open as `fd` from `offset`, or through the end of the file if
    /// `len` is 0.
    pub fn new(fd: impl Into<Fd>, offset: u64, len: u64, advice: i32) -> Self {
        Self {
            fd: fd.into(),
            offset,
            len,
            advice,
        }
    }
}

// SAFETY: the entry points to no memory, and advice posts one completion.
unsafe impl Operation for Fadvise {
    type Output = io::Result<()>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        sqe.opcode = sys::IORING_OP_FADVISE;
        self.fd.apply(sqe);
        sqe.off = self.offset;
        sqe.addr = self.len;
        sqe.op_flags = self.advice.cast_unsigned();
    }

    fn complete(self, completion: Completion) -> Self::Output {
        completion.result().map(drop)
    }
}

/// Closes a plain descriptor, like `close(2)`, reporting what closing it
/// found, such as an error writing back data.
///
/// The operation owns the descriptor. Once the kernel has the entry the
/// descriptor is the kernel's to close, whatever the result says; dropped
/// before that, the operation closes it as dropping an [`OwnedFd`] does. A
/// direct descriptor closes with [`DirectFd::close`](crate::DirectFd::close).
#[derive(Debug)]
pub struct Close {
    /// Taken when the entry is prepared.
    fd: Option<OwnedFd>,
    raw: RawFd,
}

impl Close {
    /// Closes `fd`.
    pub fn new(fd: OwnedFd) -> Self {
        Self {
            fd: Some(fd),
            raw: -1,
        }
    }
}

// SAFETY: the entry points to no memory, and a close posts one completion.
unsafe impl Operation for Close {
    type Output = io::Result<()>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        // From here the kernel closes the descriptor: dropping the operation
        // must not close the number again, which could by then name another
        // file.
        if let Some(fd) = self.fd.take() {
            self.raw = fd.into_raw_fd();
        }
        sqe.opcode = sys::IORING_OP_CLOSE;
        sqe.fd = self.raw;
    }

    fn complete(self, completion: Completion) -> Self::Output {
        completion.result().map(drop)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(operation: &mut impl Operation) -> sys::io_uring_sqe {
        let mut sqe = sys::io_uring_sqe::default();
        operation.prepare(&mut sqe);
        sqe
    }

    /// What `fsync` and `fdatasync` do differs only on the device, where a
    /// test cannot see it; the entry shows which the kernel is asked for.
    #[test]
    fn a_data_only_fsync_asks_for_datasync() {
        let sqe = entry(&mut Fsync::new(3));
        assert_eq!((sqe.opcode, sqe.op_flags), (sys::IORING_OP_FSYNC, 0));
        let sqe = entry(&mut Fsync::new(3).data_only());
        assert_eq!(sqe.op_flags, sys::IORING_FSYNC_DATASYNC);
    }

    /// Whether a range sync waits is likewise invisible to a test; the entry
    /// shows that it waits on both sides of the write-back by default.
    #[test]
    fn a_range_sync_waits_before_and_after_by_default() {
        let sqe = entry(&mut SyncFileRange::new(3, 4096, 8192));
        assert_eq!(sqe.opcode, sys::IORING_OP_SYNC_FILE_RANGE);
        assert_eq!((sqe.fd, sqe.off, sqe.len), (3, 4096, 8192));
        assert_eq!(sqe.op_flags, 1 | 2 | 4);
        let mut write = SyncFileRange::new(3, 0, 0).flags(libc::SYNC_FILE_RANGE_WRITE);
        assert_eq!(entry(&mut write).op_flags, 2);
    }
}

/// Puts a plain descriptor into a free slot of the polled ring's file table
/// (`IORING_OP_FILES_UPDATE` with `IORING_FILE_INDEX_ALLOC`): what
/// [`Driver::install_polled`] runs. The output is the slot, as a
/// [`PolledFd`].
#[derive(Debug)]
pub struct InstallPolled {
    /// The ID of the driver whose polled ring takes the file.
    ring: u64,
    /// Boxed: the kernel reads the descriptor from it as it takes the
    /// entry, and writes the slot it chose back as it completes.
    fds: Box<[i32; 1]>,
}

impl InstallPolled {
    /// Installs the file open as `fd` into the polled ring of the driver
    /// with ID `ring`.
    pub(crate) fn new(ring: u64, fd: RawFd) -> Self {
        Self {
            ring,
            fds: Box::new([fd]),
        }
    }
}

// SAFETY: the entry points to the boxed array, which the operation owns and
// which stays put when it moves; the kernel writes it before completing. An
// update posts one completion.
unsafe impl Operation for InstallPolled {
    type Output = io::Result<PolledFd>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        sqe.opcode = sys::IORING_OP_FILES_UPDATE;
        sqe.addr = (&raw mut *self.fds).expose_provenance() as u64;
        sqe.len = 1;
        sqe.off = u64::from(sys::IORING_FILE_INDEX_ALLOC);
    }

    fn complete(self, completion: Completion) -> Self::Output {
        completion.result()?;
        // The kernel wrote the slot where the descriptor was.
        let slot = u32::try_from(self.fds[0])
            .map_err(|_| io::Error::other("the kernel reported no slot for the file"))?;
        Ok(PolledFd::new(self.ring, slot))
    }

    #[inline]
    fn polled(&self) -> bool {
        true
    }
}

/// Closes a slot of the registered file table: what
/// [`DirectFd::close`](crate::DirectFd::close) runs.
#[derive(Debug)]
pub(crate) struct CloseSlot(pub(crate) u32);

// SAFETY: the entry points to no memory, and a close posts one completion.
unsafe impl Operation for CloseSlot {
    type Output = io::Result<()>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        sqe.opcode = sys::IORING_OP_CLOSE;
        sqe.file_index = self.0 + 1;
    }

    fn complete(self, completion: Completion) -> Self::Output {
        completion.result().map(drop)
    }
}
