//! Child processes: spawning them, with pipes to their standard streams,
//! and waiting for them on the port.
//!
//! This is ruio's `process` on the I/O completion port engine, under the
//! names and with the signatures it has on io_uring, so that code written
//! to it builds for both, but for what Linux alone has: signals, pidfds and
//! process groups, users and groups, `arg0` and `pre_exec`. Windows has
//! [`creation_flags`](Command::creation_flags) and
//! [`raw_arg`](Command::raw_arg) instead.
//!
//! [`Command`] builds a process as the standard library's does, and spawns
//! it the same way, with `CreateProcessW`. The [`Child`] holds the
//! process's handle, which names it and no other for as long as the
//! `Child` lives, so killing it never reaches another process that took
//! its number; a process that has exited leaves nothing behind to reap
//! once its last handle closes.
//!
//! [`Child::wait`] waits on the port of the thread that polls it for the
//! process's handle to be signaled on exit. The port receives a native
//! wait packet or, where those packets are unavailable, a signal relayed
//! by the Windows thread pool. No executor thread blocks. Dropping a wait
//! cancels its registration and leaves the exit status for the next wait.
//! Off-runtime, waits for a running child and for its pipes can use the
//! port selected by [`set_foreign_handle_port`](crate::io::set_foreign_handle_port).
//! With no live port they fail with [`io::ErrorKind::Unsupported`]. The
//! separate foreign reactor takes sockets alone.
//!
//! The pipes, [`ChildStdin`], [`ChildStdout`] and [`ChildStderr`], implement
//! [`AsyncRead`] and [`AsyncWrite`]. The parent's ends are opened for
//! overlapped I/O, as the standard library opens them, and no port has
//! them. A pipe gives no sign that it has data, or room, short of an
//! operation that completes, so each keeps a read, or a write, of its own in
//! flight, with a buffer of 64 KiB, as mio's pipes do: a read takes what the
//! pipe's read brought, with no call to the system unless the next read is
//! to start. A write copies bytes into the pipe's buffer and starts
//! writing them. The next write or [`ChildStdin::poll_flush`] waits for
//! completion and reports a deferred error. A pending pipe operation
//! waits on the current or foreign handle port. Each transfer that moves
//! data spends a step of the task's budget ([`coop`](crate::coop)), so a
//! pipe a child keeps full cannot hold up the runtime's other tasks.
//!
//! The pipes read into and write from owned buffers, and also, through
//! their poll methods, [`ChildStdout::poll_read`] and
//! [`ChildStdin::poll_write`] among them, into and from the caller's own,
//! as the portable sockets do: what an adapter to the poll-based I/O traits
//! reads and writes through. A poll method that waits keeps its wait in the
//! pipe until it is polled again.
//!
//! A `Child` and every future here are `Send`, so code whose futures must
//! be, such as `async_trait`'s, can hold them, and a task can move between
//! cores with them; the pipes are `Send` and `Sync`.
//!
//! ```
//! # ruio::Runtime::new().unwrap().block_on(async {
//! use std::process::Stdio;
//!
//! use ruio::io::AsyncRead;
//! use ruio::process::Command;
//!
//! let mut child = Command::new("cmd")
//!     .args(["/d", "/c", "echo", "hello"])
//!     .stdout(Stdio::piped())
//!     .kill_on_drop(true)
//!     .spawn()?;
//! let stdout = child.stdout.take().unwrap();
//! let (read, out) = stdout.read_to_end(Vec::new()).await;
//! read?;
//! assert_eq!(out, b"hello\r\n");
//! assert!(child.wait().await?.success());
//! # Ok::<(), std::io::Error>(())
//! # }).unwrap();
//! ```
//!
//! ```
//! fn assert_send<T: Send>(_: &T) {}
//!
//! async fn waits(child: &mut ruio::process::Child) -> std::io::Result<()> {
//!     let wait = child.wait();
//!     assert_send(&wait);
//!     wait.await.map(drop)
//! }
//! ```

use std::ffi::OsStr;
use std::fmt;
use std::future::poll_fn;
use std::io::{self, IoSlice};
use std::mem::MaybeUninit;
use std::os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, OwnedHandle, RawHandle};
use std::os::windows::process::CommandExt;
use std::process::ExitStatus;
use std::ptr;
use std::task::{Context, Poll};

use ruio_iocp::portable::{HandleWait, Pipe};

use crate::buf::{IoBuf, IoBufMut};
use crate::io::{
    AsyncRead, AsyncWrite, Nonblocking, PortableRead, PortableWrite, READABLE, WRITABLE, Wait,
};

#[path = "../../shared/process/command.rs"]
mod command;
pub use command::Command;

impl Command {
    /// Adds `arg` to the command line as it is, with no quoting, as the
    /// standard library's [`CommandExt::raw_arg`] does: for a program that
    /// reads its command line its own way, as `cmd.exe` does.
    pub fn raw_arg(&mut self, arg: impl AsRef<OsStr>) -> &mut Self {
        self.std.raw_arg(arg);
        self
    }

    /// Sets the flags `CreateProcessW` takes, as the standard library's
    /// [`CommandExt::creation_flags`] does: `CREATE_NO_WINDOW`,
    /// `0x0800_0000`, to run a console program with no console window, say,
    /// or `CREATE_NEW_PROCESS_GROUP`, `0x200`, to put the child in a group
    /// of its own, which the console's Ctrl+C does not reach.
    pub fn creation_flags(&mut self, flags: u32) -> &mut Self {
        self.std.creation_flags(flags);
        self
    }

    /// Spawns the child, as the standard library does.
    ///
    /// # Errors
    ///
    /// What spawning reports, such as `NotFound` for a program that is not
    /// there.
    pub fn spawn(&mut self) -> io::Result<Child> {
        let mut child = self.std.spawn()?;
        Ok(Child {
            stdin: child.stdin.take().map(ChildStdin::from_std),
            stdout: child.stdout.take().map(ChildStdout::from_std),
            stderr: child.stderr.take().map(ChildStderr::from_std),
            std: child,
            status: None,
            kill_on_drop: self.kill_on_drop,
        })
    }
}

/// A spawned child process, which [`Command::spawn`] makes.
///
/// [`wait`](Child::wait) waits for it on the port, and keeps its status,
/// after which it can be waited for again, to the same status. Dropping it
/// before then leaves the child to run, unless
/// [`kill_on_drop`](Command::kill_on_drop) says otherwise.
pub struct Child {
    /// The standard library's child, whose handle names the process, and
    /// whose pipes have been taken.
    std: std::process::Child,
    /// The status, once the child has been found to have exited.
    status: Option<ExitStatus>,
    kill_on_drop: bool,
    /// The writing end of the pipe to the child's standard input, if it was
    /// piped.
    pub stdin: Option<ChildStdin>,
    /// The reading end of the pipe from the child's standard output, if it
    /// was piped.
    pub stdout: Option<ChildStdout>,
    /// The reading end of the pipe from the child's standard error, if it
    /// was piped.
    pub stderr: Option<ChildStderr>,
}

impl Child {
    /// The child's process ID, until its status is known, as on Linux,
    /// where a child reaped gives its number up. Here the number stays the
    /// child's for as long as the `Child` holds its handle.
    pub fn id(&self) -> Option<u32> {
        self.status.is_none().then(|| self.std.id())
    }

    /// Waits for the child to exit; the status, once known, is kept, and
    /// waiting again returns it. The pipe to the child's standard input is
    /// closed first, as the standard library closes it, so that a child
    /// that reads its input to the end can get there.
    ///
    /// The wait runs on the current or foreign handle port, for the
    /// process's handle to be signaled; a wait dropped before it completes
    /// leaves the status to the next.
    ///
    /// # Errors
    ///
    /// What the system reports for the process, or `Unsupported` when the
    /// child is still running and no live port is available for its wait.
    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        if let Some(status) = self.status {
            return Ok(status);
        }
        drop(self.stdin.take());
        let mut wait = HandleWait::new();
        loop {
            if let Some(status) = self.try_wait()? {
                return Ok(status);
            }
            let process = self.std.as_handle();
            poll_fn(|cx| wait.poll_wait(cx, process)).await?;
        }
    }

    /// The child's status if it has exited, and `None` if it is still
    /// running, without waiting.
    ///
    /// # Errors
    ///
    /// What the system reports for the process.
    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        if let Some(status) = self.status {
            return Ok(Some(status));
        }
        self.status = self.std.try_wait()?;
        Ok(self.status)
    }

    /// Terminates the child, with `TerminateProcess`, whose exit code it
    /// then has is 1, without waiting for it to exit; nothing, if it has
    /// exited already. What the child started runs on.
    ///
    /// # Errors
    ///
    /// What `TerminateProcess` reports.
    pub fn start_kill(&mut self) -> io::Result<()> {
        if self.status.is_some() {
            return Ok(());
        }
        self.std.kill()
    }

    /// Kills the child, as [`start_kill`](Child::start_kill) does, and waits
    /// for it, as [`wait`](Child::wait) does.
    ///
    /// # Errors
    ///
    /// As for the two.
    pub async fn kill(&mut self) -> io::Result<()> {
        self.start_kill()?;
        self.wait().await.map(drop)
    }
}

impl Drop for Child {
    fn drop(&mut self) {
        if self.kill_on_drop && self.status.is_none() {
            let _ = self.std.kill();
        }
    }
}

/// The process's handle, which names the child and no other process for as
/// long as the `Child` lives.
impl AsHandle for Child {
    fn as_handle(&self) -> BorrowedHandle<'_> {
        self.std.as_handle()
    }
}

impl AsRawHandle for Child {
    fn as_raw_handle(&self) -> RawHandle {
        self.std.as_raw_handle()
    }
}

impl fmt::Debug for Child {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Child")
            .field("pid", &self.std.id())
            .field("status", &self.status)
            .field("stdin", &self.stdin)
            .field("stdout", &self.stdout)
            .field("stderr", &self.stderr)
            .finish_non_exhaustive()
    }
}

/// Writes to a child's standard input, with writes started at once, each of
/// a copy of up to 64 KiB of the caller's bytes, that wait on the port of
/// the thread polling them only while the last is in flight; [`AsyncWrite`]
/// writes it all, and the poll methods write from the caller's buffers.
/// Dropping it drains an accepted write through short completions and
/// closes the pipe after the write finishes or fails. To observe errors,
/// flush before drop and before the thread that issued the I/O exits:
/// Windows can cancel that thread's pending pipe operations on exit.
pub struct ChildStdin {
    /// Withdraw the poll methods' wait before releasing the pipe event.
    wait: Wait,
    pipe: Nonblocking,
}

impl ChildStdin {
    /// Takes over the parent's end of the pipe, which the standard library
    /// opens for overlapped I/O, and no port has.
    fn from_std(stdin: std::process::ChildStdin) -> Self {
        Self {
            wait: Wait::new(),
            pipe: Nonblocking::pipe(Pipe::new(OwnedHandle::from(stdin))),
        }
    }

    /// Writes `buf`'s initialized bytes, or as many as the pipe's buffer
    /// takes, waiting for the last write to finish if it has not.
    pub fn write<B: IoBuf>(&self, buf: B) -> PortableWrite<'_, B> {
        self.pipe.write(buf)
    }

    /// Writes as much of the caller's `buf` as the pipe's buffer takes, as
    /// [`write`](Self::write) does, polled: a write started at once, and if
    /// the last is still in flight, a wait the pipe keeps until it is polled
    /// again, so that the next poll goes on with it.
    ///
    /// A write that takes less than `buf` has filled the pipe's buffer, so
    /// the next one waits for it to be written before it writes. Each write
    /// spends a step of the task's budget ([`coop`](crate::coop)). A write
    /// waits on the current or foreign handle port. The wait of the poll
    /// methods is the pipe's own, which they borrow it mutably to keep; the
    /// owned-buffer writes have their own.
    ///
    /// # Errors
    ///
    /// As for [`try_write`](Self::try_write), and what [`HandleWait::poll_wait`]
    /// reports when a write must wait.
    pub fn poll_write(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        self.pipe.poll_write(cx, buf, &mut self.wait)
    }

    /// Writes as much of the caller's `bufs`, one after the other, as the
    /// pipe's buffer takes; see [`poll_write`](Self::poll_write).
    ///
    /// # Errors
    ///
    /// As for [`poll_write`](Self::poll_write).
    pub fn poll_write_vectored(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.pipe.poll_write_vectored(cx, bufs, &mut self.wait)
    }

    /// Finishes any staged write and reports a deferred write error once.
    /// Success means Windows completed the write, not that the child read
    /// it. The pipe stays open. No handle port is needed if nothing is
    /// pending; abandoning a flush does not cancel the accepted write.
    ///
    /// # Errors
    ///
    /// The write's error, or what [`HandleWait::poll_wait`] reports if a
    /// wait is needed and cannot be armed.
    pub fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.pipe.poll_flush(cx, &mut self.wait)
    }

    /// Writes as much of `buf` as the pipe's buffer takes, up to 64 KiB, by
    /// copying it there and starting a write of it, with no wait:
    /// `WouldBlock` while the last write is in flight.
    ///
    /// # Errors
    ///
    /// `WouldBlock`; what starting the write reports, `BrokenPipe` once
    /// nothing holds the pipe's reading end; and what the last write failed
    /// with, once.
    pub fn try_write(&self, buf: &[u8]) -> io::Result<usize> {
        self.pipe.try_write(buf)
    }

    /// Writes as much of `bufs`, one after the other, as the pipe's buffer
    /// takes, with no wait, as [`try_write`](Self::try_write) does.
    ///
    /// # Errors
    ///
    /// As for [`try_write`](Self::try_write).
    pub fn try_write_vectored(&self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        self.pipe.try_write_vectored(bufs)
    }

    /// Waits for the pipe to be writable: for its last write, if one is in
    /// flight, to have finished, on the current or foreign handle port.
    /// Another writer may start the next first, so a
    /// [`try_write`](Self::try_write) after it can still find no room.
    ///
    /// # Errors
    ///
    /// What [`HandleWait::poll_wait`] reports if a write is in flight.
    pub async fn writable(&self) -> io::Result<()> {
        self.pipe.ready(WRITABLE).await.map(drop)
    }

    /// The pipe's handle, with its write in flight, if one is, cancelled,
    /// so that what it held may not reach the child. To ensure the staged
    /// bytes were written, finish [`poll_flush`](Self::poll_flush) first.
    pub fn into_owned_handle(self) -> OwnedHandle {
        drop(self.wait);
        self.pipe.into_owned_handle()
    }
}

impl AsyncWrite for ChildStdin {
    type Write<'a, B: IoBuf> = PortableWrite<'a, B>;

    #[inline]
    fn write<B: IoBuf>(&self, buf: B) -> Self::Write<'_, B> {
        ChildStdin::write(self, buf)
    }
}

/// Takes over the standard library's end of the pipe, as the `Child` takes
/// its pipes over: opened for overlapped I/O, and associated with no port,
/// as the standard library opens it. It never fails, as it may where the
/// pipe is to be made nonblocking.
impl TryFrom<std::process::ChildStdin> for ChildStdin {
    type Error = io::Error;

    fn try_from(stdin: std::process::ChildStdin) -> io::Result<Self> {
        Ok(Self::from_std(stdin))
    }
}

/// The poll methods of the pipes a child writes to, on their `pipe` and
/// `wait`.
macro_rules! pipe_read_methods {
    () => {
        /// Reads into the caller's `buf` what has arrived, as
        /// [`read`](Self::read) does, polled: a read of what the pipe's read
        /// in flight brought, and if it brought nothing yet, a wait the pipe
        /// keeps until it is polled again, so that the next poll goes on
        /// with it. The first bytes of `buf`, as many as were read, are then
        /// initialized; 0 bytes are read at the end.
        ///
        /// A read that takes less than `buf` has taken all the pipe's read
        /// brought, so the next one waits for the pipe's next read before it
        /// reads. Each read spends a step of the task's budget
        /// ([`coop`](crate::coop)). A read waits on the current or foreign
        /// handle port. The wait of the poll method is the pipe's own, which
        /// it borrows the pipe mutably to keep; the owned-buffer reads have
        /// their own.
        ///
        /// # Errors
        ///
        /// What the pipe's read failed with, and what [`HandleWait::poll_wait`]
        /// reports when a read must wait.
        pub fn poll_read(
            &mut self,
            cx: &mut Context<'_>,
            buf: &mut [MaybeUninit<u8>],
        ) -> Poll<io::Result<usize>> {
            self.pipe.poll_read(cx, buf, &mut self.wait)
        }

        /// Reads into `buf` what the pipe's read in flight has brought, with
        /// no wait, and starts the next read once that is all taken:
        /// `WouldBlock` if nothing has arrived, 0 bytes at the end.
        ///
        /// # Errors
        ///
        /// `WouldBlock`, and what the pipe's read failed with, once.
        pub fn try_read(&self, buf: &mut [u8]) -> io::Result<usize> {
            // SAFETY: the read writes none but initialized bytes, so the
            // bytes stay initialized.
            let buf = unsafe { &mut *(ptr::from_mut(buf) as *mut [MaybeUninit<u8>]) };
            self.pipe.try_read(buf)
        }

        /// Waits for the pipe to be readable: for its read in flight, which
        /// this starts if none is, to have brought data, or the end, which a
        /// read then takes, on the current or foreign handle port. Another
        /// reader may take it first, so a [`try_read`](Self::try_read)
        /// after it can still find nothing.
        ///
        /// # Errors
        ///
        /// What [`HandleWait::poll_wait`] reports if nothing has arrived.
        pub async fn readable(&self) -> io::Result<()> {
            self.pipe.ready(READABLE).await.map(drop)
        }

        /// The pipe's handle, with its read in flight, if one is, cancelled,
        /// and what it brought, not read yet, dropped.
        pub fn into_owned_handle(self) -> OwnedHandle {
            self.pipe.into_owned_handle()
        }
    };
}

/// Reads a child's standard output, with reads of what the pipe's read in
/// flight brought, made at once, that wait on the port of the thread
/// polling them only if nothing has arrived; [`AsyncRead`] reads it to its
/// end, and the poll methods into the caller's buffers.
pub struct ChildStdout {
    pipe: Nonblocking,
    /// The wait of `poll_read`.
    wait: Wait,
}

impl ChildStdout {
    /// Takes over the parent's end of the pipe, which the standard library
    /// opens for overlapped I/O, and no port has.
    fn from_std(stdout: std::process::ChildStdout) -> Self {
        Self {
            pipe: Nonblocking::pipe(Pipe::new(OwnedHandle::from(stdout))),
            wait: Wait::new(),
        }
    }

    /// Reads into `buf`, up to its capacity, what has arrived, waiting for
    /// something to if nothing has; 0 bytes at the end, once the child, and
    /// whatever else holds the pipe, has closed it.
    pub fn read<B: IoBufMut>(&self, buf: B) -> PortableRead<'_, B> {
        self.pipe.read(buf)
    }

    pipe_read_methods!();
}

impl AsyncRead for ChildStdout {
    type Read<'a, B: IoBufMut> = PortableRead<'a, B>;

    #[inline]
    fn read<B: IoBufMut>(&self, buf: B) -> Self::Read<'_, B> {
        ChildStdout::read(self, buf)
    }
}

/// Takes over the standard library's end of the pipe, as
/// [`ChildStdin`]'s conversion does; it never fails.
impl TryFrom<std::process::ChildStdout> for ChildStdout {
    type Error = io::Error;

    fn try_from(stdout: std::process::ChildStdout) -> io::Result<Self> {
        Ok(Self::from_std(stdout))
    }
}

/// Reads a child's standard error, as [`ChildStdout`] reads its output.
pub struct ChildStderr {
    pipe: Nonblocking,
    /// The wait of `poll_read`.
    wait: Wait,
}

impl ChildStderr {
    /// Takes over the parent's end of the pipe, which the standard library
    /// opens for overlapped I/O, and no port has.
    fn from_std(stderr: std::process::ChildStderr) -> Self {
        Self {
            pipe: Nonblocking::pipe(Pipe::new(OwnedHandle::from(stderr))),
            wait: Wait::new(),
        }
    }

    /// Reads into `buf`, up to its capacity; see [`ChildStdout::read`].
    pub fn read<B: IoBufMut>(&self, buf: B) -> PortableRead<'_, B> {
        self.pipe.read(buf)
    }

    pipe_read_methods!();
}

impl AsyncRead for ChildStderr {
    type Read<'a, B: IoBufMut> = PortableRead<'a, B>;

    #[inline]
    fn read<B: IoBufMut>(&self, buf: B) -> Self::Read<'_, B> {
        ChildStderr::read(self, buf)
    }
}

/// Takes over the standard library's end of the pipe, as
/// [`ChildStdin`]'s conversion does; it never fails.
impl TryFrom<std::process::ChildStderr> for ChildStderr {
    type Error = io::Error;

    fn try_from(stderr: std::process::ChildStderr) -> io::Result<Self> {
        Ok(Self::from_std(stderr))
    }
}

macro_rules! pipe_handle_impls {
    ($($pipe:ident),*) => {$(
        impl AsHandle for $pipe {
            fn as_handle(&self) -> BorrowedHandle<'_> {
                self.pipe.as_pipe().as_handle()
            }
        }

        impl AsRawHandle for $pipe {
            fn as_raw_handle(&self) -> RawHandle {
                self.pipe.as_pipe().as_raw_handle()
            }
        }

        impl fmt::Debug for $pipe {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_struct(stringify!($pipe))
                    .field("handle", &self.pipe.as_pipe().as_raw_handle())
                    .finish()
            }
        }
    )*};
}

pipe_handle_impls!(ChildStdin, ChildStdout, ChildStderr);
