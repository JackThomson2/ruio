//! Child processes: spawning them, with pipes to their standard streams,
//! waiting for them to exit, and signalling them.
//!
//! [`Command`] builds a process as the standard library's does, and spawns
//! it the same way: with `posix_spawn(3)`, a clone that shares the parent's
//! memory until the child execs, unless something only a forked child can
//! do is asked for, [`pre_exec`](Command::pre_exec), a user, a group or a
//! `PATH` of the child's own for a bare program name, which forks. A
//! [`process_group`](Command::process_group) keeps the fast way. The
//! [`Child`] has a pidfd for the process, which names it and no other for
//! as long as the `Child` lives, so signalling it never reaches another
//! process that took its number.
//!
//! A child that leads a session ([`setsid`](Command::setsid)), takes a
//! terminal for it
//! ([`controlling_terminal`](Command::controlling_terminal)), dies with
//! its parent ([`parent_death_signal`](Command::parent_death_signal)) or
//! runs in a class of its own ([`qos`](Command::qos)) is one the standard
//! library could only fork, with a hook: a copy of the page tables of all
//! the parent maps, made on the thread that spawns, which takes
//! milliseconds of a parent of a few hundred megabytes. Such a command ruio
//! spawns itself, with the clone `posix_spawn` makes, whose child does
//! these things before it execs. It spawns what `Command` has seen: the
//! command's streams have to be [`Stdio`]s made as ruio's, and the command
//! one with no `pre_exec` hook, user or group, and with nothing set through
//! [`as_std_mut`](Command::as_std_mut) or before it was made of a standard
//! command. The spawn of any other fails, rather than fork after all.
//!
//! [`Child::wait`] tries to reap the child with a nonblocking `waitid(2)`.
//! Only if the child is still running does it poll the pidfd on the ring,
//! retrying the reap when notified. No thread blocks or handles `SIGCHLD`
//! meanwhile. The poll only reports readiness, so a wait dropped as the
//! child exits, under a timeout say, leaves its status for the next. A
//! child whose `Child` is dropped before it has exited is reaped as it does
//! by a thread that polls the pidfds of such children, started as the first
//! is dropped, so that none lingers as a zombie.
//!
//! [`Child::signal_group`] signals the process group a child leads, as one
//! spawned with `process_group(0)` does, which holds what the child started
//! too: a shell's background jobs, say. It goes through the pidfd, so it
//! reaches that group alone even after the child itself has been reaped,
//! and nothing if the child leads no group. A command spawned with
//! [`kill_on_drop`](Command::kill_on_drop) has its group, if it leads one,
//! and the child killed as the `Child` is dropped.
//!
//! The pipes, [`ChildStdin`], [`ChildStdout`] and [`ChildStderr`], implement
//! [`AsyncRead`] and [`AsyncWrite`]. The parent's ends are nonblocking, which
//! they are alone in being, the child's ends being files of their own: a
//! read or a write is a system call, made at once, which takes what has
//! arrived, or gives what there is room for, without a turn of the ring's
//! loop; only one that finds the pipe empty, or full, waits, for the pipe to
//! be ready, with a poll on the ring of the thread that polls it. A read of
//! an empty pipe through the ring would fail in the kernel first, which then
//! arms a poll of its own and tries again: a request, a failure and a retry
//! where a child that answers at once is read with two system calls. Each
//! read and write that moves data spends a step of the task's budget
//! ([`coop`](crate::coop)), so a pipe a child keeps full cannot hold up the
//! runtime's other tasks.
//!
//! The pipes read into and write from owned buffers, and also, through
//! their poll methods, [`ChildStdout::poll_read`] and
//! [`ChildStdin::poll_write`] among them, into and from the caller's own,
//! with no copy, as the portable sockets do: what an adapter to the
//! poll-based I/O traits reads and writes through. A poll method that waits
//! keeps its wait in the pipe until it is polled again.
//!
//! A `Child` and every future here are `Send`, so code whose futures must
//! be, such as `async_trait`'s, can hold them, and a task can move between
//! cores with them; the pipes are `Send` and `Sync`.
//!
//! ```no_run
//! # ruio::Runtime::new().unwrap().block_on(async {
//! use ruio::io::AsyncRead;
//! use ruio::process::{Command, Stdio};
//!
//! let mut child = Command::new("sh")
//!     .args(["-c", "echo hello; sleep 1 & wait"])
//!     .stdout(Stdio::piped())
//!     .process_group(0)
//!     .kill_on_drop(true)
//!     .spawn()?;
//! let stdout = child.stdout.take().unwrap();
//! let (read, out) = stdout.read_to_end(Vec::new()).await;
//! read?;
//! assert_eq!(out, b"hello\n");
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

use std::fmt;
use std::io::{self, IoSlice};
use std::mem::{ManuallyDrop, MaybeUninit};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::process::ExitStatusExt;
use std::process::ExitStatus;
use std::ptr;
use std::task::{Context, Poll};

use ruio_uring::buf::{IoBuf, IoBufMut};
use ruio_uring::{PortableFd, ReadyWait};

use crate::Qos;
use crate::io::{AsyncRead, AsyncWrite, Kind, Nonblocking, PortableRead, PortableWrite};

#[path = "../../shared/process/command.rs"]
mod command;
mod reaper;
mod spawn;
pub use command::{Command, Stdio};

/// The flag of `pidfd_send_signal(2)` that sends the signal to the process
/// group the pidfd's process leads (Linux 6.9).
const PIDFD_SIGNAL_PROCESS_GROUP: libc::c_uint = 1 << 2;

/// The events a read of a pipe or a wait for child exit waits for.
const READABLE: u32 = libc::POLLIN as u32;

/// The events a write to a pipe waits for.
const WRITABLE: u32 = libc::POLLOUT as u32;

impl Command {
    /// Makes the child the leader of a new session, with `setsid(2)`, if
    /// `setsid` is true: one with no controlling terminal, in which the
    /// child leads a process group as well, so that
    /// [`Child::signal_group`] and [`kill_on_drop`](Self::kill_on_drop)
    /// reach it and what it starts.
    ///
    /// The standard library has a child do this in a
    /// [`pre_exec`](Self::pre_exec) hook, for which it forks. ruio spawns
    /// the child itself instead, without a fork, and can spawn only a
    /// command it has seen whole (see the [module](self)): for any other,
    /// [`spawn`](Self::spawn) fails with `InvalidInput`.
    pub fn setsid(&mut self, setsid: bool) -> &mut Self {
        self.native.lead.session = setsid;
        self
    }

    /// Makes the terminal on the child's standard input the controlling
    /// terminal of the session it leads, with `TIOCSCTTY`, if `take` is
    /// true: for a child spawned with [`setsid`](Self::setsid) on a
    /// terminal, the secondary end of a pseudo-terminal say, which then
    /// gets the terminal's signals and opens it as `/dev/tty`.
    ///
    /// The spawn fails with `EPERM` if the child leads no session, or the
    /// terminal is another session's, and with `ENOTTY` if its standard
    /// input is no terminal. As with [`setsid`](Self::setsid), ruio spawns
    /// the child itself.
    pub fn controlling_terminal(&mut self, take: bool) -> &mut Self {
        self.native.lead.terminal = take;
        self
    }

    /// Has the kernel send the child `signal` as the thread that spawns it
    /// exits, with `PR_SET_PDEATHSIG`, so that the child does not outlive
    /// its parent; zero, as at first, asks for no signal. The thread is
    /// what the kernel takes for the parent: it exits with its process,
    /// but before it too, as a runtime's thread does when the runtime is
    /// dropped. A child whose parent dies as it is spawned does not exec.
    ///
    /// The signal is the child's alone, not what it starts in its turn,
    /// and the kernel forgets it if the child execs a program that runs as
    /// another user or group, a set-user-ID one say. As with
    /// [`setsid`](Self::setsid), ruio spawns the child itself.
    pub fn parent_death_signal(&mut self, signal: i32) -> &mut Self {
        self.native.lead.death_signal = signal;
        self
    }

    /// Runs the child in the quality-of-service class `qos`, and with it
    /// what the child starts: as [`Qos::enter_for_exec`] puts a process in
    /// one, with what the class gives a thread and, at [`Qos::Utility`]
    /// and [`Qos::Background`], a nice value of 10 and 19. A child given
    /// no class runs as the thread that spawns it does.
    ///
    /// As with [`setsid`](Self::setsid), ruio spawns the child itself.
    pub fn qos(&mut self, qos: Qos) -> &mut Self {
        self.native.lead.qos = Some(qos);
        self
    }

    /// Spawns the child, and has its pidfd: as the standard library spawns
    /// it, after which the pidfd is opened, or with a clone of ruio's own,
    /// which the pidfd comes from, if the child is to do what the standard
    /// library would fork for (see the [module](self)).
    ///
    /// # Errors
    ///
    /// What spawning reports, such as `NotFound` for a program that is not
    /// there, and what `pidfd_open(2)` does; a child whose pidfd cannot be
    /// opened is killed and reaped. `InvalidInput` for a command ruio is
    /// to spawn itself and has not seen whole.
    pub fn spawn(&mut self) -> io::Result<Child> {
        let Spawned {
            pid,
            pidfd,
            pipes: [stdin, stdout, stderr],
        } = if self.native.leads() {
            spawn::spawn(self)?
        } else {
            self.spawn_std()?
        };
        let mut spawned = Child {
            pid,
            pidfd: ManuallyDrop::new(PortableFd::new(pidfd)),
            status: None,
            kill_on_drop: self.kill_on_drop,
            stdin: None,
            stdout: None,
            stderr: None,
        };
        // A pipe that cannot be made nonblocking leaves the child to its
        // `Drop`, which reaps it, or has it killed.
        spawned.stdin = stdin.map(ChildStdin::new).transpose()?;
        spawned.stdout = stdout.map(ChildStdout::new).transpose()?;
        spawned.stderr = stderr.map(ChildStderr::new).transpose()?;
        Ok(spawned)
    }

    /// Spawns the child as the standard library does, and opens its pidfd.
    fn spawn_std(&mut self) -> io::Result<Spawned> {
        let mut child = self.std.spawn()?;
        let pid = child.id();
        let pidfd = match pidfd_open(pid) {
            Ok(pidfd) => pidfd,
            Err(err) => {
                // Not to be waited for here, it is not left running either.
                let _ = child.kill();
                let _ = child.wait();
                return Err(err);
            }
        };
        Ok(Spawned {
            pid,
            pidfd,
            pipes: [
                child.stdin.take().map(OwnedFd::from),
                child.stdout.take().map(OwnedFd::from),
                child.stderr.take().map(OwnedFd::from),
            ],
        })
    }
}

/// A child as it was spawned, either way.
struct Spawned {
    pid: u32,
    pidfd: OwnedFd,
    /// The parent's ends of the pipes to the child's standard input, output
    /// and error, blocking still.
    pipes: [Option<OwnedFd>; 3],
}

/// A spawned child process, which [`Command::spawn`] makes.
///
/// [`wait`](Child::wait) reaps it, waiting on the ring if it is still
/// running. Afterwards it can be waited for again, to the same status,
/// and signalled no more.
/// Dropping it before then leaves the child to run, unless
/// [`kill_on_drop`](Command::kill_on_drop) says otherwise; the child is
/// reaped as it exits all the same.
pub struct Child {
    pid: u32,
    /// The pidfd, which names the child and no other process for as long as
    /// it is open. Taken only as the child is dropped.
    pidfd: ManuallyDrop<PortableFd>,
    /// The status, once the child has been reaped.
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
    /// The child's process ID, until it is reaped, when it may name another
    /// process.
    pub fn id(&self) -> Option<u32> {
        self.status.is_none().then_some(self.pid)
    }

    /// The child's pidfd, which names it alone, reaped or not, for as long
    /// as the `Child` lives.
    pub fn pidfd(&self) -> BorrowedFd<'_> {
        self.pidfd.as_fd()
    }

    /// Waits for the child to exit, and reaps it; the status, once known,
    /// is kept, and waiting again returns it. The pipe to the child's
    /// standard input is closed first, as the standard library closes it,
    /// so that a child that reads its input to the end can get there.
    ///
    /// An already exited child needs no ring. If the child is still
    /// running, the wait polls its pidfd on the current thread's ring or,
    /// where no runtime runs, on the foreign ring the embedder set
    /// ([`set_foreign_ring`](crate::uring::set_foreign_ring)). Dropping the
    /// wait before it completes, even as the child exits, leaves the status
    /// for the next wait.
    ///
    /// # Errors
    ///
    /// Errors from `waitid(2)`, including `ECHILD` if something else in the
    /// process reaped the child, with `waitpid(-1)` say, and errors from the
    /// pidfd poll. If the child is still running and neither a current nor
    /// a foreign ring is available, returns `ENOSYS`
    /// ([`io::ErrorKind::Unsupported`]).
    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        if let Some(status) = self.status {
            return Ok(status);
        }
        drop(self.stdin.take());
        loop {
            if let Some(status) = self.try_wait()? {
                return Ok(status);
            }
            // Exit readiness persists, so an exit between try_wait and
            // this poll is seen too. Only try_wait consumes the status.
            self.pidfd.ready(READABLE).await?;
        }
    }

    /// The child's status if it has exited, reaping it, and `None` if it
    /// is still running, without waiting.
    ///
    /// # Errors
    ///
    /// What `waitid(2)` reports, including `ECHILD` if the child was reaped
    /// elsewhere.
    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        if let Some(status) = self.status {
            return Ok(Some(status));
        }
        self.status = reap(self.pidfd.as_raw_fd())?;
        Ok(self.status)
    }

    /// Sends the child `SIGKILL`, without waiting for it to exit; nothing,
    /// if it has exited already.
    ///
    /// # Errors
    ///
    /// What `pidfd_send_signal(2)` reports.
    pub fn start_kill(&mut self) -> io::Result<()> {
        if self.status.is_some() {
            return Ok(());
        }
        match self.signal(libc::SIGKILL) {
            // Exited, and not reaped yet.
            Err(err) if err.raw_os_error() == Some(libc::ESRCH) => Ok(()),
            sent => sent,
        }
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

    /// Sends the child `signal`, through its pidfd, which reaches the child
    /// and no other process that took its number.
    ///
    /// # Errors
    ///
    /// What `pidfd_send_signal(2)` reports: `ESRCH` once the child has
    /// exited.
    pub fn signal(&self, signal: i32) -> io::Result<()> {
        send_signal(&self.pidfd, signal, 0)
    }

    /// Sends `signal` to the process group the child leads, as one spawned
    /// with [`process_group(0)`](Command::process_group) does: the child
    /// and what it started, which joins its group unless it makes its own.
    /// The signal goes through the pidfd, so it reaches that group alone,
    /// even once the child has been reaped and others have its number.
    ///
    /// # Errors
    ///
    /// What `pidfd_send_signal(2)` reports: `ESRCH` if the group has no
    /// process left, or the child leads none, when no process is signalled,
    /// the parent's own group least of all.
    pub fn signal_group(&self, signal: i32) -> io::Result<()> {
        send_signal(&self.pidfd, signal, PIDFD_SIGNAL_PROCESS_GROUP)
    }
}

impl Drop for Child {
    fn drop(&mut self) {
        if self.kill_on_drop {
            // The group first, which it may outlive.
            let _ = self.signal_group(libc::SIGKILL);
            let _ = self.start_kill();
        }
        // SAFETY: taken once, here, and not used again.
        let pidfd = unsafe { ManuallyDrop::take(&mut self.pidfd) };
        match self.status {
            Some(_) => drop(pidfd),
            None => match reap(pidfd.as_raw_fd()) {
                Ok(Some(_)) => drop(pidfd),
                // Reaped as it exits, by a thread that waits for the
                // children dropped before they had: kept open until then.
                Ok(None) => reaper::adopt(pidfd.into_owned_fd()),
                // Reaped by something else.
                Err(_) => drop(pidfd),
            },
        }
    }
}

impl fmt::Debug for Child {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Child")
            .field("pid", &self.pid)
            .field("status", &self.status)
            .field("stdin", &self.stdin)
            .field("stdout", &self.stdout)
            .field("stderr", &self.stderr)
            .finish_non_exhaustive()
    }
}

/// Opens a pidfd for the child with process ID `pid`, which, unreaped,
/// cannot have given its number to another process.
fn pidfd_open(pid: u32) -> io::Result<OwnedFd> {
    let pid =
        libc::pid_t::try_from(pid).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
    // SAFETY: pidfd_open takes a process ID and flags, and touches no memory.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let fd = RawFd::try_from(fd).map_err(|_| io::Error::from(io::ErrorKind::InvalidData))?;
    // SAFETY: the descriptor is new, and nothing else owns it.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

/// Sends `signal` through `pidfd` with `pidfd_send_signal(2)`'s `flags`.
fn send_signal(pidfd: &PortableFd, signal: i32, flags: libc::c_uint) -> io::Result<()> {
    // SAFETY: pidfd_send_signal reads no memory when given no siginfo.
    let sent = unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            pidfd.as_raw_fd(),
            signal,
            ptr::null::<libc::siginfo_t>(),
            flags,
        )
    };
    if sent < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Reaps the child that `pidfd` refers to if it has exited, with its status,
/// or says it has not, without waiting.
fn reap(pidfd: RawFd) -> io::Result<Option<ExitStatus>> {
    let mut info = MaybeUninit::<libc::siginfo_t>::zeroed();
    // SAFETY: waitid writes the one `siginfo_t` it is given.
    let waited = unsafe {
        libc::waitid(
            libc::P_PIDFD,
            pidfd.cast_unsigned(),
            info.as_mut_ptr(),
            libc::WEXITED | libc::WNOHANG,
        )
    };
    if waited < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: zeroed, and written by waitid.
    let info = unsafe { info.assume_init() };
    // A child that has not exited leaves `si_signo` zero.
    if info.si_signo != libc::SIGCHLD {
        return Ok(None);
    }
    // SAFETY: the kernel filled in the fields of a `SIGCHLD`'s `siginfo_t`.
    let status = unsafe { info.si_status() };
    // The status word as `waitpid(2)` encodes it, of an exit, which is all
    // that is waited for.
    let raw = match info.si_code {
        libc::CLD_EXITED => (status & 0xff) << 8,
        libc::CLD_DUMPED => (status & 0x7f) | 0x80,
        _ => status & 0x7f,
    };
    Ok(Some(ExitStatus::from_raw(raw)))
}

/// Writes to a child's standard input, with system calls made at once that
/// wait on the ring of the thread polling them only if the pipe is full;
/// [`AsyncWrite`] writes it all, and the poll methods write from the
/// caller's buffers. Dropping it closes the pipe, after any wait queued for
/// it on a ring, which the child reads as the end of its input.
pub struct ChildStdin {
    pipe: Nonblocking,
    /// The wait of `poll_write` and `poll_write_vectored`.
    wait: ReadyWait,
}

impl ChildStdin {
    /// Takes over the parent's end of the pipe, the writing one, which it
    /// makes nonblocking.
    fn new(pipe: OwnedFd) -> io::Result<Self> {
        Ok(Self {
            pipe: Nonblocking::new(pipe, Kind::Pipe)?,
            wait: ReadyWait::new(),
        })
    }

    /// Writes `buf`'s initialized bytes, or as many as the pipe has room
    /// for, waiting for room if it has none.
    pub fn write<B: IoBuf>(&self, buf: B) -> PortableWrite<'_, B> {
        self.pipe.write(buf)
    }

    /// Writes as much of the caller's `buf` as the pipe has room for, as
    /// [`write`](Self::write) does, polled: a system call made at once, and
    /// if there is no room, a wait the pipe keeps until it is polled again,
    /// so that the next poll goes on with it.
    ///
    /// A write that gives less than `buf` has filled the pipe, so the next
    /// one waits for room before it writes. Each write spends a step of the
    /// task's budget ([`coop`](crate::coop)). A write that finds the pipe
    /// full waits as
    /// [`PortableFd::poll_ready`](crate::uring::PortableFd::poll_ready)
    /// does. The wait of the poll methods is the pipe's own, which they
    /// borrow it mutably to keep; the owned-buffer writes have their own.
    pub fn poll_write(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        self.pipe.poll_write(cx, buf, &mut self.wait)
    }

    /// Writes as much of the caller's `bufs`, one after the other, as the
    /// pipe has room for, with one `writev(2)` of up to 1024 of them; see
    /// [`poll_write`](Self::poll_write).
    pub fn poll_write_vectored(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.pipe.poll_write_vectored(cx, bufs, &mut self.wait)
    }

    /// Writes as much of `buf` as the pipe has room for, with one system
    /// call and no wait: `WouldBlock` if there is none.
    ///
    /// # Errors
    ///
    /// What `write(2)` reports: `BrokenPipe` once nothing holds the pipe's
    /// reading end.
    pub fn try_write(&self, buf: &[u8]) -> io::Result<usize> {
        self.pipe.try_write(buf)
    }

    /// Writes as much of `bufs`, one after the other, as the pipe has room
    /// for, with one system call and no wait: `WouldBlock` if there is none.
    ///
    /// # Errors
    ///
    /// As for [`try_write`](Self::try_write).
    pub fn try_write_vectored(&self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        self.pipe.try_write_vectored(bufs)
    }

    /// Waits for the pipe to be writable: for room, or for its reading end
    /// to have gone, which a write then finds, with a poll on the ring of
    /// the thread polling it. Another writer may take the room first, so a
    /// [`try_write`](Self::try_write) after it can still find none.
    ///
    /// # Errors
    ///
    /// What the kernel reports for the poll.
    pub async fn writable(&self) -> io::Result<()> {
        self.pipe.ready(WRITABLE).await.map(drop)
    }

    /// The pipe's descriptor, blocking again, which then closes as an
    /// [`OwnedFd`] does.
    pub fn into_owned_fd(self) -> OwnedFd {
        self.pipe.into_owned_fd()
    }
}

impl AsyncWrite for ChildStdin {
    type Write<'a, B: IoBuf> = PortableWrite<'a, B>;

    #[inline]
    fn write<B: IoBuf>(&self, buf: B) -> Self::Write<'_, B> {
        ChildStdin::write(self, buf)
    }
}

/// Made nonblocking, as the `Child` makes its pipes.
impl TryFrom<std::process::ChildStdin> for ChildStdin {
    type Error = io::Error;

    fn try_from(stdin: std::process::ChildStdin) -> io::Result<Self> {
        Self::new(stdin.into())
    }
}

/// The poll methods of the pipes a child writes to, on their `pipe` and
/// `wait`.
macro_rules! pipe_read_methods {
    () => {
        /// Reads into the caller's `buf` what has arrived, as
        /// [`read`](Self::read) does, polled: a system call made at once, and
        /// if nothing has arrived, a wait the pipe keeps until it is polled
        /// again, so that the next poll goes on with it. The first bytes of
        /// `buf`, as many as were read, are then initialized; 0 bytes are
        /// read at the end.
        ///
        /// A read that takes less than `buf` has drained the pipe, so the
        /// next one waits for the pipe to be readable before it reads. Each
        /// read spends a step of the task's budget ([`coop`](crate::coop)).
        /// A local bulk reader can yield once after draining a full buffer
        /// before arming a wait, letting another ready pipe or its writer
        /// make progress. A read that still finds the pipe empty waits as
        /// [`PortableFd::poll_ready`](crate::uring::PortableFd::poll_ready)
        /// does. The wait of the poll method is the pipe's own, which it
        /// borrows the pipe mutably to keep; the owned-buffer reads have
        /// their own.
        pub fn poll_read(
            &mut self,
            cx: &mut Context<'_>,
            buf: &mut [MaybeUninit<u8>],
        ) -> Poll<io::Result<usize>> {
            self.wait.poll(&self.pipe, cx, buf)
        }

        /// Reads into `buf` what has arrived, with one system call and no
        /// wait: `WouldBlock` if nothing has, 0 bytes at the end.
        ///
        /// # Errors
        ///
        /// What `read(2)` reports.
        pub fn try_read(&self, buf: &mut [u8]) -> io::Result<usize> {
            // SAFETY: the read writes none but initialized bytes, so the
            // bytes stay initialized.
            let buf = unsafe { &mut *(ptr::from_mut(buf) as *mut [MaybeUninit<u8>]) };
            self.pipe.try_read(buf)
        }

        /// Waits for the pipe to be readable: for data, or the end, to have
        /// arrived, which a read then takes, with a poll on the ring of the
        /// thread polling it. Another reader may take it first, so a
        /// [`try_read`](Self::try_read) after it can still find nothing.
        ///
        /// # Errors
        ///
        /// What the kernel reports for the poll.
        pub async fn readable(&self) -> io::Result<()> {
            self.pipe.ready(READABLE).await.map(drop)
        }
    };
}

/// The retained poll and whether the last call filled a bulk buffer.
#[derive(Default)]
struct PipeReadWait {
    ready: ReadyWait,
    retry: bool,
}

impl PipeReadWait {
    fn poll(
        &mut self,
        pipe: &Nonblocking,
        cx: &mut Context<'_>,
        buf: &mut [MaybeUninit<u8>],
    ) -> Poll<io::Result<usize>> {
        // At least one atomic write's worth of data, not the small reads
        // of a request/reply pipe whose writer may now be idle.
        let bulk = buf.len() >= libc::PIPE_BUF;
        let polled = if std::mem::take(&mut self.retry) && bulk {
            pipe.poll_read_retry(cx, buf, &mut self.ready)
        } else {
            pipe.poll_read(cx, buf, &mut self.ready)
        };
        self.retry = bulk && matches!(polled, Poll::Ready(Ok(n)) if n == buf.len());
        polled
    }
}

/// Reads a child's standard output, with system calls made at once that
/// wait on the ring of the thread polling them only if nothing has arrived;
/// [`AsyncRead`] reads it to its end, and the poll methods into the caller's
/// buffers.
pub struct ChildStdout {
    pipe: Nonblocking,
    /// The wait of `poll_read`.
    wait: PipeReadWait,
}

impl ChildStdout {
    /// Takes over the parent's end of the pipe, the reading one, which it
    /// makes nonblocking.
    fn new(pipe: OwnedFd) -> io::Result<Self> {
        Ok(Self {
            pipe: Nonblocking::new(pipe, Kind::Pipe)?,
            wait: PipeReadWait::default(),
        })
    }

    /// Reads into `buf`, up to its capacity, what has arrived, waiting for
    /// something to if nothing has; 0 bytes at the end, once the child, and
    /// whatever else holds the pipe, has closed it.
    pub fn read<B: IoBufMut>(&self, buf: B) -> PortableRead<'_, B> {
        self.pipe.read(buf)
    }

    pipe_read_methods!();

    /// The pipe's descriptor, blocking again, which then closes as an
    /// [`OwnedFd`] does.
    pub fn into_owned_fd(self) -> OwnedFd {
        self.pipe.into_owned_fd()
    }
}

impl AsyncRead for ChildStdout {
    type Read<'a, B: IoBufMut> = PortableRead<'a, B>;

    #[inline]
    fn read<B: IoBufMut>(&self, buf: B) -> Self::Read<'_, B> {
        ChildStdout::read(self, buf)
    }
}

/// Made nonblocking, as the `Child` makes its pipes.
impl TryFrom<std::process::ChildStdout> for ChildStdout {
    type Error = io::Error;

    fn try_from(stdout: std::process::ChildStdout) -> io::Result<Self> {
        Self::new(stdout.into())
    }
}

/// Reads a child's standard error, as [`ChildStdout`] reads its output.
pub struct ChildStderr {
    pipe: Nonblocking,
    /// The wait of `poll_read`.
    wait: PipeReadWait,
}

impl ChildStderr {
    /// Takes over the parent's end of the pipe, the reading one, which it
    /// makes nonblocking.
    fn new(pipe: OwnedFd) -> io::Result<Self> {
        Ok(Self {
            pipe: Nonblocking::new(pipe, Kind::Pipe)?,
            wait: PipeReadWait::default(),
        })
    }

    /// Reads into `buf`, up to its capacity; see [`ChildStdout::read`].
    pub fn read<B: IoBufMut>(&self, buf: B) -> PortableRead<'_, B> {
        self.pipe.read(buf)
    }

    pipe_read_methods!();

    /// The pipe's descriptor, blocking again, which then closes as an
    /// [`OwnedFd`] does.
    pub fn into_owned_fd(self) -> OwnedFd {
        self.pipe.into_owned_fd()
    }
}

impl AsyncRead for ChildStderr {
    type Read<'a, B: IoBufMut> = PortableRead<'a, B>;

    #[inline]
    fn read<B: IoBufMut>(&self, buf: B) -> Self::Read<'_, B> {
        ChildStderr::read(self, buf)
    }
}

/// Made nonblocking, as the `Child` makes its pipes.
impl TryFrom<std::process::ChildStderr> for ChildStderr {
    type Error = io::Error;

    fn try_from(stderr: std::process::ChildStderr) -> io::Result<Self> {
        Self::new(stderr.into())
    }
}

macro_rules! pipe_fd_impls {
    ($($pipe:ident),*) => {$(
        impl AsFd for $pipe {
            fn as_fd(&self) -> BorrowedFd<'_> {
                self.pipe.fd().as_fd()
            }
        }

        impl AsRawFd for $pipe {
            fn as_raw_fd(&self) -> RawFd {
                self.pipe.fd().as_raw_fd()
            }
        }

        impl fmt::Debug for $pipe {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_struct(stringify!($pipe))
                    .field("fd", &self.pipe.fd().as_raw_fd())
                    .finish()
            }
        }
    )*};
}

pipe_fd_impls!(ChildStdin, ChildStdout, ChildStderr);
