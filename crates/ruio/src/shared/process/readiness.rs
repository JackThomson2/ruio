#![cfg_attr(
    ruio_kqueue,
    doc = "Child processes on macOS, iOS and watchOS. A shared reaper waits for exits
independently of any runtime. Off-runtime, pipes wait on an applicable
[foreign reactor](crate::io::Reactor) or the configured
[foreign kqueue](crate::io::set_foreign_kqueue)."
)]
#![cfg_attr(
    ruio_epoll,
    doc = "Child processes on Linux with the epoll engine. A shared reaper waits for
exits independently of any runtime: it is told of each through a pidfd of
the child or, on a kernel older than Linux 5.3, which has none to give,
looks for it every 25 ms. Off-runtime, pipes wait on an applicable
[foreign reactor](crate::io::Reactor) or the configured
[foreign epoll](crate::io::set_foreign_epoll)."
)]
//!
//! Do not reap these children separately, including with `waitpid(-1)`,
//! or configure `SIGCHLD` to auto-reap children.
#![cfg_attr(
    ruio_kqueue,
    doc = "Darwin does not provide a
process descriptor: only ownership of the unreaped child prevents its
PID from being reused.

An iOS or watchOS app's sandbox does not let it start other processes,
so [`Command::spawn`] fails there; the simulators allow it. watchOS has
no `fork`, so a command that needs one, with
[`pre_exec`](Command::pre_exec), a user, a group or a `PATH` of its own
for a bare program name, fails with `Unsupported` on the simulator too."
)]
#![cfg_attr(
    ruio_epoll,
    doc = "A `Child` keeps its process by its
ID, not by a descriptor: only ownership of the unreaped child prevents
its PID from being reused.

What the io_uring build's children have beyond these stays with it: a
pidfd of the child's own, to signal it and the group it leads through,
and the sessions, terminals and classes that ruio spawns a child into
itself."
)]

use std::fmt;
use std::io;
use std::process::ExitStatus;
use std::sync::Arc;

#[path = "command.rs"]
mod command;
#[path = "pipe.rs"]
mod pipe;
#[path = "reaper.rs"]
mod reaper;

// The engine's queue of children to report the exits of, which the reaper
// waits on.
#[cfg(ruio_epoll)]
use ruio_epoll::ProcessQueue;
#[cfg(ruio_kqueue)]
use ruio_kqueue::ProcessQueue;

pub use command::{Command, Stdio};
pub use pipe::{ChildStderr, ChildStdin, ChildStdout, PipeRead, PipeWrite};
use reaper::{Process, Reaper};

impl Command {
    /// Spawns the child as [`std::process::Command`] does and makes the
    /// parent ends of its pipes nonblocking. A child whose pipes cannot
    /// be set up is killed and reaped.
    pub fn spawn(&mut self) -> io::Result<Child> {
        let reaper = Reaper::get()?;
        let mut child = self.std.spawn()?;
        let (stdin, stdout, stderr) =
            (child.stdin.take(), child.stdout.take(), child.stderr.take());
        let mut spawned = Child {
            process: Arc::new(Process::new(child, reaper)),
            kill_on_drop: true,
            stdin: None,
            stdout: None,
            stderr: None,
        };
        spawned.stdin = stdin.map(ChildStdin::try_from).transpose()?;
        spawned.stdout = stdout.map(ChildStdout::try_from).transpose()?;
        spawned.stderr = stderr.map(ChildStderr::try_from).transpose()?;
        spawned.kill_on_drop = self.kill_on_drop;
        Ok(spawned)
    }
}

/// A spawned child process. Dropping it arranges for it to be reaped even
/// when no runtime is running. It keeps running unless
/// [`kill_on_drop`](Command::kill_on_drop) was set, in which case only the
/// child itself is killed.
pub struct Child {
    process: Arc<Process>,
    kill_on_drop: bool,
    /// The writing end of the child's standard input, if piped.
    pub stdin: Option<ChildStdin>,
    /// The reading end of the child's standard output, if piped.
    pub stdout: Option<ChildStdout>,
    /// The reading end of the child's standard error, if piped.
    pub stderr: Option<ChildStderr>,
}

impl Child {
    /// The child's process ID until it is reaped.
    pub fn id(&self) -> Option<u32> {
        self.process.id()
    }

    /// Closes stdin if still held, then waits for the child's exit status.
    /// A later wait returns the same status, even if an earlier wait was
    /// cancelled. Waiting does not require a running ruio runtime.
    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        drop(self.stdin.take());
        self.process.wait().await
    }

    /// Checks for exit without blocking, reaping the child if necessary.
    /// Unlike [`wait`](Self::wait), this leaves stdin open.
    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.process.try_wait()
    }

    /// Sends `SIGKILL` to the child without waiting for it to exit.
    /// Does nothing if the child has already exited.
    pub fn start_kill(&mut self) -> io::Result<()> {
        self.process.start_kill()
    }

    /// Kills the child and waits for it to be reaped.
    pub async fn kill(&mut self) -> io::Result<()> {
        self.start_kill()?;
        self.wait().await.map(drop)
    }
}

impl Drop for Child {
    fn drop(&mut self) {
        if self.kill_on_drop {
            let _ = self.start_kill();
        }
        self.process.track();
    }
}

impl fmt::Debug for Child {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Child")
            .field("pid", &self.id())
            .field("stdin", &self.stdin)
            .field("stdout", &self.stdout)
            .field("stderr", &self.stderr)
            .finish_non_exhaustive()
    }
}
