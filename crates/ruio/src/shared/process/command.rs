use std::ffi::OsStr;
use std::fmt;
use std::future::poll_fn;
use std::io;
use std::mem::MaybeUninit;
#[cfg(unix)]
use std::os::fd::OwnedFd;
#[cfg(unix)]
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::pin::pin;
use std::process::{ExitStatus, Output};
use std::task::{Context, Poll, ready};

#[cfg(ruio_uring)]
use super::spawn::Native;
use super::{Child, ChildStderr, ChildStdout};

/// What one of a child's standard streams is. This is the standard
/// library's [`Stdio`](std::process::Stdio) as a type of ruio's. Whatever
/// converts to the standard library's converts to it, and is the standard
/// library's still, which does not say what it holds. One made here, by
/// [`piped`](Self::piped), [`null`](Self::null), [`inherit`](Self::inherit)
/// or [`fd`](Self::fd), does, so that a [`Command`] can read its streams
/// back.
#[cfg_attr(
    ruio_uring,
    doc = r#"
On Linux that is what lets ruio spawn a command itself, where the standard
library would fork: a child that leads a session
([`setsid`](Command::setsid)) has to have its streams made here."#
)]
#[derive(Debug)]
pub struct Stdio(pub(super) Repr);

/// What a [`Stdio`] was made as.
#[derive(Debug)]
pub(super) enum Repr {
    Inherit,
    Null,
    Piped,
    /// A descriptor, which the command has from then on.
    #[cfg(unix)]
    Fd(OwnedFd),
    /// The standard library's, which only it can read.
    Std(std::process::Stdio),
}

impl Stdio {
    /// A new pipe between the child and the parent, whose end of it the
    /// [`Child`] has.
    #[must_use]
    pub fn piped() -> Self {
        Self(Repr::Piped)
    }

    /// The null device: nothing to read, and nowhere for what is written.
    #[must_use]
    pub fn null() -> Self {
        Self(Repr::Null)
    }

    /// The parent's own stream.
    #[must_use]
    pub fn inherit() -> Self {
        Self(Repr::Inherit)
    }

    /// The descriptor `fd`, which the command has from then on: a file, an
    /// end of a pipe, a terminal.
    #[cfg(unix)]
    #[must_use]
    pub fn fd(fd: impl Into<OwnedFd>) -> Self {
        Self(Repr::Fd(fd.into()))
    }

    /// The standard library's `Stdio` that this one is.
    #[must_use]
    pub fn into_std(self) -> std::process::Stdio {
        match self.0 {
            Repr::Inherit => std::process::Stdio::inherit(),
            Repr::Null => std::process::Stdio::null(),
            Repr::Piped => std::process::Stdio::piped(),
            #[cfg(unix)]
            Repr::Fd(fd) => fd.into(),
            Repr::Std(stdio) => stdio,
        }
    }
}

/// Whatever makes the standard library's `Stdio` makes this one, as the
/// standard library's: its own `Stdio`, a file, a descriptor, a pipe.
impl<T: Into<std::process::Stdio>> From<T> for Stdio {
    fn from(stream: T) -> Self {
        Self(Repr::Std(stream.into()))
    }
}

/// A process to spawn. Arguments, environment, working directory and
/// inherited standard streams follow [`std::process::Command`].
pub struct Command {
    pub(super) std: std::process::Command,
    pub(super) kill_on_drop: bool,
    stdio_set: [bool; 3],
    /// What io_uring's engine keeps of the command to spawn it itself.
    #[cfg(ruio_uring)]
    pub(super) native: Native,
}

impl Command {
    /// A command to run `program`, found as the standard library finds it.
    pub fn new(program: impl AsRef<OsStr>) -> Self {
        let program = program.as_ref();
        Self {
            std: std::process::Command::new(program),
            kill_on_drop: false,
            stdio_set: [false; 3],
            #[cfg(ruio_uring)]
            native: Native::new(program),
        }
    }

    /// Adds an argument.
    pub fn arg(&mut self, arg: impl AsRef<OsStr>) -> &mut Self {
        #[cfg(ruio_uring)]
        self.native.string(arg.as_ref());
        self.std.arg(arg);
        self
    }

    /// Adds arguments.
    pub fn args<I, S>(&mut self, args: I) -> &mut Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        for arg in args {
            self.arg(arg);
        }
        self
    }

    /// Sets an environment variable of the child.
    pub fn env(&mut self, key: impl AsRef<OsStr>, value: impl AsRef<OsStr>) -> &mut Self {
        self.std.env(key, value);
        self
    }

    /// Sets environment variables of the child.
    pub fn envs<I, K, V>(&mut self, vars: I) -> &mut Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<OsStr>,
        V: AsRef<OsStr>,
    {
        self.std.envs(vars);
        self
    }

    /// Leaves an environment variable out of the child's environment.
    pub fn env_remove(&mut self, key: impl AsRef<OsStr>) -> &mut Self {
        self.std.env_remove(key);
        self
    }

    /// Gives the child no environment but what is set after this.
    pub fn env_clear(&mut self) -> &mut Self {
        #[cfg(ruio_uring)]
        self.native.env_clear();
        self.std.env_clear();
        self
    }

    /// Sets the child's working directory.
    pub fn current_dir(&mut self, dir: impl AsRef<Path>) -> &mut Self {
        #[cfg(ruio_uring)]
        self.native.string(dir.as_ref().as_os_str());
        self.std.current_dir(dir);
        self
    }

    /// Sets standard input. [`Stdio::piped`] makes the parent's end available in [`Child::stdin`].
    pub fn stdin(&mut self, cfg: impl Into<Stdio>) -> &mut Self {
        self.stream(0, cfg.into())
    }

    /// Sets standard output. [`Stdio::piped`] makes the parent's end available in [`Child::stdout`].
    pub fn stdout(&mut self, cfg: impl Into<Stdio>) -> &mut Self {
        self.stream(1, cfg.into())
    }

    /// Sets standard error. [`Stdio::piped`] makes the parent's end available in [`Child::stderr`].
    pub fn stderr(&mut self, cfg: impl Into<Stdio>) -> &mut Self {
        self.stream(2, cfg.into())
    }

    /// Sets the standard stream the child has as descriptor `index`.
    fn stream(&mut self, index: usize, stdio: Stdio) -> &mut Self {
        #[cfg(ruio_uring)]
        self.native.stream(index, &stdio);
        let stdio = stdio.into_std();
        match index {
            0 => self.std.stdin(stdio),
            1 => self.std.stdout(stdio),
            _ => self.std.stderr(stdio),
        };
        self.stdio_set[index] = true;
        self
    }

    /// Whether dropping an unwaited `Child` kills it. Off by default.
    /// With io_uring its pidfd also targets the process group it leads; on
    /// the other engines this kills only the child.
    pub fn kill_on_drop(&mut self, kill_on_drop: bool) -> &mut Self {
        self.kill_on_drop = kill_on_drop;
        self
    }

    /// The program the command runs.
    pub fn get_program(&self) -> &OsStr {
        self.std.get_program()
    }

    /// The configured standard command.
    pub fn as_std(&self) -> &std::process::Command {
        &self.std
    }

    /// The standard command, to configure options not exposed here.
    pub fn as_std_mut(&mut self) -> &mut std::process::Command {
        #[cfg(ruio_uring)]
        self.native.miss();
        &mut self.std
    }

    /// Spawns immediately and returns a future waiting for the exit status.
    pub fn status(&mut self) -> impl Future<Output = io::Result<ExitStatus>> + Send + use<> {
        let child = self.spawn();
        async move { child?.wait().await }
    }

    /// Spawns immediately and collects both output streams. Unless set,
    /// stdin becomes null and stdout and stderr become piped; the command
    /// retains those settings for subsequent spawns.
    pub fn output(&mut self) -> impl Future<Output = io::Result<Output>> + Send + use<> {
        if !self.stdio_set[0] {
            self.stdin(Stdio::null());
        }
        if !self.stdio_set[1] {
            self.stdout(Stdio::piped());
        }
        if !self.stdio_set[2] {
            self.stderr(Stdio::piped());
        }
        let child = self.spawn();
        async move { child?.wait_with_output().await }
    }
}

#[cfg(unix)]
impl Command {
    /// Sets the child's process group. Zero makes it leader of a new group.
    pub fn process_group(&mut self, pgroup: i32) -> &mut Self {
        #[cfg(ruio_uring)]
        self.native.process_group(pgroup);
        self.std.process_group(pgroup);
        self
    }

    /// Runs the child as the user `id`.
    pub fn uid(&mut self, id: u32) -> &mut Self {
        #[cfg(ruio_uring)]
        self.native.miss();
        self.std.uid(id);
        self
    }

    /// Runs the child as the group `id`.
    pub fn gid(&mut self, id: u32) -> &mut Self {
        #[cfg(ruio_uring)]
        self.native.miss();
        self.std.gid(id);
        self
    }

    /// Sets `argv[0]` for the child.
    pub fn arg0(&mut self, arg: impl AsRef<OsStr>) -> &mut Self {
        #[cfg(ruio_uring)]
        self.native.arg0(arg.as_ref());
        self.std.arg0(arg);
        self
    }

    /// Runs `f` after fork and before exec.
    ///
    /// # Safety
    ///
    /// As for [`CommandExt::pre_exec`], only async-signal-safe operations
    /// may be performed in the child.
    pub unsafe fn pre_exec<F>(&mut self, f: F) -> &mut Self
    where
        F: FnMut() -> io::Result<()> + Send + Sync + 'static,
    {
        #[cfg(ruio_uring)]
        self.native.miss();
        // SAFETY: the caller upholds the standard library's contract.
        unsafe { self.std.pre_exec(f) };
        self
    }
}

impl From<std::process::Command> for Command {
    fn from(std: std::process::Command) -> Self {
        Self {
            std,
            kill_on_drop: false,
            stdio_set: [false; 3],
            #[cfg(ruio_uring)]
            native: Native::unseen(),
        }
    }
}

impl fmt::Debug for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.std.fmt(f)
    }
}

impl Child {
    /// Closes stdin, drains stdout and stderr concurrently so that neither
    /// full pipe can hold up the other, and waits for the child to exit.
    pub async fn wait_with_output(mut self) -> io::Result<Output> {
        drop(self.stdin.take());
        let stdout = self.stdout.as_mut().map(OutputPipe::Stdout);
        let stderr = self.stderr.as_mut().map(OutputPipe::Stderr);
        let (stdout, stderr) = join(read_all(stdout), read_all(stderr)).await;
        let status = self.wait().await?;
        Ok(Output {
            status,
            stdout: stdout?,
            stderr: stderr?,
        })
    }
}

enum OutputPipe<'a> {
    Stdout(&'a mut ChildStdout),
    Stderr(&'a mut ChildStderr),
}

impl OutputPipe<'_> {
    fn poll_append(&mut self, cx: &mut Context<'_>, out: &mut Vec<u8>) -> Poll<io::Result<usize>> {
        // With no spare room, read before growing: EOF needs no allocation,
        // whether the vector is empty or already holds the entire output.
        // The pipe retains its wait, not this scratch buffer, across polls.
        let mut probe = [MaybeUninit::uninit(); 1024];
        let spare = out.spare_capacity_mut();
        let full = spare.is_empty();
        let dst = if full { &mut probe[..] } else { spare };
        let n = ready!(match self {
            Self::Stdout(pipe) => pipe.poll_read(cx, dst),
            Self::Stderr(pipe) => pipe.poll_read(cx, dst),
        })?;
        if full {
            // SAFETY: poll_read initialized this prefix of the probe.
            out.extend_from_slice(unsafe { probe[..n].assume_init_ref() });
        } else {
            // SAFETY: poll_read initialized n bytes of out's spare capacity.
            unsafe { out.set_len(out.len() + n) };
        }
        Poll::Ready(Ok(n))
    }
}

async fn read_all(pipe: Option<OutputPipe<'_>>) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    if let Some(mut pipe) = pipe {
        while poll_fn(|cx| pipe.poll_append(cx, &mut out)).await? != 0 {}
    }
    Ok(out)
}

async fn join<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
    let (mut a, mut b) = (pin!(a), pin!(b));
    let (mut a_out, mut b_out) = (None, None);
    poll_fn(|cx| {
        if a_out.is_none()
            && let Poll::Ready(out) = a.as_mut().poll(cx)
        {
            a_out = Some(out);
        }
        if b_out.is_none()
            && let Poll::Ready(out) = b.as_mut().poll(cx)
        {
            b_out = Some(out);
        }
        match (a_out.take(), b_out.take()) {
            (Some(a), Some(b)) => Poll::Ready((a, b)),
            (a, b) => {
                (a_out, b_out) = (a, b);
                Poll::Pending
            }
        }
    })
    .await
}
