use std::io;

use libc::c_int;

/// How many signal numbers the system has, from one up.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub(super) const SIGNALS: usize = 64;

/// How many signal numbers the system has, from one up.
#[cfg(any(target_os = "macos", target_os = "ios", target_os = "watchos"))]
pub(super) const SIGNALS: usize = 31;

/// Whether no task can listen for the signal `signum`: `SIGKILL` and
/// `SIGSTOP`, which cannot be caught, and those the kernel sends
/// synchronously for a fault in the program, `SIGSEGV`, `SIGBUS`, `SIGILL`
/// and `SIGFPE`, which a task could not meaningfully receive.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn refused(signum: c_int) -> bool {
    matches!(
        signum,
        libc::SIGKILL | libc::SIGSTOP | libc::SIGSEGV | libc::SIGBUS | libc::SIGILL | libc::SIGFPE
    )
}

/// Whether no task can listen for the signal `signum`: `SIGKILL` and
/// `SIGSTOP`, which cannot be caught, those sent for a fault or a trap in
/// the program, and the stops from the terminal.
#[cfg(any(target_os = "macos", target_os = "ios", target_os = "watchos"))]
fn refused(signum: c_int) -> bool {
    matches!(
        signum,
        libc::SIGKILL
            | libc::SIGSTOP
            | libc::SIGILL
            | libc::SIGTRAP
            | libc::SIGABRT
            | libc::SIGEMT
            | libc::SIGFPE
            | libc::SIGBUS
            | libc::SIGSEGV
            | libc::SIGSYS
            | libc::SIGTSTP
            | libc::SIGTTIN
            | libc::SIGTTOU
    )
}

/// A kind of Unix signal, by its number.
///
/// The constructors name the signals a program commonly listens for;
/// [`from_raw`](SignalKind::from_raw) takes any number.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SignalKind(c_int);

impl SignalKind {
    /// The signal with number `signum`, as `libc` names them.
    pub const fn from_raw(signum: c_int) -> Self {
        Self(signum)
    }

    /// The signal's number.
    pub const fn as_raw_value(self) -> c_int {
        self.0
    }

    /// The signal's place in a module's tables, and its bit in a word of
    /// pending kinds: its number less one, as a handler finds it from the
    /// number it is called with.
    ///
    /// # Errors
    ///
    /// [`io::ErrorKind::InvalidInput`] for a signal that no task can
    /// listen for: the system has no such number, or refuses it.
    pub(super) fn index(self) -> io::Result<usize> {
        let signum = self.0;
        if (1..=SIGNALS as c_int).contains(&signum) && !refused(signum) {
            Ok((signum - 1) as usize)
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("signal {signum} cannot be listened for"),
            ))
        }
    }

    /// The kind whose [`index`](Self::index) is `index`.
    pub(super) fn of_index(index: usize) -> Self {
        Self(index as c_int + 1)
    }

    /// `SIGALRM`: a timer set with `alarm(2)` has expired.
    pub const fn alarm() -> Self {
        Self(libc::SIGALRM)
    }

    /// `SIGCHLD`: a child process has stopped or ended.
    pub const fn child() -> Self {
        Self(libc::SIGCHLD)
    }

    /// `SIGHUP`: the terminal has hung up, or, for a daemon, a reload is
    /// asked for.
    pub const fn hangup() -> Self {
        Self(libc::SIGHUP)
    }

    /// `SIGINT`: the interrupt from the terminal, Ctrl-C.
    pub const fn interrupt() -> Self {
        Self(libc::SIGINT)
    }

    /// `SIGIO`: I/O is possible on a descriptor set up for it.
    pub const fn io() -> Self {
        Self(libc::SIGIO)
    }

    /// `SIGPIPE`: a write to a pipe or socket nobody reads. Rust programs
    /// ignore it by default, so a write fails with `EPIPE` instead.
    pub const fn pipe() -> Self {
        Self(libc::SIGPIPE)
    }

    /// `SIGQUIT`: the quit from the terminal, Ctrl-\.
    pub const fn quit() -> Self {
        Self(libc::SIGQUIT)
    }

    /// `SIGTERM`: a request to end, as a supervisor sends.
    pub const fn terminate() -> Self {
        Self(libc::SIGTERM)
    }

    /// `SIGUSR1`: the first signal left to the program.
    pub const fn user_defined1() -> Self {
        Self(libc::SIGUSR1)
    }

    /// `SIGUSR2`: the second signal left to the program.
    pub const fn user_defined2() -> Self {
        Self(libc::SIGUSR2)
    }

    /// `SIGWINCH`: the terminal's window has changed size.
    pub const fn window_change() -> Self {
        Self(libc::SIGWINCH)
    }
}

impl From<c_int> for SignalKind {
    fn from(signum: c_int) -> Self {
        Self(signum)
    }
}

impl From<SignalKind> for c_int {
    fn from(kind: SignalKind) -> Self {
        kind.0
    }
}
