//! A child spawned by ruio itself, for what the standard library can only
//! have a child do by forking it.
//!
//! The standard library spawns with `posix_spawn(3)`: a `clone(2)` of the
//! calling thread that shares the parent's memory and holds that thread
//! until the child has execed, so that nothing of the parent's is copied.
//! What `posix_spawn` cannot be asked for, the standard library leaves to
//! a `pre_exec` hook, and so to a `fork(2)`, which copies the page tables
//! of all the parent maps before the child execs and throws them away.
//!
//! [`spawn`] makes the clone `posix_spawn` makes, and has the child do
//! those things itself before it execs. The child is another process in
//! the parent's memory, so it makes system calls and nothing else, by what
//! the parent laid out for it beforehand in a [`Plan`], and leaves there
//! the error that kept it from the exec, if one did.
//!
//! It spawns a command from what [`Command`]'s own methods were told. The
//! standard command says its program, arguments, directory and changes to
//! the environment; [`Native`] keeps the rest that this spawn does, as each
//! is set. A command told what this spawn has no part for, a hook, a user
//! or a group, or what it could not see, a stream of the standard
//! library's or a setting made on the standard command, is refused rather
//! than spawned without it.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::ffi::{CString, OsStr, OsString, c_char, c_int, c_void};
use std::fs::OpenOptions;
use std::io;
use std::iter;
use std::mem::{self, MaybeUninit};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::ptr;

use super::Spawned;
use super::command::{Command, Repr, Stdio};
use crate::Qos;

/// The child's stack until it execs, of which it touches a page or two,
/// above a page that faults if it runs over.
const STACK: usize = 64 << 10;

/// The status of a child that could not exec, which nothing reads.
const NO_EXEC: c_int = 127;

/// What `execvp(3)` searches for a program where the environment has no
/// `PATH`.
const DEFAULT_PATH: &[u8] = b"/bin:/usr/bin";

/// What a [`Command`] keeps so that ruio can spawn it itself.
#[derive(Default)]
pub(super) struct Native {
    /// What the child is to do that only this spawn has a child do.
    pub(super) lead: Lead,
    /// Whether the standard command was told something not seen here:
    /// before the command was made of it, through `as_std_mut`, or by a
    /// method of `Command`'s that this spawn has no part for.
    unseen: bool,
    /// Whether a string the child is to exec with has a NUL byte in it,
    /// which the standard library refuses at the spawn, and so does this.
    nul: bool,
    /// Whether the child starts with an empty environment, not the
    /// parent's.
    env_cleared: bool,
    /// The child's `argv[0]`, where that is not the program.
    arg0: Option<CString>,
    /// The process group the child joins, or leads if this is zero.
    pgroup: Option<libc::pid_t>,
    streams: [Stream; 3],
}

/// What a child does before it execs that the standard library has no way
/// to ask of a child it does not fork.
#[derive(Clone, Copy, Default, PartialEq)]
pub(super) struct Lead {
    /// Whether it leads a new session.
    pub(super) session: bool,
    /// Whether it takes the terminal on its standard input as its
    /// session's.
    pub(super) terminal: bool,
    /// The signal it is sent as the thread that spawned it exits, or zero
    /// for none.
    pub(super) death_signal: c_int,
    /// The quality-of-service class it runs in, if not the spawning
    /// thread's.
    pub(super) qos: Option<Qos>,
}

/// What a command was given as one of its standard streams.
#[derive(Default)]
enum Stream {
    #[default]
    Inherit,
    Null,
    Piped,
    /// A duplicate of the descriptor the command was given, which the
    /// standard command has, or the error that kept it from being made,
    /// which the spawn reports.
    Fd(Result<OwnedFd, c_int>),
    /// One of the standard library's, which does not say what it is.
    Unseen,
}

impl Native {
    /// Of a command made here to run `program`, all of which is seen.
    pub(super) fn new(program: &OsStr) -> Self {
        let mut native = Self::default();
        native.string(program);
        native
    }

    /// Of a command made of a standard one, which was told who knows
    /// what.
    pub(super) fn unseen() -> Self {
        Self {
            unseen: true,
            ..Self::default()
        }
    }

    /// Notes that the standard command is told something unseen here.
    /// Nothing is spawned from what is kept here after that, so the
    /// descriptors kept for it are let go.
    pub(super) fn miss(&mut self) {
        self.unseen = true;
        self.streams = Default::default();
    }

    /// Notes a string the child is to exec with: the program, an argument
    /// or its working directory.
    pub(super) fn string(&mut self, string: &OsStr) {
        self.nul |= string.as_bytes().contains(&0);
    }

    /// Notes the child's `argv[0]`.
    pub(super) fn arg0(&mut self, arg: &OsStr) {
        match CString::new(arg.as_bytes()) {
            Ok(arg) => self.arg0 = Some(arg),
            Err(_) => self.nul = true,
        }
    }

    /// Notes that the child's environment starts empty.
    pub(super) fn env_clear(&mut self) {
        self.env_cleared = true;
    }

    /// Notes the process group the child joins.
    pub(super) fn process_group(&mut self, pgroup: libc::pid_t) {
        self.pgroup = Some(pgroup);
    }

    /// Notes what the standard stream `index` is set to.
    pub(super) fn stream(&mut self, index: usize, stdio: &Stdio) {
        self.streams[index] = match &stdio.0 {
            Repr::Inherit => Stream::Inherit,
            Repr::Null => Stream::Null,
            Repr::Piped => Stream::Piped,
            Repr::Fd(fd) => Stream::Fd(
                fd.try_clone()
                    .map_err(|error| error.raw_os_error().unwrap_or(libc::EINVAL)),
            ),
            Repr::Std(_) => Stream::Unseen,
        };
    }

    /// Whether the child is to do what the standard library would fork
    /// for, so that ruio spawns it itself.
    pub(super) fn leads(&self) -> bool {
        self.lead != Lead::default()
    }
}

/// Spawns `command`'s child with a clone that shares this process's
/// memory until the child has execed, which the child's pidfd comes from.
///
/// # Errors
///
/// `InvalidInput` for a command told something [`Native`] has not seen,
/// or given a string with a NUL byte; what opening the child's streams and
/// the clone report; and what the child's own system calls do, the exec's
/// above all, as from `execvp(3)`: `NotFound` for a program that is not
/// there. A child that fails is reaped before the error is returned.
pub(super) fn spawn(command: &Command) -> io::Result<Spawned> {
    let native = &command.native;
    if native.unseen {
        return Err(unseen_error());
    }
    if native.nul {
        return Err(nul_error());
    }
    let std = &command.std;
    let program = std.get_program();
    let environment = environment(std, native.env_cleared);
    let programs = Strings::new(candidates(program, environment.get(OsStr::new("PATH"))))?;
    let arg0 = native
        .arg0
        .as_deref()
        .map_or(program.as_bytes(), |arg| arg.to_bytes());
    let args = std.get_args().map(OsStr::as_bytes);
    let argv = Strings::new(iter::once(arg0).chain(args).map(<[u8]>::to_vec))?;
    let envp = Strings::new(environment.into_iter().map(|(name, value)| {
        let mut variable = name.into_vec();
        variable.push(b'=');
        variable.extend_from_slice(value.as_bytes());
        variable
    }))?;
    let directory = std
        .get_current_dir()
        .map(|directory| CString::new(directory.as_os_str().as_bytes()))
        .transpose()
        .map_err(|_| nul_error())?;
    let streams = Streams::open(&native.streams)?;
    let stack = Stack::new()?;

    let mut pidfd: RawFd = -1;
    // Blocked for no longer than the clone takes: all it needs is made.
    let blocked = Blocked::all();
    let mut plan = Plan {
        programs: programs.as_ptr(),
        argv: argv.as_ptr(),
        envp: envp.as_ptr(),
        directory: directory
            .as_ref()
            .map_or(ptr::null(), |directory| directory.as_ptr()),
        streams: streams.theirs,
        pgroup: native.pgroup,
        lead: native.lead,
        parent: std::process::id().cast_signed(),
        blocked: blocked.0,
        error: 0,
    };
    // SAFETY: the child runs `child` on a stack nothing else uses, and
    // reads and writes the plan and what it points to, all of which live
    // until the call returns; CLONE_VFORK returns it only once the child
    // has execed or exited, and so has left this process's memory.
    // CLONE_PIDFD writes the child's pidfd where the fifth argument points.
    let pid = unsafe {
        libc::clone(
            child,
            stack.top(),
            libc::CLONE_VM | libc::CLONE_VFORK | libc::CLONE_PIDFD | libc::SIGCHLD,
            ptr::from_mut(&mut plan).cast::<c_void>(),
            ptr::from_mut(&mut pidfd),
        )
    };
    let cloned = if pid == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(pid.cast_unsigned())
    };
    drop(blocked);
    let pid = cloned?;
    // SAFETY: the clone opened the descriptor, which nothing else owns.
    let pidfd = unsafe { OwnedFd::from_raw_fd(pidfd) };
    if plan.error != 0 {
        bury(&pidfd);
        return Err(io::Error::from_raw_os_error(plan.error));
    }
    Ok(Spawned {
        pid,
        pidfd,
        pipes: streams.ours,
    })
}

/// The error for a command told something [`Native`] has not seen.
fn unseen_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "a command ruio spawns itself takes streams made by ruio::process::Stdio's own piped, \
         null, inherit or fd, and no pre_exec hook, user, group or setting of the standard \
         command's",
    )
}

/// The error for a string with a NUL byte in it, as the standard library
/// words it.
fn nul_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "nul byte found in provided data",
    )
}

/// The child's environment: the parent's, unless the command cleared it,
/// with what the command set and without what it removed, in the order the
/// standard library gives a child its environment.
fn environment(command: &std::process::Command, cleared: bool) -> BTreeMap<OsString, OsString> {
    let mut environment: BTreeMap<_, _> = if cleared {
        BTreeMap::new()
    } else {
        std::env::vars_os().collect()
    };
    for (name, value) in command.get_envs() {
        match value {
            Some(value) => environment.insert(name.to_owned(), value.to_owned()),
            None => environment.remove(name),
        };
    }
    environment
}

/// The paths to exec `program` by, in the order `execvp(3)` tries them: the
/// program itself if it is a path, and otherwise the program in each
/// directory of the child's `PATH`, the working directory for an empty
/// one. Nothing names the empty program.
fn candidates(program: &OsStr, path: Option<&OsString>) -> Vec<Vec<u8>> {
    let program = program.as_bytes();
    if program.is_empty() {
        return Vec::new();
    }
    if program.contains(&b'/') {
        return vec![program.to_vec()];
    }
    path.map_or(DEFAULT_PATH, |path| path.as_bytes())
        .split(|&byte| byte == b':')
        .map(|directory| {
            let mut candidate = directory.to_vec();
            if !directory.is_empty() {
                candidate.push(b'/');
            }
            candidate.extend_from_slice(program);
            candidate
        })
        .collect()
}

/// C strings, and the array of pointers to them that `execve(2)` takes,
/// which a null pointer ends.
struct Strings {
    pointers: Vec<*const c_char>,
    /// What the pointers point to.
    _strings: Vec<CString>,
}

impl Strings {
    fn new(strings: impl IntoIterator<Item = Vec<u8>>) -> io::Result<Self> {
        let strings = strings
            .into_iter()
            .map(CString::new)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| nul_error())?;
        let pointers = strings
            .iter()
            .map(|string| string.as_ptr())
            .chain([ptr::null()])
            .collect();
        Ok(Self {
            pointers,
            _strings: strings,
        })
    }

    fn as_ptr(&self) -> *const *const c_char {
        self.pointers.as_ptr()
    }
}

/// The descriptors the child makes its standard streams of, and the
/// parent's ends of the pipes among them.
struct Streams {
    /// What the child duplicates as its descriptors 0, 1 and 2, each above
    /// those three, so that none is replaced before it is duplicated; none
    /// for a stream the child inherits.
    theirs: [Option<RawFd>; 3],
    /// The parent's ends of the child's pipes.
    ours: [Option<OwnedFd>; 3],
    /// Those of `theirs` opened for this spawn, which the parent closes
    /// once the child has them.
    _opened: [Option<OwnedFd>; 3],
}

impl Streams {
    fn open(streams: &[Stream; 3]) -> io::Result<Self> {
        let mut open = Self {
            theirs: [None; 3],
            ours: [None, None, None],
            _opened: [None, None, None],
        };
        for (index, stream) in streams.iter().enumerate() {
            // The child reads its input and writes its output and error.
            let reads = index == 0;
            let (theirs, opened, ours) = match stream {
                Stream::Inherit => continue,
                Stream::Null => {
                    let null = OpenOptions::new()
                        .read(reads)
                        .write(!reads)
                        .open("/dev/null")?;
                    (null.as_raw_fd(), Some(OwnedFd::from(null)), None)
                }
                Stream::Piped => {
                    let (reader, writer) = io::pipe()?;
                    let (reader, writer) = (OwnedFd::from(reader), OwnedFd::from(writer));
                    let (theirs, ours) = if reads {
                        (reader, writer)
                    } else {
                        (writer, reader)
                    };
                    (theirs.as_raw_fd(), Some(theirs), Some(ours))
                }
                Stream::Fd(Ok(fd)) => (fd.as_raw_fd(), None, None),
                Stream::Fd(Err(error)) => return Err(io::Error::from_raw_os_error(*error)),
                Stream::Unseen => return Err(unseen_error()),
            };
            let opened = if theirs > libc::STDERR_FILENO {
                opened
            } else {
                Some(above_standard(theirs)?)
            };
            open.theirs[index] = Some(opened.as_ref().map_or(theirs, AsRawFd::as_raw_fd));
            open.ours[index] = ours;
            open._opened[index] = opened;
        }
        Ok(open)
    }
}

/// A duplicate of `fd` above the three standard descriptors, closed as the
/// child execs.
fn above_standard(fd: RawFd) -> io::Result<OwnedFd> {
    // SAFETY: F_DUPFD_CLOEXEC takes a descriptor and a number, and touches
    // no memory.
    let duplicate = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, libc::STDERR_FILENO + 1) };
    if duplicate == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the descriptor is new, and nothing else owns it.
    Ok(unsafe { OwnedFd::from_raw_fd(duplicate) })
}

/// A mapping for the child to run on, whose lowest page faults.
struct Stack {
    base: *mut c_void,
    len: usize,
}

impl Stack {
    fn new() -> io::Result<Self> {
        // SAFETY: sysconf takes no pointer.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        let page = usize::try_from(page).map_err(|_| io::Error::last_os_error())?;
        let len = STACK + page;
        // SAFETY: a new anonymous mapping, placed by the kernel.
        let base = unsafe {
            libc::mmap(
                ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_STACK,
                -1,
                0,
            )
        };
        if base == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        let stack = Self { base, len };
        // SAFETY: the first page of the mapping, which nothing uses yet.
        if unsafe { libc::mprotect(base, page, libc::PROT_NONE) } == -1 {
            return Err(io::Error::last_os_error());
        }
        Ok(stack)
    }

    /// Where the stack starts, from which it grows down: the mapping's
    /// end, aligned as a page is.
    fn top(&self) -> *mut c_void {
        // SAFETY: one past the end of the mapping.
        unsafe { self.base.byte_add(self.len) }
    }
}

impl Drop for Stack {
    fn drop(&mut self) {
        // SAFETY: the mapping is this one's own, and nothing runs on it.
        unsafe { libc::munmap(self.base, self.len) };
    }
}

/// Every signal blocked for the calling thread, until dropped. The child
/// starts with the thread's blocked signals, and a signal it took while
/// it handled it as the parent does would run the parent's handler in the
/// parent's memory, in another process.
struct Blocked(
    /// The signals that were blocked before.
    libc::sigset_t,
);

impl Blocked {
    fn all() -> Self {
        let mut all = MaybeUninit::<libc::sigset_t>::uninit();
        // SAFETY: sigfillset writes the set it is given.
        unsafe { libc::sigfillset(all.as_mut_ptr()) };
        let mut before = MaybeUninit::<libc::sigset_t>::zeroed();
        // SAFETY: pthread_sigmask reads the set sigfillset wrote, and
        // writes the other.
        unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, all.as_ptr(), before.as_mut_ptr()) };
        // SAFETY: zeroed, which is a set, and written by pthread_sigmask.
        Self(unsafe { before.assume_init() })
    }
}

impl Drop for Blocked {
    fn drop(&mut self) {
        // SAFETY: pthread_sigmask reads the set it is given.
        unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, &self.0, ptr::null_mut()) };
    }
}

/// Reaps the child that could not exec, which has exited or is about to.
fn bury(pidfd: &OwnedFd) {
    let mut info = MaybeUninit::<libc::siginfo_t>::uninit();
    let id = pidfd.as_raw_fd().cast_unsigned();
    // SAFETY: waitid writes the one `siginfo_t` it is given.
    while unsafe { libc::waitid(libc::P_PIDFD, id, info.as_mut_ptr(), libc::WEXITED) } == -1
        && io::Error::last_os_error().kind() == io::ErrorKind::Interrupted
    {}
}

/// What the child is to do, which the parent lays out and the child reads
/// where it lies, and what it could not do.
struct Plan {
    /// The paths to exec, the first that is a program, ended by a null
    /// pointer.
    programs: *const *const c_char,
    argv: *const *const c_char,
    envp: *const *const c_char,
    /// The directory to work in, or null to stay in the parent's.
    directory: *const c_char,
    /// What to make descriptors 0, 1 and 2 of.
    streams: [Option<RawFd>; 3],
    pgroup: Option<libc::pid_t>,
    lead: Lead,
    /// The parent, without which a child that is to die with it does not
    /// exec.
    parent: libc::pid_t,
    /// The signals the spawning thread has blocked, which the child has
    /// blocked as it execs.
    blocked: libc::sigset_t,
    /// The error that kept the child from the exec, which the child
    /// leaves.
    error: c_int,
}

/// The child, from the clone to the exec.
///
/// It runs in a process of its own in the parent's memory, with the
/// thread-local state of the thread that made it, which waits, and with
/// every signal blocked. So it makes system calls and nothing else:
/// nothing that allocates, takes a lock or unwinds.
extern "C" fn child(plan: *mut c_void) -> c_int {
    // SAFETY: the parent passes its plan, and leaves it alone until this
    // process has execed or exited.
    let plan = unsafe { &mut *plan.cast::<Plan>() };
    let Err(error) = plan.exec();
    plan.error = error;
    NO_EXEC
}

impl Plan {
    /// Does what the plan says, in the order the standard library's child
    /// does what both do, and execs. Returns the error of the system call
    /// that failed.
    fn exec(&self) -> Result<Infallible, c_int> {
        for (stream, descriptor) in self.streams.iter().zip(0..) {
            if let Some(stream) = *stream {
                // SAFETY: dup2 takes two descriptors, and touches no memory.
                check(unsafe { libc::dup2(stream, descriptor) })?;
            }
        }
        if !self.directory.is_null() {
            // SAFETY: the parent keeps the string until the exec.
            check(unsafe { libc::chdir(self.directory) })?;
        }
        if let Some(pgroup) = self.pgroup {
            // SAFETY: setpgid takes two process IDs, and touches no memory.
            check(unsafe { libc::setpgid(0, pgroup) })?;
        }
        if self.lead.session {
            // SAFETY: setsid takes nothing.
            check(unsafe { libc::setsid() })?;
        }
        if self.lead.terminal {
            // SAFETY: TIOCSCTTY takes a number, not a pointer: zero, to take
            // the terminal only if no session has it.
            check(unsafe { libc::ioctl(libc::STDIN_FILENO, libc::TIOCSCTTY as _, 0) })?;
        }
        if self.lead.death_signal != 0 {
            let signal = libc::c_ulong::from(self.lead.death_signal.cast_unsigned());
            // SAFETY: PR_SET_PDEATHSIG takes a signal's number.
            check(unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, signal) })?;
            // A parent that died before the kernel was asked sends nothing
            // now. The spawning thread waits for the exec, so it is with
            // its whole process that it has died.
            // SAFETY: getppid takes nothing.
            if unsafe { libc::getppid() } != self.parent {
                return Err(libc::ESRCH);
            }
        }
        if let Some(qos) = self.lead.qos {
            qos.enter_for_exec();
        }
        self.reset_signals()?;
        Err(self.exec_first())
    }

    /// Gives the child the signals a forked child execs with, without a
    /// handler ever running here, where it would run in the parent's
    /// memory. What the parent handles the child ignores until it has the
    /// spawning thread's blocked signals back in place of all of them,
    /// which also drops one sent since the clone, as the forked child's
    /// copy of the handler would have taken it; after that it has its
    /// default action, which the exec gives a handled signal anyway.
    /// `SIGPIPE`, which Rust ignores, has its default too, as the standard
    /// library's children have.
    fn reset_signals(&self) -> Result<(), c_int> {
        // SAFETY: all zeroes are the default action, with no flag and no
        // signal blocked while it runs.
        let default: libc::sigaction = unsafe { mem::zeroed() };
        let ignore = libc::sigaction {
            sa_sigaction: libc::SIG_IGN,
            ..default
        };
        let bit = |signal: c_int| 1u128.wrapping_shl(signal.cast_unsigned());
        // The signals to have their default action, a bit for each.
        let mut defaults = bit(libc::SIGPIPE);
        let mut action = default;
        for signal in 1..=libc::SIGRTMAX() {
            // SAFETY: sigaction writes the action it is given. It fails for
            // the signals the C library keeps to itself, which nothing
            // sends this process.
            let read = unsafe { libc::sigaction(signal, ptr::null(), &mut action) };
            if read == 0 && !matches!(action.sa_sigaction, libc::SIG_DFL | libc::SIG_IGN) {
                defaults |= bit(signal);
                // SAFETY: sigaction reads the action it is given.
                unsafe { libc::sigaction(signal, &ignore, ptr::null_mut()) };
            }
        }
        // SAFETY: pthread_sigmask reads the set it is given.
        match unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, &self.blocked, ptr::null_mut()) } {
            0 => {}
            error => return Err(error),
        }
        for signal in 1..=libc::SIGRTMAX() {
            if defaults & bit(signal) != 0 {
                // SAFETY: sigaction reads the action it is given.
                unsafe { libc::sigaction(signal, &default, ptr::null_mut()) };
            }
        }
        Ok(())
    }

    /// Execs the first of the plan's programs that is one, and returns the
    /// error if none is: `execvp(3)`'s, which goes on past what is not
    /// there and what may not be run, and reports the latter if it found
    /// it.
    fn exec_first(&self) -> c_int {
        let mut error = libc::ENOENT;
        let mut denied = false;
        let mut program = self.programs;
        loop {
            // SAFETY: the parent keeps the array, which a null pointer
            // ends, until the exec.
            let path = unsafe { *program };
            if path.is_null() {
                break;
            }
            // SAFETY: the parent keeps the path, the two arrays and the
            // strings they point to until the exec.
            unsafe { libc::execve(path, self.argv, self.envp) };
            match errno() {
                libc::EACCES => denied = true,
                missing @ (libc::ENOENT
                | libc::ESTALE
                | libc::ENOTDIR
                | libc::ENODEV
                | libc::ETIMEDOUT) => error = missing,
                other => return other,
            }
            // SAFETY: the array goes on as far as its null pointer, which
            // this one is not.
            program = unsafe { program.add(1) };
        }
        if denied { libc::EACCES } else { error }
    }
}

/// The error of the system call that returned `returned`, if it failed.
fn check(returned: c_int) -> Result<(), c_int> {
    if returned == -1 { Err(errno()) } else { Ok(()) }
}

/// The error of the calling thread's last failed system call: in the
/// child, the spawning thread's, whose thread-local state it runs with.
/// The standard library reads it without allocating.
fn errno() -> c_int {
    io::Error::last_os_error()
        .raw_os_error()
        .unwrap_or(libc::EINVAL)
}
