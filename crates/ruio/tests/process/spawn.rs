//! Children that ruio spawns itself on Linux, for what the standard library
//! forks for.

use std::cell::Cell;
use std::fs;
use std::io::{self, ErrorKind, Read};
use std::mem::MaybeUninit;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::process::ExitStatusExt;
use std::ptr;
use std::sync::Once;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};
use std::thread;

use ruio::io::{AsyncRead, AsyncWrite};
use ruio::process::{Command, Stdio};

use super::{PATIENCE, exits, first_line_pid, pidfd, shell, within};

/// A command that runs `script` in a shell that leads a session.
fn leader(script: &str) -> Command {
    let mut command = shell(script);
    command.setsid(true);
    command
}

thread_local! {
    /// How many times the thread has forked since forks were first counted.
    static FORKS: Cell<usize> = const { Cell::new(0) };
}

/// The forks of the calling thread so far, which the C library counts for
/// it from the first call on: a handler it runs in the thread about to
/// fork, and not for a clone made past it.
fn forks() -> usize {
    extern "C" fn count() {
        FORKS.set(FORKS.get() + 1);
    }
    static COUNTED: Once = Once::new();
    COUNTED.call_once(|| {
        // SAFETY: the handler touches the forking thread's counter alone.
        let registered = unsafe { libc::pthread_atfork(Some(count), None, None) };
        assert_eq!(registered, 0);
    });
    FORKS.get()
}

/// Whether the calling thread has a child of its own, running or not, that
/// it has yet to reap.
fn has_child() -> bool {
    let mut info = MaybeUninit::<libc::siginfo_t>::zeroed();
    let children = libc::WEXITED | libc::WNOHANG | libc::WNOWAIT | libc::__WNOTHREAD;
    // SAFETY: waitid writes the one `siginfo_t` it is given.
    if unsafe { libc::waitid(libc::P_ALL, 0, info.as_mut_ptr(), children) } == 0 {
        return true;
    }
    let err = io::Error::last_os_error();
    assert_eq!(err.raw_os_error(), Some(libc::ECHILD), "{err}");
    false
}

/// A pseudo-terminal: its primary end, and the secondary one a child has
/// for a terminal.
fn pty() -> io::Result<(OwnedFd, OwnedFd)> {
    let flags = libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC;
    // SAFETY: posix_openpt takes flags, and touches no memory.
    let primary = unsafe { libc::posix_openpt(flags) };
    if primary == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the descriptor is new, and nothing else owns it.
    let primary = unsafe { OwnedFd::from_raw_fd(primary) };
    // SAFETY: unlockpt takes a descriptor, and touches no memory.
    if unsafe { libc::unlockpt(primary.as_raw_fd()) } == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: TIOCGPTPEER takes the flags to open the secondary end with.
    let secondary = unsafe { libc::ioctl(primary.as_raw_fd(), libc::TIOCGPTPEER, flags) };
    if secondary == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the descriptor is new, and nothing else owns it.
    Ok((primary, unsafe { OwnedFd::from_raw_fd(secondary) }))
}

/// The signals a `status` file of `/proc` lists under `field`, as a mask.
fn signals(status: &str, field: &str) -> u64 {
    let mask = status.lines().find_map(|line| line.strip_prefix(field));
    u64::from_str_radix(mask.unwrap().trim(), 16).unwrap()
}

/// The standard library forks for a hook, which the count of forks shows;
/// a session leader is spawned with none, and leads its session by the
/// time the spawn returns.
#[ruio::test]
async fn a_session_leader_is_spawned_without_a_fork() -> io::Result<()> {
    let before = forks();
    let mut hooked = shell("exit 0");
    // SAFETY: the hook calls nothing.
    unsafe { hooked.pre_exec(|| Ok(())) };
    assert!(within(hooked.status()).await?.success());
    assert_eq!(forks(), before + 1);

    let mut child = leader("read line; exit 0").stdin(Stdio::piped()).spawn()?;
    assert_eq!(forks(), before + 1, "a session takes no fork");
    let pid = child.id().unwrap().cast_signed();
    // SAFETY: getsid reads a process's session.
    assert_eq!(unsafe { libc::getsid(pid) }, pid, "it leads a session");
    // SAFETY: getpgid reads a process's group.
    assert_eq!(unsafe { libc::getpgid(pid) }, pid, "and its group");
    assert!(within(child.wait()).await?.success());
    Ok(())
}

#[ruio::test]
async fn a_session_leader_has_its_streams_and_its_status() -> io::Result<()> {
    let output = within(leader("cat; echo out; echo err >&2; exit 3").output()).await?;
    assert_eq!(output.status.code(), Some(3));
    assert_eq!(output.stdout, b"out\n", "null input ends cat at once");
    assert_eq!(output.stderr, b"err\n");

    let mut child = leader("cat")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let stdin = child.stdin.take().unwrap();
    let (written, _) = within(stdin.write_all(b"through\n".to_vec())).await;
    written?;
    drop(stdin);
    let stdout = child.stdout.take().unwrap();
    let (read, out) = within(stdout.read_to_end(Vec::new())).await;
    read?;
    assert_eq!(out, b"through\n");
    assert!(within(child.wait()).await?.success());

    // A descriptor, which the command keeps: the pipe ends for its reader
    // once the command has gone too.
    let (mut read, write) = io::pipe()?;
    let mut command = leader("echo there");
    command.stdout(Stdio::fd(write));
    assert!(within(command.status()).await?.success());
    drop(command);
    let mut out = String::new();
    read.read_to_string(&mut out)?;
    assert_eq!(out, "there\n");
    Ok(())
}

/// A descriptor given for a stream is the command's until the stream is
/// set again, by the standard command too: nothing of it stays behind to
/// hold a pipe open. The pipe hangs up once no process has its writing
/// end, which a child another test is spawning has until it execs.
#[test]
fn a_stream_set_again_lets_its_descriptor_go() -> io::Result<()> {
    for through_std in [false, true] {
        let (read, write) = io::pipe()?;
        let mut command = shell("exit 0");
        command.stdout(Stdio::fd(write));
        if through_std {
            command.as_std_mut().stdout(std::process::Stdio::null());
        } else {
            command.stdout(Stdio::null());
        }
        let mut pipe = libc::pollfd {
            fd: read.as_raw_fd(),
            events: 0,
            revents: 0,
        };
        let patience = i32::try_from(PATIENCE.as_millis()).unwrap();
        // SAFETY: poll writes the one `pollfd` it is given.
        let hung_up = unsafe { libc::poll(&mut pipe, 1, patience) };
        assert_eq!(
            hung_up, 1,
            "set through the standard command: {through_std}"
        );
    }
    Ok(())
}

/// The variable that names the test a child of this binary is to run.
const CHILD: &str = "RUIO_PROCESS_CHILD";

/// A process that has closed its standard descriptors has their numbers
/// for what it opens next, the pipes to a child among it, and the child's
/// streams are made of the right ones all the same. It takes a process
/// that can close its own, so this binary runs again, the test below
/// alone.
#[ruio::test]
async fn pipes_numbered_as_the_standard_descriptors_are_the_childs_streams() -> io::Result<()> {
    let child = "spawn::a_process_without_standard_descriptors_spawns";
    let output = Command::new(std::env::current_exe()?)
        .args(["--exact", child, "--nocapture", "--test-threads=1"])
        .env(CHILD, child)
        .output();
    let output = within(output).await?;
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

#[ruio::test]
async fn a_process_without_standard_descriptors_spawns() -> io::Result<()> {
    let child = "spawn::a_process_without_standard_descriptors_spawns";
    if !std::env::var(CHILD).is_ok_and(|named| named == child) {
        return Ok(());
    }
    for descriptor in [libc::STDIN_FILENO, libc::STDOUT_FILENO] {
        // SAFETY: the process runs this test alone, which uses neither.
        unsafe { libc::close(descriptor) };
    }
    let mut child = leader("cat; echo err >&2")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    assert!(
        stdin.as_raw_fd() <= libc::STDERR_FILENO,
        "a pipe had a low number"
    );
    assert!(
        stdout.as_raw_fd() <= libc::STDERR_FILENO,
        "and the next one"
    );
    let (written, _) = within(stdin.write_all(b"through\n".to_vec())).await;
    written?;
    drop(stdin);
    let (read, out) = within(stdout.read_to_end(Vec::new())).await;
    read?;
    assert_eq!(out, b"through\n");
    let (read, err) = within(child.stderr.take().unwrap().read_to_end(Vec::new())).await;
    read?;
    assert_eq!(err, b"err\n");
    assert!(within(child.wait()).await?.success());
    Ok(())
}

#[ruio::test]
async fn a_session_leader_execs_as_the_command_says() -> io::Result<()> {
    // A program named, not given by its path, in an environment of one
    // variable: found where `execvp` looks without a PATH.
    let mut only = Command::new("env");
    only.arg("-0").env_clear().env("ONLY", "this").setsid(true);
    let output = within(only.output()).await?;
    assert!(output.status.success());
    assert_eq!(output.stdout, b"ONLY=this\0");

    // The parent's environment, but for what the command sets and removes.
    assert!(std::env::var_os("PATH").is_some());
    let mut changed = Command::new("env");
    changed.arg("-0").env("ADDED", "yes").env_remove("PATH");
    let output = within(changed.setsid(true).output()).await?;
    let variables: Vec<_> = output.stdout.split_inclusive(|&byte| byte == 0).collect();
    assert!(variables.contains(&&b"ADDED=yes\0"[..]));
    assert!(
        !variables
            .iter()
            .any(|variable| variable.starts_with(b"PATH="))
    );
    assert_eq!(variables.len(), std::env::vars_os().count());

    // The name the command gives the program, and its directory.
    let mut renamed = Command::new("/bin/sh");
    renamed.arg0("renamed").args(["-c", "echo $0; pwd"]);
    let output = within(renamed.current_dir("/usr").setsid(true).output()).await?;
    assert_eq!(output.stdout, b"renamed\n/usr\n");
    Ok(())
}

/// The child's own failures are the spawn's, and no child is left of one.
#[ruio::test]
async fn a_session_leader_that_cannot_exec_fails_the_spawn() {
    assert!(!has_child());
    let kind = |command: &mut Command| command.setsid(true).spawn().unwrap_err().kind();
    assert_eq!(
        kind(&mut Command::new("/nonexistent/program")),
        ErrorKind::NotFound
    );
    assert_eq!(kind(&mut Command::new("")), ErrorKind::NotFound);
    // There, but no program.
    assert_eq!(kind(&mut Command::new("/")), ErrorKind::PermissionDenied);
    // Looked for on the child's PATH, not the parent's.
    assert_eq!(
        kind(Command::new("sh").env("PATH", "/nonexistent")),
        ErrorKind::NotFound
    );
    // What the child does before the exec fails the spawn as well.
    assert_eq!(
        kind(shell("exit 0").current_dir("/nonexistent")),
        ErrorKind::NotFound
    );
    assert!(!has_child(), "each was reaped");
}

/// Only a process with a controlling terminal can open `/dev/tty`.
#[ruio::test]
async fn a_session_leader_takes_the_terminal_on_its_input() -> io::Result<()> {
    let (_primary, secondary) = pty()?;
    let mut command = leader("true </dev/tty && echo has || echo lacks");
    command.stdin(Stdio::fd(secondary)).stderr(Stdio::null());
    let output = within(command.output()).await?;
    assert_eq!(output.stdout, b"lacks\n", "a new session has none");
    let output = within(command.controlling_terminal(true).output()).await?;
    assert_eq!(output.stdout, b"has\n");

    // No terminal to take, and no session to take one for.
    let err = leader("exit 0")
        .controlling_terminal(true)
        .stdin(Stdio::null())
        .spawn()
        .unwrap_err();
    assert_eq!(err.raw_os_error(), Some(libc::ENOTTY));
    let (_primary, secondary) = pty()?;
    let err = shell("exit 0")
        .controlling_terminal(true)
        .stdin(Stdio::fd(secondary))
        .spawn()
        .unwrap_err();
    assert_eq!(err.raw_os_error(), Some(libc::EPERM));
    Ok(())
}

/// The child has blocked what the spawning thread has, not the signals the
/// spawn blocks around its clone, and `SIGPIPE` kills it, though Rust
/// ignores it here.
#[ruio::test]
async fn a_session_leader_has_the_spawning_threads_signals() -> io::Result<()> {
    let mut usr2 = MaybeUninit::<libc::sigset_t>::uninit();
    let mut before = MaybeUninit::<libc::sigset_t>::uninit();
    // SAFETY: sigemptyset writes the set it is given.
    unsafe { libc::sigemptyset(usr2.as_mut_ptr()) };
    // SAFETY: sigaddset reads and writes the set sigemptyset wrote.
    unsafe { libc::sigaddset(usr2.as_mut_ptr(), libc::SIGUSR2) };
    // SAFETY: pthread_sigmask reads the one set and writes the other.
    unsafe { libc::pthread_sigmask(libc::SIG_BLOCK, usr2.as_ptr(), before.as_mut_ptr()) };
    let ours = signals(&fs::read_to_string("/proc/thread-self/status")?, "SigBlk:");
    let output = Command::new("cat")
        .arg("/proc/self/status")
        .setsid(true)
        .output();
    // SAFETY: pthread_sigmask reads the set it wrote above.
    unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, before.as_ptr(), ptr::null_mut()) };
    assert_ne!(ours & 1 << (libc::SIGUSR2 - 1), 0);
    let status = String::from_utf8(within(output).await?.stdout).unwrap();
    assert_eq!(signals(&status, "SigBlk:"), ours);

    let status = within(leader("kill -s PIPE $$; echo ignored").status()).await?;
    assert_eq!(status.signal(), Some(libc::SIGPIPE));
    Ok(())
}

/// A signal the parent handles reaches a child that has yet to exec, which
/// shares the parent's memory, and neither runs the parent's handler there
/// nor kills the child, which a forked child's own copy of the handler
/// would not have let it. The program the child execs has the signal's
/// default action, as after any exec.
///
/// The children join a group that is signalled all the while, and leave
/// it as they come to lead their sessions, before they exec: so it is
/// before the exec that the signal reaches each, and no later. The group
/// is led by a process that ignores the signal, and this process, which
/// handles it, is not in it.
#[ruio::test]
async fn a_signal_the_parent_handles_is_dropped_before_the_exec() -> io::Result<()> {
    static PARENT: AtomicI32 = AtomicI32::new(0);
    static ELSEWHERE: AtomicUsize = AtomicUsize::new(0);
    static STOP: AtomicBool = AtomicBool::new(false);
    extern "C" fn handle(_: libc::c_int) {
        // SAFETY: getpid takes nothing.
        if unsafe { libc::getpid() } != PARENT.load(Ordering::Relaxed) {
            ELSEWHERE.fetch_add(1, Ordering::Relaxed);
        }
    }
    let signal = libc::SIGRTMIN() + 7;
    // SAFETY: getpid takes nothing.
    PARENT.store(unsafe { libc::getpid() }, Ordering::Relaxed);
    // SAFETY: signal takes an action, here to ignore the signal, which the
    // group's leader then does too.
    unsafe { libc::signal(signal, libc::SIG_IGN) };
    let group = Command::new("sleep")
        .arg("30")
        .process_group(0)
        .kill_on_drop(true)
        .spawn()?;
    let pgid = group.id().unwrap().cast_signed();
    let handler = handle as extern "C" fn(libc::c_int) as libc::sighandler_t;
    // SAFETY: the handler makes a system call and counts, no more.
    unsafe { libc::signal(signal, handler) };
    let signaller = thread::spawn(move || {
        while !STOP.load(Ordering::Relaxed) {
            // SAFETY: kill takes a group and a signal, and touches no
            // memory.
            unsafe { libc::kill(-pgid, signal) };
        }
    });

    let mut exits = Vec::new();
    for _ in 0..50 {
        exits.push(within(leader("exit 0").process_group(pgid).status()).await);
    }
    STOP.store(true, Ordering::Relaxed);
    signaller.join().unwrap();
    let status = Command::new("cat")
        .arg("/proc/self/status")
        .setsid(true)
        .output();
    // SAFETY: signal takes an action, here the default one.
    unsafe { libc::signal(signal, libc::SIG_DFL) };
    for exit in exits {
        assert_eq!(exit?.code(), Some(0), "the signal killed no child");
    }
    assert_eq!(
        ELSEWHERE.load(Ordering::Relaxed),
        0,
        "nor was handled in one"
    );
    let status = String::from_utf8(within(status).await?.stdout).unwrap();
    assert_eq!(signals(&status, "SigIgn:") & 1 << (signal - 1), 0);
    Ok(())
}

/// A session leader leads a group, which `kill_on_drop` kills with it.
#[ruio::test]
async fn kill_on_drop_kills_the_group_of_a_session_leader() -> io::Result<()> {
    let child = leader("sleep 30 & echo $!; wait")
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let job = pidfd(first_line_pid(child.stdout.as_ref().unwrap()).await);
    let leader = pidfd(child.id().unwrap());
    drop(child);
    assert!(exits(&leader));
    assert!(exits(&job), "the background job went with its group");
    Ok(())
}

/// A child is sent the signal it is to die by as the thread that spawned
/// it exits, and not while that thread lives. It need lead no session
/// for ruio to spawn it, in the group the command gives it.
#[ruio::test]
async fn a_child_dies_with_the_thread_that_spawned_it() -> io::Result<()> {
    let mut command = shell("exec /bin/sleep 30");
    command.parent_death_signal(libc::SIGTERM);
    let mut child = thread::spawn(move || command.spawn()).join().unwrap()?;
    let status = within(child.wait()).await?;
    assert_eq!(status.signal(), Some(libc::SIGTERM));

    let before = forks();
    let mut child = shell("exec /bin/sleep 30")
        .parent_death_signal(libc::SIGTERM)
        .process_group(0)
        .spawn()?;
    assert_eq!(forks(), before);
    let pid = child.id().unwrap().cast_signed();
    // SAFETY: getpgid reads a process's group.
    assert_eq!(unsafe { libc::getpgid(pid) }, pid, "it leads its group");
    // SAFETY: getsid reads a process's session.
    assert_ne!(unsafe { libc::getsid(pid) }, pid, "and no session");
    assert!(child.try_wait()?.is_none(), "its thread lives");
    within(child.kill()).await?;

    let err = shell("exit 0").parent_death_signal(-1).spawn().unwrap_err();
    assert_eq!(err.raw_os_error(), Some(libc::EINVAL));
    Ok(())
}

/// The nice value in a `stat` file of `/proc`: the nineteenth field, the
/// seventeenth past the name in its brackets, which may have spaces.
fn nice(stat: &str) -> i32 {
    let fields = &stat[stat.rfind(')').unwrap()..];
    fields.split_whitespace().nth(17).unwrap().parse().unwrap()
}

/// The child runs in the class the command gives it, by what a process
/// reads of itself: its nice value and its timer slack.
#[ruio::test]
async fn a_child_runs_in_the_class_of_the_command() -> io::Result<()> {
    let ours = nice(&fs::read_to_string("/proc/thread-self/stat")?);
    for (qos, nice_value, slack) in [
        (ruio::Qos::Utility, ours.max(10), "4000000"),
        (ruio::Qos::Background, 19, "30000000"),
    ] {
        let output = Command::new("cat")
            .args(["/proc/self/stat", "/proc/self/timerslack_ns"])
            .qos(qos)
            .output();
        let output = String::from_utf8(within(output).await?.stdout).unwrap();
        let (stat, timer_slack) = output.trim_end().rsplit_once('\n').unwrap();
        assert_eq!((nice(stat), timer_slack), (nice_value, slack), "{qos:?}");
    }
    Ok(())
}

/// What ruio has not seen a command told it does not spawn itself, and so
/// not as a session leader, rather than spawn it without.
#[ruio::test]
async fn a_command_not_seen_whole_leads_no_session() -> io::Result<()> {
    let invalid = |command: &mut Command| {
        let err = command.setsid(true).spawn().unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput, "{err}");
    };
    let mut hooked = shell("exit 0");
    // SAFETY: the hook calls nothing.
    unsafe { hooked.pre_exec(|| Ok(())) };
    invalid(&mut hooked);
    // SAFETY: getuid takes nothing.
    invalid(shell("exit 0").uid(unsafe { libc::getuid() }));
    // SAFETY: getgid takes nothing.
    invalid(shell("exit 0").gid(unsafe { libc::getgid() }));
    invalid(&mut Command::from(std::process::Command::new("/bin/true")));
    invalid(&mut shell("exit\0"));
    let mut reached = shell("exit 0");
    reached.as_std_mut();
    invalid(&mut reached);

    // A stream that is the standard library's, a descriptor given as
    // itself among them, until one of ruio's replaces it.
    let mut command = shell("exit 0");
    invalid(command.stdout(std::process::Stdio::null()));
    invalid(command.stdout(io::pipe()?.1));
    assert!(
        within(command.stdout(Stdio::null()).status())
            .await?
            .success()
    );
    Ok(())
}
