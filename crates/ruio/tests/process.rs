//! Child processes inside the runtime.
//!
//! Tests run at once in one process, so each signals and waits for its own
//! children only.

#![cfg(all(ruio_io, unix))]

#[cfg(ruio_uring)]
#[path = "process/spawn.rs"]
mod spawn;
mod support;

use std::future::{Future, poll_fn};
use std::io::{self, ErrorKind, IoSlice};
use std::mem::MaybeUninit;
use std::os::fd::AsRawFd;
#[cfg(ruio_uring)]
use std::os::fd::{AsFd, FromRawFd, OwnedFd};
use std::os::unix::process::ExitStatusExt;
use std::pin::{Pin, pin};
use std::process::Stdio;
use std::task::Poll;
use std::time::{Duration, Instant};

use ruio::io::{AsyncRead, AsyncWrite};
use ruio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};

use support::{PATIENCE, within};

fn assert_send<T: Send>(_: &T) {}

fn shell(script: &str) -> Command {
    let mut command = Command::new("/bin/sh");
    command.args(["-c", script]);
    command
}

/// Two cores, on two CPUs if the machine has them.
fn two() -> ruio::Cores {
    let all = ruio::Cores::all().unwrap();
    ruio::Cores::cpus(all.cpu_list().iter().copied().cycle().take(2))
}

/// Polls `future` once, where it lies, and says whether it is pending.
async fn pending_once<F: Future + Unpin>(future: &mut F) -> bool {
    poll_fn(|cx| Poll::Ready(Pin::new(&mut *future).poll(cx).is_pending())).await
}

/// A pidfd for the process with ID `pid`.
#[cfg(ruio_uring)]
fn pidfd(pid: u32) -> OwnedFd {
    // SAFETY: pidfd_open takes a process ID and flags, and touches no memory.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    assert!(fd >= 0, "pidfd_open: {}", io::Error::last_os_error());
    // SAFETY: the descriptor is new, and nothing else owns it.
    unsafe { OwnedFd::from_raw_fd(i32::try_from(fd).unwrap()) }
}

/// Whether the process `pidfd` refers to exits within `PATIENCE`.
#[cfg(ruio_uring)]
fn exits(pidfd: impl AsFd) -> bool {
    let mut poll = libc::pollfd {
        fd: pidfd.as_fd().as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    let timeout = i32::try_from(PATIENCE.as_millis()).unwrap();
    // SAFETY: poll writes the one `pollfd` it is given.
    unsafe { libc::poll(&mut poll, 1, timeout) == 1 }
}

/// Whether the child with process ID `pid` is still to be reaped.
fn unreaped(pid: u32) -> bool {
    let mut info = MaybeUninit::<libc::siginfo_t>::zeroed();
    // SAFETY: waitid writes the one `siginfo_t` it is given.
    let waited = unsafe {
        libc::waitid(
            libc::P_PID,
            pid,
            info.as_mut_ptr(),
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        )
    };
    if waited == 0 {
        return true;
    }
    let err = io::Error::last_os_error();
    assert_eq!(err.raw_os_error(), Some(libc::ECHILD), "{err}");
    false
}

/// The first line the child writes, a process ID of the script's.
#[cfg(ruio_uring)]
async fn first_line_pid(stdout: &ChildStdout) -> u32 {
    let mut line = Vec::new();
    while !line.contains(&b'\n') {
        let (read, buf) = within(stdout.read(Vec::with_capacity(64))).await;
        assert_ne!(read.unwrap(), 0, "the output ended without a line");
        line.extend_from_slice(&buf);
    }
    let line = String::from_utf8(line).unwrap();
    line.lines().next().unwrap().trim().parse().unwrap()
}

#[ruio::test]
async fn a_child_is_spawned_and_waited_for() -> io::Result<()> {
    let status = within(shell("exit 3").status()).await?;
    assert_eq!(status.code(), Some(3));
    let mut child = shell("exit 0").spawn()?;
    let pid = child.id().unwrap();
    let wait = child.wait();
    assert_send(&wait);
    assert!(within(wait).await?.success());
    assert_eq!(child.id(), None, "reaped");
    assert!(!unreaped(pid));
    // The status is kept.
    assert!(within(child.wait()).await?.success());
    assert!(child.try_wait()?.unwrap().success());
    let err = Command::new("/nonexistent/program").spawn().unwrap_err();
    assert_eq!(err.kind(), ErrorKind::NotFound);
    Ok(())
}

#[cfg(ruio_uring)]
#[test]
fn an_exited_child_needs_no_ring() -> io::Result<()> {
    use futures_util::FutureExt as _;

    assert!(ruio::uring::foreign_ring().is_none());
    let mut child = shell("exit 23").stdin(Stdio::piped()).spawn()?;
    assert!(exits(child.pidfd()));

    let status = child.wait().now_or_never().unwrap()?;
    assert_eq!(status.code(), Some(23));
    assert!(child.stdin.is_none());
    assert_eq!(child.wait().now_or_never().unwrap()?, status);
    Ok(())
}

#[ruio::test]
async fn output_collects_both_streams_with_no_input() -> io::Result<()> {
    let output = shell("cat; echo out; echo err >&2; exit 2").output();
    assert_send(&output);
    let output = within(output).await?;
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(
        output.stdout, b"out\n",
        "the input is null, so cat ends at once"
    );
    assert_eq!(output.stderr, b"err\n");
    // Streams set explicitly stay as they are.
    let output = within(shell("echo out").stdout(Stdio::null()).output()).await?;
    assert!(output.stdout.is_empty());
    Ok(())
}

/// A stream given as a descriptor, which the command keeps: the pipe ends
/// for its reader once the command has gone too.
#[ruio::test]
async fn a_descriptor_is_a_childs_stream() -> io::Result<()> {
    use std::io::Read;

    let (mut read, write) = io::pipe()?;
    let mut command = shell("echo there");
    command.stdout(ruio::process::Stdio::fd(write));
    assert!(within(command.status()).await?.success());
    drop(command);
    let mut out = String::new();
    read.read_to_string(&mut out)?;
    assert_eq!(out, "there\n");
    Ok(())
}

/// Whatever the standard library takes for a stream is one here, passed on
/// by a function generic over it too, as a command that wraps this one and
/// another runtime's passes its own on.
#[ruio::test]
async fn a_stream_is_whatever_the_standard_library_takes() -> io::Result<()> {
    fn pass_on(command: &mut Command, cfg: impl Into<Stdio>) {
        command.stdout(cfg);
    }
    let (mut read, write) = io::pipe()?;
    let mut command = shell("echo there");
    pass_on(&mut command, write);
    assert!(within(command.status()).await?.success());
    drop(command);
    let mut out = String::new();
    io::Read::read_to_string(&mut read, &mut out)?;
    assert_eq!(out, "there\n");
    Ok(())
}

/// A megabyte through `cat`, written by one task while another reads, so
/// that neither pipe's buffer stalls the child.
#[ruio::test]
async fn data_goes_through_the_childs_pipes() -> io::Result<()> {
    let data: Vec<u8> = (0..1 << 20).map(|index| (index % 251) as u8).collect();
    let mut child = Command::new("cat")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let stdin = child.stdin.take().unwrap();
    let expected = data.clone();
    let writer = ruio::spawn(async move {
        let (written, _) = stdin.write_all(data).await;
        // Dropped here, which closes the pipe: cat's input ends.
        written
    });
    let stdout = child.stdout.take().unwrap();
    let (read, out) = within(stdout.read_to_end(Vec::new())).await;
    assert_eq!(read?, expected.len());
    assert!(out == expected);
    within(writer).await.unwrap()?;
    assert!(within(child.wait()).await?.success());
    Ok(())
}

/// Everything `stdout` has, to its end, read with its poll method into a
/// buffer of the caller's.
async fn poll_read_to_end(stdout: &mut ChildStdout) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut buf = [MaybeUninit::<u8>::uninit(); 4096];
    loop {
        let read = poll_fn(|cx| stdout.poll_read(cx, &mut buf)).await?;
        if read == 0 {
            return Ok(out);
        }
        // SAFETY: the read initialized the first `read` bytes.
        out.extend_from_slice(unsafe { std::slice::from_raw_parts(buf.as_ptr().cast(), read) });
    }
}

/// A megabyte through `cat` with the poll methods, written by one task from
/// the caller's buffer while another reads into its own, so that the pipes
/// fill and both sides wait.
#[ruio::test]
async fn data_goes_through_the_childs_pipes_with_poll_methods() -> io::Result<()> {
    let data: Vec<u8> = (0..1 << 20).map(|index| (index % 251) as u8).collect();
    let mut child = Command::new("cat")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut stdin = child.stdin.take().unwrap();
    let expected = data.clone();
    let writer = ruio::spawn(async move {
        let mut done = 0;
        while done < data.len() {
            let written = poll_fn(|cx| stdin.poll_write(cx, &data[done..])).await?;
            assert_ne!(written, 0);
            done += written;
        }
        // Dropped here, which closes the pipe: cat's input ends.
        io::Result::Ok(())
    });
    let mut stdout = child.stdout.take().unwrap();
    let out = within(poll_read_to_end(&mut stdout)).await?;
    assert_eq!(out.len(), expected.len());
    assert!(out == expected);
    within(writer).await.unwrap()?;
    assert!(within(child.wait()).await?.success());
    Ok(())
}

#[cfg(ruio_uring)]
#[ruio::test]
async fn a_bulk_reader_retries_once_then_parks() -> io::Result<()> {
    use std::io::Write;

    let (reader, mut writer) = std::io::pipe()?;
    let mut stdout = ChildStdout::try_from(std::process::ChildStdout::from(OwnedFd::from(reader)))?;
    writer.write_all(&[7; libc::PIPE_BUF])?;
    let mut buf = [MaybeUninit::uninit(); libc::PIPE_BUF];
    assert_eq!(
        within(poll_fn(|cx| stdout.poll_read(cx, &mut buf))).await?,
        buf.len()
    );

    let ops = || ruio::driver().stats().operations;
    let before = ops();
    // The writer stays open. The first empty read schedules a retry;
    // without a refill the next must arm a real wait, not spin.
    let mut polls = 0;
    within(poll_fn(|cx| {
        assert!(stdout.poll_read(cx, &mut buf).is_pending());
        if polls == 0 {
            assert_eq!(ops(), before);
            polls += 1;
            Poll::Pending
        } else {
            assert_eq!(ops(), before + 1);
            Poll::Ready(())
        }
    }))
    .await;
    drop(writer);
    assert_eq!(
        within(poll_fn(|cx| stdout.poll_read(cx, &mut buf))).await?,
        0
    );
    Ok(())
}

/// A vectored write gives its buffers' bytes one after the other.
#[ruio::test]
async fn poll_write_vectored_writes_the_buffers_in_order() -> io::Result<()> {
    let mut child = Command::new("cat")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut stdin = child.stdin.take().unwrap();
    let parts: [&[u8]; 4] = [b"one ", b"", b"two ", b"three"];
    let bufs = parts.map(IoSlice::new);
    let written = within(poll_fn(|cx| stdin.poll_write_vectored(cx, &bufs))).await?;
    assert_eq!(written, 13, "an empty pipe has room for them all");
    drop(stdin);
    let mut stdout = child.stdout.take().unwrap();
    let out = within(poll_read_to_end(&mut stdout)).await?;
    assert_eq!(out, b"one two three");
    assert!(within(child.wait()).await?.success());
    Ok(())
}

/// The calls made with no wait: a read of an empty pipe would block, and
/// one once the pipe is readable takes what arrived; a write to a pipe with
/// room goes at once.
#[ruio::test]
async fn try_read_and_try_write_wait_for_nothing() -> io::Result<()> {
    let mut child = Command::new("cat")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let mut buf = [0; 64];
    let err = stdout.try_read(&mut buf).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::WouldBlock, "nothing has arrived");
    within(stdin.writable()).await?;
    assert_eq!(stdin.try_write(b"ping ")?, 5);
    let bufs = [IoSlice::new(b"pi"), IoSlice::new(b"ng")];
    assert_eq!(stdin.try_write_vectored(&bufs)?, 4);
    let mut out = Vec::new();
    while out.len() < 9 {
        within(stdout.readable()).await?;
        // Readable, and read by nothing else, so there is something.
        let read = stdout.try_read(&mut buf)?;
        assert_ne!(read, 0, "the output ended early");
        out.extend_from_slice(&buf[..read]);
    }
    assert_eq!(out, b"ping ping");
    drop(stdin);
    within(stdout.readable()).await?;
    assert_eq!(stdout.try_read(&mut buf)?, 0, "the end");
    assert!(within(child.wait()).await?.success());
    Ok(())
}

/// A poll read of a child's standard error, which waits for the child to
/// write, as standard output's does.
#[ruio::test]
async fn stderr_is_read_with_its_poll_method() -> io::Result<()> {
    let mut child = shell("sleep 0.05; echo err >&2")
        .stderr(Stdio::piped())
        .spawn()?;
    let mut stderr = child.stderr.take().unwrap();
    let mut buf = [MaybeUninit::<u8>::uninit(); 16];
    let read = within(poll_fn(|cx| stderr.poll_read(cx, &mut buf))).await?;
    // SAFETY: the read initialized the first `read` bytes.
    let out = unsafe { std::slice::from_raw_parts(buf.as_ptr().cast::<u8>(), read) };
    assert_eq!(out, b"err\n");
    assert_eq!(
        within(poll_fn(|cx| stderr.poll_read(cx, &mut buf))).await?,
        0
    );
    assert!(within(child.wait()).await?.success());
    Ok(())
}

#[test]
fn the_pipes_are_send_and_sync() {
    fn assert_send_sync<T: Send + Sync + Unpin>() {}
    assert_send_sync::<ChildStdin>();
    assert_send_sync::<ChildStdout>();
    assert_send_sync::<ChildStderr>();
}

#[ruio::test]
async fn wait_with_output_reads_the_pipes_and_closes_the_input() -> io::Result<()> {
    let child = Command::new("cat")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    child.stdin.as_ref().unwrap().write_all("piped").await.0?;
    let output = within(child.wait_with_output()).await?;
    assert!(output.status.success());
    assert_eq!(
        (&output.stdout[..], &output.stderr[..]),
        (&b"piped"[..], &b""[..])
    );
    assert_eq!(
        output.stderr.capacity(),
        0,
        "an empty capture owns no buffer"
    );
    Ok(())
}

#[ruio::test]
async fn a_child_is_killed() -> io::Result<()> {
    let mut child = shell("exec /bin/sleep 30").kill_on_drop(true).spawn()?;
    assert!(child.try_wait()?.is_none(), "still running");
    child.start_kill()?;
    let status = within(child.wait()).await?;
    assert_eq!(status.signal(), Some(libc::SIGKILL));
    // Killing what has exited does nothing.
    child.start_kill()?;
    assert_eq!(child.id(), None);
    assert_eq!(child.try_wait()?, Some(status));
    assert_eq!(within(child.wait()).await?, status);

    let mut child = shell("exec /bin/sleep 30").kill_on_drop(true).spawn()?;
    within(child.kill()).await?;
    assert_eq!(child.try_wait()?.unwrap().signal(), Some(libc::SIGKILL));
    Ok(())
}

#[cfg(ruio_uring)]
#[ruio::test]
async fn a_child_is_signalled_through_its_pidfd() -> io::Result<()> {
    let mut child = shell("sleep 30").spawn()?;
    child.signal(libc::SIGTERM)?;
    assert_eq!(within(child.wait()).await?.signal(), Some(libc::SIGTERM));
    let err = child.signal(libc::SIGTERM).unwrap_err();
    assert_eq!(err.raw_os_error(), Some(libc::ESRCH), "reaped");
    Ok(())
}

/// Writing to the input of a child that has exited fails, rather than
/// raising `SIGPIPE`. A child that another test spawns at the same moment
/// can hold a copy of the pipe's reading end until it execs, so the write
/// is tried until every copy is gone.
#[ruio::test]
async fn writing_to_an_exited_child_fails() -> io::Result<()> {
    let mut child = shell("exit 0").stdin(Stdio::piped()).spawn()?;
    let stdin = child.stdin.take().unwrap();
    assert!(within(child.wait()).await?.success());
    let deadline = Instant::now() + PATIENCE;
    loop {
        let (written, _) = within(stdin.write_all("too late")).await;
        match written {
            Err(err) if err.kind() == ErrorKind::BrokenPipe => return Ok(()),
            Err(err) => return Err(err),
            Ok(()) => assert!(Instant::now() < deadline, "the pipe is still read"),
        }
        ruio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// A wait dropped before the child exits, under a timeout, leaves the child
/// and its status to the next wait.
#[ruio::test]
async fn a_wait_cut_short_leaves_the_status_to_the_next() -> io::Result<()> {
    let mut child = shell("IFS= read -r line; exit 6")
        .stdin(Stdio::piped())
        .spawn()?;
    let stdin = child.stdin.take().unwrap();
    {
        let mut wait = pin!(child.wait());
        assert!(pending_once(&mut wait).await);
    }
    assert!(child.id().is_some());
    drop(stdin);
    assert_eq!(within(child.wait()).await?.code(), Some(6));
    Ok(())
}

#[cfg(ruio_uring)]
#[ruio::test]
async fn dropping_a_notified_wait_leaves_the_status_to_the_next() -> io::Result<()> {
    use std::sync::Arc;
    use std::task::{Context, Wake, Waker};

    struct Notified(ruio::sync::Notify);

    impl Wake for Notified {
        fn wake(self: Arc<Self>) {
            self.0.notify_one();
        }
    }

    let mut child = shell("IFS= read -r line; exit 6")
        .stdin(Stdio::piped())
        .spawn()?;
    let pid = child.id().unwrap();
    let stdin = child.stdin.take();
    {
        let mut wait = pin!(child.wait());
        let signal = Arc::new(Notified(ruio::sync::Notify::new()));
        let waker = Waker::from(Arc::clone(&signal));
        assert!(
            wait.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(stdin);
        // Drive the ring until it wakes the wait, without polling the wait
        // again to consume the notification.
        within(signal.0.notified()).await;
    }
    assert!(unreaped(pid));
    assert_eq!(within(child.wait()).await?.code(), Some(6));
    Ok(())
}

/// A child spawned in a group of its own leads it, and its group, its
/// background job with it, is signalled as one.
#[cfg(ruio_uring)]
#[ruio::test]
async fn a_childs_group_is_signalled_through_its_pidfd() -> io::Result<()> {
    let mut child = shell("sleep 30 & echo $!; wait")
        .stdout(Stdio::piped())
        .process_group(0)
        .spawn()?;
    let pid = child.id().unwrap();
    // SAFETY: getpgid reads a process's group.
    let pgid = unsafe { libc::getpgid(pid.cast_signed()) };
    assert_eq!(pgid, pid.cast_signed(), "it leads a group of its own");
    let job = pidfd(first_line_pid(child.stdout.as_ref().unwrap()).await);
    child.signal_group(libc::SIGTERM)?;
    assert_eq!(within(child.wait()).await?.signal(), Some(libc::SIGTERM));
    assert!(exits(&job), "the background job went with its group");
    Ok(())
}

/// A child that leads no group has none to signal, and the parent's own is
/// not signalled in its place: the signal is one that would do nothing to
/// the tests if it were.
#[cfg(ruio_uring)]
#[ruio::test]
async fn a_child_without_a_group_has_none_to_signal() -> io::Result<()> {
    let mut child = shell("sleep 30").spawn()?;
    let err = child.signal_group(libc::SIGWINCH).unwrap_err();
    assert_eq!(err.raw_os_error(), Some(libc::ESRCH));
    within(child.kill()).await?;
    Ok(())
}

/// A child dropped with `kill_on_drop` is killed with its group, the
/// background job it started among them, even once the child itself has
/// gone.
#[cfg(ruio_uring)]
#[ruio::test]
async fn kill_on_drop_kills_the_group_a_child_leads() -> io::Result<()> {
    let child = shell("sleep 30 & echo $!; wait")
        .stdout(Stdio::piped())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()?;
    let job = pidfd(first_line_pid(child.stdout.as_ref().unwrap()).await);
    let leader = pidfd(child.id().unwrap());
    drop(child);
    assert!(exits(&leader));
    assert!(exits(&job), "the background job went with its group");

    // A leader reaped first: its job is killed all the same.
    let mut child = shell("sleep 30 & echo $!")
        .stdout(Stdio::piped())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()?;
    let job = pidfd(first_line_pid(child.stdout.as_ref().unwrap()).await);
    assert!(within(child.wait()).await?.success());
    drop(child);
    assert!(exits(&job));
    Ok(())
}

/// A child dropped while it runs is reaped as it exits, by the reaper.
#[ruio::test]
async fn a_dropped_child_is_reaped_as_it_exits() -> io::Result<()> {
    let child = shell("sleep 0.05").spawn()?;
    let pid = child.id().unwrap();
    drop(child);
    let deadline = Instant::now() + PATIENCE;
    while unreaped(pid) {
        assert!(Instant::now() < deadline, "still a zombie");
        ruio::time::sleep(Duration::from_millis(5)).await;
    }
    Ok(())
}

// watchOS forbids fork, which pre_exec needs, so the standard library
// fails such a spawn there as Unsupported.
#[cfg(not(target_os = "watchos"))]
#[ruio::test]
async fn pre_exec_runs_in_the_child() -> io::Result<()> {
    let mut command = shell("exec /bin/sleep 30");
    command.kill_on_drop(true);
    let new_session = || {
        // SAFETY: setsid makes a session, and touches no memory.
        if unsafe { libc::setsid() } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    };
    // SAFETY: the closure calls setsid alone, which is async-signal-safe.
    unsafe { command.pre_exec(new_session) };
    let mut child = command.spawn()?;
    let pid = child.id().unwrap();
    // SAFETY: getsid reads a process's session.
    let sid = unsafe { libc::getsid(pid.cast_signed()) };
    assert_eq!(sid, pid.cast_signed(), "it leads a session of its own");
    within(child.kill()).await?;

    let mut command = shell("exit 0");
    // SAFETY: the closure calls nothing.
    unsafe { command.pre_exec(|| Err(io::Error::from_raw_os_error(libc::EPERM))) };
    let err = command.spawn().unwrap_err();
    assert_eq!(err.raw_os_error(), Some(libc::EPERM));
    Ok(())
}

/// A child spawned on one core is waited for on another, and a wait that
/// began on one core moves to another while in flight.
#[test]
fn a_child_is_waited_for_on_any_core() {
    let outputs = two()
        .run(|core| async move {
            if core.index() != 0 {
                return None;
            }
            let mut child: Child = shell("exit 4").spawn().unwrap();
            let elsewhere = ruio::spawn_on(1, async move {
                let status = child.wait().await.unwrap();
                (status.code(), ruio::core().unwrap().index())
            });
            let waited = within(elsewhere).await.unwrap();

            let mut child = shell("IFS= read -r line; exit 8")
                .stdin(Stdio::piped())
                .spawn()
                .unwrap();
            let stdin = child.stdin.take().unwrap();
            let mut wait = Box::pin(async move { child.wait().await });
            assert!(pending_once(&mut wait).await, "queued on this core");
            let elsewhere = ruio::spawn_on(1, async move {
                assert!(pending_once(&mut wait).await, "queued on the other core");
                drop(stdin);
                wait.await
            });
            let moved = within(elsewhere).await.unwrap().unwrap();

            let output = ruio::spawn_on(1, shell("echo far").output()).await.unwrap();
            Some((waited, moved.code(), output.unwrap().stdout))
        })
        .unwrap();
    let (waited, moved, stdout) = outputs.into_iter().next().flatten().unwrap();
    assert_eq!(waited, (Some(4), 1));
    assert_eq!(moved, Some(8));
    assert_eq!(stdout, b"far\n");
}

/// A full stderr must not hold up further writes to stdout (or vice versa).
#[ruio::test]
async fn output_drains_both_pipes_under_pressure() -> io::Result<()> {
    let chunk = "0123456789abcdef".repeat(256);
    let output = within(
        shell(
            "i=0; while [ \"$i\" -lt 256 ]; do
                   printf '%s' \"$1\"; printf '%s' \"$1\" >&2
                   i=$((i+1))
               done; exit 23",
        )
        .args(["pressure", &chunk])
        .output(),
    )
    .await?;
    assert_eq!(output.status.code(), Some(23));
    assert_eq!(output.stdout, chunk.repeat(256).as_bytes());
    assert_eq!(output.stderr, output.stdout);
    Ok(())
}

/// The close of the reading end must wake a write already waiting for room.
#[ruio::test]
async fn a_waiting_write_wakes_on_broken_pipe() -> io::Result<()> {
    let mut child = shell("exec /bin/sleep 30")
        .stdin(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut stdin = child.stdin.take().unwrap();
    let data = [0; 16 << 10];
    let mut fill = &data[..];
    loop {
        match stdin.try_write(fill) {
            Ok(n) => assert!(n > 0),
            // A large nonblocking write can stall with some room left.
            Err(err) if err.kind() == ErrorKind::WouldBlock && fill.len() > 1 => {
                fill = &data[..1];
            }
            Err(err) if err.kind() == ErrorKind::WouldBlock => break,
            Err(err) => return Err(err),
        }
    }
    within(ruio::spawn(async move {
        let bufs = [IoSlice::new(b"too"), IoSlice::new(b" late")];
        let mut write = poll_fn(|cx| stdin.poll_write_vectored(cx, &bufs));
        assert!(pending_once(&mut write).await);
        child.start_kill()?;
        assert_eq!(write.await.unwrap_err().kind(), ErrorKind::BrokenPipe);
        io::Result::Ok(())
    }))
    .await
    .unwrap()
}

#[cfg(ruio_kqueue)]
#[ruio::test]
async fn a_pipe_can_be_recovered_after_cancelling_its_waits() -> io::Result<()> {
    use std::io::Read;
    use std::task::{Context, Waker};

    let mut child = shell("IFS= read -r line; printf done")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut stdout = child.stdout.take().unwrap();
    {
        let mut read = stdout.read(Vec::with_capacity(8));
        assert!(pending_once(&mut read).await, "nothing written yet");
    }
    let mut buf = [MaybeUninit::uninit(); 4];
    let mut cx = Context::from_waker(Waker::noop());
    assert!(stdout.poll_read(&mut cx, &mut buf).is_pending());
    let stdout = stdout.into_owned_fd();
    // SAFETY: queries the status flags of the owned descriptor.
    let flags = unsafe { libc::fcntl(stdout.as_raw_fd(), libc::F_GETFL) };
    assert!(flags >= 0 && flags & libc::O_NONBLOCK == 0);
    assert!(within(child.wait()).await?.success(), "wait closed stdin");
    assert!(child.stdin.is_none());
    let mut buf = [0; 4];
    std::fs::File::from(stdout).read_exact(&mut buf)?;
    assert_eq!(&buf, b"done");
    Ok(())
}

#[cfg(ruio_kqueue)]
#[test]
fn cancelled_and_abandoned_children_are_reaped_after_runtime_shutdown() -> io::Result<()> {
    fn until_reaped(pid: u32) {
        let deadline = Instant::now() + PATIENCE;
        while unreaped(pid) {
            assert!(Instant::now() < deadline, "child {pid} was not reaped");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    let origin = ruio::Runtime::new()?;
    let (child, stdin) = origin.block_on(async {
        let mut child = shell("IFS= read -r line; printf done")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let stdin = child.stdin.take().unwrap();
        {
            let mut wait = pin!(child.wait());
            assert!(pending_once(&mut wait).await);
        }
        Ok::<_, io::Error>((child, stdin))
    })?;
    drop(origin);

    let mut child = child;
    let stdout = child.stdout.take().unwrap();
    let pid = child.id().unwrap();
    drop(child);
    drop(stdin);
    until_reaped(pid);
    let mut buf = [0; 16];
    let len = stdout.try_read(&mut buf)?;
    assert_eq!(&buf[..len], b"done", "drop did not kill the child");

    let child = shell("exec /bin/sleep 30").kill_on_drop(true).spawn()?;
    let pid = child.id().unwrap();
    drop(child);
    until_reaped(pid);
    Ok(())
}

#[cfg(ruio_kqueue)]
#[test]
fn waiting_does_not_need_a_ruio_runtime() -> io::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    let mut child = shell("IFS= read -r line; exit 173")
        .stdin(Stdio::piped())
        .spawn()?;
    let stdin = child.stdin.take().unwrap();
    runtime.block_on(async move {
        let wait = tokio::spawn(async move {
            let mut wait = pin!(child.wait());
            assert!(pending_once(&mut wait).await);
            drop(stdin);
            wait.await
        });
        let status = tokio::time::timeout(PATIENCE, wait)
            .await
            .unwrap()
            .unwrap()?;
        assert_eq!(status.code(), Some(173));
        Ok(())
    })
}
