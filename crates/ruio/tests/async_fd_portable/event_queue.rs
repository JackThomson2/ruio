//! The caller owns the event queue, its kevent ABI, and the child it watches.

use std::future::poll_fn;
use std::io::{self, ErrorKind, Read as _, Write as _};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::pin::pin;
use std::process::{Child, Command, Stdio};
use std::ptr;

use futures_util::FutureExt;
use ruio::io::portable::{AsyncFd, Interest, Ready};
use ruio::io::{AsyncRead, AsyncWrite};
use ruio::process::{ChildStderr, ChildStdin, ChildStdout};

use super::{pair, pending_once, within};

fn queue() -> io::Result<OwnedFd> {
    // SAFETY: kqueue takes no arguments.
    let raw = unsafe { libc::kqueue() };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: kqueue returned a new descriptor owned by this caller.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    // SAFETY: F_SETFD takes descriptor flags as an int.
    if unsafe { libc::fcntl(raw, libc::F_SETFD, libc::FD_CLOEXEC) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(fd)
}

fn flags(fd: &OwnedFd) -> libc::c_int {
    // SAFETY: F_GETFL reads the flags of the live descriptor.
    let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFL) };
    assert_ne!(flags, -1, "F_GETFL: {}", io::Error::last_os_error());
    flags
}

fn kevent(
    fd: &OwnedFd,
    changes: &[libc::kevent],
    events: &mut [libc::kevent],
) -> io::Result<usize> {
    let now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: both arrays are live for their indicated counts; the zero
    // timeout makes taking an event nonblocking even on an ordinary kqueue.
    let n = unsafe {
        libc::kevent(
            fd.as_raw_fd(),
            changes.as_ptr(),
            changes.len().try_into().unwrap(),
            events.as_mut_ptr(),
            events.len().try_into().unwrap(),
            &now,
        )
    };
    usize::try_from(n).map_err(|_| io::Error::last_os_error())
}

struct Reap(Child);

impl Drop for Reap {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn output(pipe: &impl AsyncRead) -> io::Result<Vec<u8>> {
    let (read, bytes) = within(pipe.read_to_end(Vec::new())).await;
    read?;
    Ok(bytes)
}

#[ruio::test]
async fn caller_takes_the_exit_event_and_reaps_its_child() -> io::Result<()> {
    let queue = queue()?;
    let original_flags = flags(&queue);
    let exit = AsyncFd::with_interest(queue, Interest::READABLE)?;
    assert_eq!(flags(exit.get_ref()), original_flags);

    let mut child = Reap(
        Command::new("/bin/sh")
            .args([
                "-c",
                "read -r msg || exit 1; printf %s \"$msg\"; printf err >&2; exit 23",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?,
    );
    let stdin = ChildStdin::try_from(child.0.stdin.take().unwrap())?;
    let stdout = ChildStdout::try_from(child.0.stdout.take().unwrap())?;
    let stderr = ChildStderr::try_from(child.0.stderr.take().unwrap())?;
    let pid = child.0.id() as usize;
    let watch = libc::kevent {
        ident: pid,
        filter: libc::EVFILT_PROC,
        flags: libc::EV_ADD | libc::EV_ONESHOT,
        fflags: libc::NOTE_EXIT,
        data: 0,
        udata: ptr::null_mut(),
    };
    kevent(exit.get_ref(), &[watch], &mut [])?;
    assert!(
        exit.readable().now_or_never().is_none(),
        "cancel an empty wait"
    );
    let (armed, waiting) = ruio::sync::oneshot::channel();
    let waiter = ruio::spawn(async move {
        let mut read = pin!(exit.readable());
        assert!(pending_once(&mut read).await);
        armed.send(()).unwrap();
        let mut guard = read.await?;
        assert_eq!(guard.ready(), Ready::READABLE);
        let mut events = [watch];
        assert_eq!(kevent(guard.get_inner(), &[], &mut events)?, 1);
        let note = events[0];
        assert_eq!((note.ident, note.filter), (pid, libc::EVFILT_PROC));
        assert_ne!(note.fflags & libc::NOTE_EXIT, 0);
        assert_eq!(kevent(guard.get_inner(), &[], &mut events)?, 0);
        guard.clear_ready();
        assert!(exit.readable().now_or_never().is_none());
        io::Result::Ok(())
    });
    within(waiting).await.unwrap();
    within(stdin.write_all("go\n")).await.0?;
    drop(stdin);
    // A timeout around the read itself could repoll it and mask a lost wake.
    within(waiter).await.unwrap()?;
    assert_eq!(child.0.wait()?.code(), Some(23));
    assert_eq!(output(&stdout).await?, b"go");
    assert_eq!(output(&stderr).await?, b"err");
    Ok(())
}

#[ruio::test]
async fn interests_follow_the_owner_even_with_retained_hints_and_waits() -> io::Result<()> {
    let queue = queue()?;
    assert_eq!(
        AsyncFd::new(&queue).unwrap_err().kind(),
        ErrorKind::Unsupported
    );
    let (socket, mut peer) = pair();
    let mut fd = AsyncFd::new(OwnedFd::from(socket))?;
    assert!(
        poll_fn(|cx| fd.poll_read_ready(cx))
            .now_or_never()
            .is_none()
    );
    drop(within(fd.writable()).await?);
    *fd.get_mut() = queue;
    assert_eq!(
        peer.read(&mut [0])?,
        0,
        "the retained read wait released its fd"
    );
    assert_eq!(
        within(fd.writable()).await.unwrap_err().kind(),
        ErrorKind::Unsupported
    );

    // Select the 64-bit ABI and leave an event pending before the outer wait.
    let (reader, mut writer) = io::pipe()?;
    writer.write_all(b"x")?;
    let change = libc::kevent64_s {
        ident: reader.as_raw_fd() as u64,
        filter: libc::EVFILT_READ,
        flags: libc::EV_ADD | libc::EV_ONESHOT,
        fflags: 0,
        data: 0,
        udata: 0,
        ext: [0; 2],
    };
    // SAFETY: change is one initialized input; there are no output slots.
    let n = unsafe {
        libc::kevent64(
            fd.as_raw_fd(),
            &change,
            1,
            ptr::null_mut(),
            0,
            0,
            ptr::null(),
        )
    };
    assert_eq!(n, 0, "kevent64: {}", io::Error::last_os_error());
    drop(within(fd.readable()).await?);
    let both = Interest::READABLE | Interest::WRITABLE;
    assert_eq!(
        within(fd.ready(both)).await.unwrap_err().kind(),
        ErrorKind::Unsupported
    );
    let (socket, _peer) = pair();
    *fd.get_mut() = socket.into();
    assert!(within(fd.writable()).await?.ready().is_writable());
    Ok(())
}
