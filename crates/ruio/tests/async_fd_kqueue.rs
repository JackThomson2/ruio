//! Owned-buffer transfers on a local kqueue descriptor.
#![cfg(ruio_kqueue)]

mod support;

use std::fs::OpenOptions;
use std::io::{self, ErrorKind, PipeReader, PipeWriter};
use std::net::Shutdown;
use std::os::fd::{AsFd, AsRawFd};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::{UnixDatagram, UnixStream};
use std::time::Duration;

use futures_util::FutureExt;
use ruio::io::{AsyncFd, AsyncRead, AsyncWrite, copy};
use support::within;

fn nonblocking(fd: &impl AsFd) -> io::Result<()> {
    let fd = fd.as_fd().as_raw_fd();
    let enabled: libc::c_int = 1;
    // SAFETY: This sets nonblocking mode on the live pipe. The ioctl
    // reads one initialized int.
    let result = unsafe { libc::ioctl(fd, libc::FIONBIO, &raw const enabled) };
    if result == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn pipe() -> io::Result<(AsyncFd<PipeReader>, AsyncFd<PipeWriter>)> {
    let (reader, writer) = io::pipe()?;
    nonblocking(&reader)?;
    nonblocking(&writer)?;
    Ok((AsyncFd::new(reader)?, AsyncFd::new(writer)?))
}

#[ruio::test]
async fn pipe_read_timeout_and_drop_release_the_wait() -> io::Result<()> {
    within(async {
        let (reader, writer) = pipe()?;
        let mut first = Box::pin(reader.read(Vec::with_capacity(1)));
        assert!(first.as_mut().now_or_never().is_none());
        assert_eq!(
            reader.readable().await.unwrap_err().kind(),
            ErrorKind::AlreadyExists
        );
        drop(first);

        let buf = vec![7; 16];
        let ptr = buf.as_ptr();
        let mut timed = reader.read(buf).timeout(Duration::from_millis(10));
        let (result, buf) = (&mut timed).await;
        assert_eq!(result.unwrap_err().kind(), ErrorKind::TimedOut);
        assert_eq!(buf.as_ptr(), ptr);
        assert_eq!(buf, [7; 16]);

        // Rearm while the completed timed-out future still owns its state.
        let mut next = reader.read(Vec::with_capacity(16));
        assert!((&mut next).now_or_never().is_none());
        assert_eq!(writer.write("abc").await.0?, 3);
        let (n, buf) = next.await;
        assert_eq!(n?, 3);
        assert_eq!(buf, b"abc");
        drop(timed);

        drop(writer);
        let (n, buf) = reader.read(buf).await;
        assert_eq!(n?, 0);
        assert_eq!(buf, b"abc");
        Ok(())
    })
    .await
}

#[ruio::test]
async fn pipe_short_write_and_backpressure_preserve_unsent_bytes() -> io::Result<()> {
    within(async {
        let (reader, writer) = pipe()?;
        let (n, data) = writer.write(vec![42; 2 * 1024 * 1024]).await;
        let n = n?;
        assert!((1..data.len()).contains(&n));

        assert!(writer.write("discard").now_or_never().is_none());
        let buf = vec![99];
        let ptr = buf.as_ptr();
        let mut timed = writer.write(buf).timeout(Duration::from_millis(10));
        let (result, buf) = (&mut timed).await;
        assert_eq!(result.unwrap_err().kind(), ErrorKind::TimedOut);
        assert_eq!(buf.as_ptr(), ptr);
        assert_eq!(buf, [99]);
        let mut next = writer.write(buf);
        assert!((&mut next).now_or_never().is_none());

        let (result, received) = reader.read_exact(vec![0; n].into_boxed_slice()).await;
        result?;
        assert_eq!(&*received, &data[..n]);
        let (sent, buf) = next.await;
        assert_eq!(sent?, 1);
        assert_eq!(buf, [99]);
        drop(timed);

        drop(writer);
        let (result, tail) = reader.read_to_end(Vec::new()).await;
        assert_eq!(result?, 1);
        assert_eq!(tail, [99]);
        Ok(())
    })
    .await
}

#[ruio::test]
async fn broken_pipe_keeps_its_buffer_and_suppresses_sigpipe() -> io::Result<()> {
    let (reader, writer) = pipe()?;
    drop(reader);
    let buf = vec![42];
    let ptr = buf.as_ptr();
    let (result, buf) = within(writer.write(buf)).await;
    assert_eq!(result.unwrap_err().kind(), ErrorKind::BrokenPipe);
    assert_eq!(buf.as_ptr(), ptr);
    assert_eq!(buf, [42]);

    // Rust can ignore SIGPIPE process-wide; assert suppression on the pipe
    // itself, which is shared with registration's duplicate.
    const F_GETNOSIGPIPE: libc::c_int = 74; // Darwin <sys/fcntl.h>
    let writer = writer.into_inner();
    // SAFETY: Queries the flag on the live fd.
    let no_sigpipe = unsafe { libc::fcntl(writer.as_raw_fd(), F_GETNOSIGPIPE) };
    assert_eq!(no_sigpipe, 1);
    Ok(())
}

#[ruio::test]
async fn empty_socket_transfers_do_not_receive_or_send_a_datagram() -> io::Result<()> {
    within(async {
        let (a, b) = UnixDatagram::pair()?;
        a.set_nonblocking(true)?;
        b.set_nonblocking(true)?;
        let tx = AsyncFd::new(a)?;
        let rx = AsyncFd::new(b)?;

        assert_eq!(tx.write("").await.0?, 0);
        assert_eq!(tx.write("abc").await.0?, 3);
        assert_eq!(rx.read(Vec::new()).await.0?, 0);
        let (n, buf) = rx.read(Vec::with_capacity(16)).await;
        assert_eq!(n?, 3);
        assert_eq!(buf, b"abc");
        Ok(())
    })
    .await
}

#[ruio::test]
async fn shut_down_socket_write_returns_the_original_buffer() -> io::Result<()> {
    let (socket, _peer) = UnixStream::pair()?;
    socket.set_nonblocking(true)?;
    let fd = AsyncFd::new(socket)?;
    fd.get_ref().shutdown(Shutdown::Write)?;
    let (result, buf) = within(fd.write(String::from("closed"))).await;
    assert_eq!(result.unwrap_err().kind(), ErrorKind::BrokenPipe);
    assert_eq!(buf, "closed");
    Ok(())
}

#[ruio::test]
async fn generic_copy_between_pipes() -> io::Result<()> {
    within(async {
        let (source, feed) = pipe()?;
        let (drain, sink) = pipe()?;
        let data: Vec<_> = (0..256 * 1024).map(|i| (i % 251) as u8).collect();
        let feed = ruio::spawn(async move { feed.write_all(data).await });
        let drain = ruio::spawn(async move { drain.read_to_end(Vec::new()).await });

        let n = copy(&source, &sink).await?;
        drop(sink);
        let (result, data) = feed.await.unwrap();
        result?;
        let (result, received) = drain.await.unwrap();
        assert_eq!(result? as u64, n);
        assert_eq!(received, data);
        Ok(())
    })
    .await
}

#[ruio::test]
async fn nonblocking_character_device_transfers_owned_bytes() -> io::Result<()> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open("/dev/null")?;
    let fd = AsyncFd::new(file)?;
    assert_eq!(within(fd.write("device")).await.0?, 6);
    assert_eq!(within(fd.read(Vec::with_capacity(1))).await.0?, 0);
    Ok(())
}

#[ruio::test]
async fn regular_file_is_unsupported_only_for_owned_transfers() -> io::Result<()> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml"))?;
    let fd = AsyncFd::new(file)?;

    let (result, buf) = within(fd.read(vec![7; 16])).await;
    assert_eq!(result.unwrap_err().kind(), ErrorKind::Unsupported);
    assert_eq!(buf, [7; 16]);
    let (result, buf) = within(fd.write("file")).await;
    assert_eq!(result.unwrap_err().kind(), ErrorKind::Unsupported);
    assert_eq!(buf, "file");
    Ok(())
}
