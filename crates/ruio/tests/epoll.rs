//! Linux-specific socket creation and address semantics.
#![cfg(ruio_epoll)]

mod support;

use std::io;
#[cfg(target_os = "android")]
use std::os::android::net::SocketAddrExt;
use std::os::fd::AsRawFd;
#[cfg(target_os = "linux")]
use std::os::linux::net::SocketAddrExt;
use std::os::unix::net::SocketAddr;

use ruio::net::portable::{TcpListener, TcpStream, UnixListener, UnixStream};
use support::within;

fn check_flags(socket: &impl AsRawFd) {
    let fd = socket.as_raw_fd();
    // SAFETY: both commands only query flags on this live descriptor.
    let status = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    // SAFETY: F_GETFD needs no further argument.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    assert!(status >= 0 && status & libc::O_NONBLOCK != 0);
    assert!(flags >= 0 && flags & libc::FD_CLOEXEC != 0);
}

#[ruio::test]
async fn newly_created_and_accepted_sockets_are_nonblocking_and_close_on_exec() -> io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    check_flags(&listener);
    let client = within(TcpStream::connect(listener.local_addr()?)).await?;
    let (server, _) = within(listener.accept()).await?;
    check_flags(&client);
    check_flags(&server);
    let (a, b) = UnixStream::pair()?;
    check_flags(&a);
    check_flags(&b);
    Ok(())
}

#[ruio::test]
async fn abstract_names_preserve_embedded_and_trailing_zeroes() -> io::Result<()> {
    let name = format!("ruio\0{}\0", std::process::id());
    let addr = SocketAddr::from_abstract_name(name.as_bytes())?;
    let listener = UnixListener::bind_addr(&addr)?;
    let client = within(UnixStream::connect_addr(&addr)).await?;
    let (_, peer) = within(listener.accept()).await?;
    assert!(peer.is_unnamed());
    assert_eq!(
        listener.local_addr()?.as_abstract_name(),
        Some(name.as_bytes())
    );
    assert_eq!(
        client.peer_addr()?.as_abstract_name(),
        Some(name.as_bytes())
    );
    Ok(())
}
