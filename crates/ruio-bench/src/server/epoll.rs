//! A TCP echo loop without a runtime. Level triggering lets us do one
//! buffer's work per ready connection without a probe for the next byte.

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::ops::Range;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

use super::{BUFFER_SIZE, sys};

struct Connection {
    stream: TcpStream,
    buf: Vec<u8>,
    /// Empty while watching for reads. Until these bytes go out we
    /// watch only for writes, applying backpressure to the sender.
    pending: Range<usize>,
}

impl Connection {
    fn new(stream: TcpStream) -> io::Result<Self> {
        stream.set_nonblocking(true)?;
        Ok(Self {
            stream,
            buf: vec![0; BUFFER_SIZE as usize],
            pending: 0..0,
        })
    }

    fn interest(&self) -> i32 {
        if self.pending.is_empty() {
            libc::EPOLLIN
        } else {
            libc::EPOLLOUT
        }
    }

    fn echo(&mut self) -> io::Result<()> {
        if self.pending.is_empty() {
            let n = self.stream.read(&mut self.buf)?;
            if n == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            self.pending = 0..n;
        }
        let sent = self.stream.write(&self.buf[self.pending.clone()])?;
        if sent == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        self.pending.start += sent;
        Ok(())
    }
}

#[test]
fn a_partial_write_precedes_the_next_read() -> io::Result<()> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let mut peer = TcpStream::connect(listener.local_addr()?)?;
    let mut connection = Connection::new(listener.accept()?.0)?;
    // A previous write sent only the first two bytes. Even with more
    // data waiting on the socket the unsent part must not be overwritten.
    connection.buf[..5].copy_from_slice(b"abcde");
    connection.pending = 2..5;
    peer.write_all(b"more")?;
    assert_eq!(connection.interest(), libc::EPOLLOUT);
    connection.echo()?;
    assert_eq!(connection.interest(), libc::EPOLLIN);
    peer.set_read_timeout(Some(std::time::Duration::from_secs(2)))?;
    let mut reply = [0; 3];
    peer.read_exact(&mut reply)?;
    assert_eq!(&reply, b"cde");
    Ok(())
}

fn watch(epoll: &OwnedFd, op: i32, socket: &impl AsRawFd, interest: i32) -> io::Result<()> {
    let fd = socket.as_raw_fd();
    let mut event = libc::epoll_event {
        events: interest as u32,
        u64: fd as u64,
    };
    // SAFETY: the descriptors are live and the kernel copies `event`.
    sys::check(unsafe { libc::epoll_ctl(epoll.as_raw_fd(), op, fd, &mut event) })
}

pub(super) fn run(addr: SocketAddr) -> io::Result<()> {
    let listener = sys::std_listener(addr)?;
    // SAFETY: epoll_create1 takes only flags.
    let fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the call returned a new descriptor.
    let epoll = unsafe { OwnedFd::from_raw_fd(fd) };
    watch(&epoll, libc::EPOLL_CTL_ADD, &listener, libc::EPOLLIN)?;

    // An event is the only thing that can close its own descriptor.
    // No other event in the batch can therefore refer to a reused slot.
    let mut connections: Vec<Option<Connection>> = Vec::new();
    let mut events = [libc::epoll_event { events: 0, u64: 0 }; 256];
    loop {
        // SAFETY: the array has room for the number of events requested.
        let n = unsafe {
            libc::epoll_wait(
                epoll.as_raw_fd(),
                events.as_mut_ptr(),
                events.len() as i32,
                -1,
            )
        };
        if n < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        for event in &events[..n as usize] {
            let fd = event.u64 as usize;
            if fd == listener.as_raw_fd() as usize {
                let stream = match listener.accept() {
                    Ok((stream, _)) => stream,
                    Err(err)
                        if matches!(
                            err.kind(),
                            io::ErrorKind::WouldBlock
                                | io::ErrorKind::Interrupted
                                | io::ErrorKind::ConnectionAborted
                        ) =>
                    {
                        continue;
                    }
                    Err(err) => return Err(err),
                };
                let index = stream.as_raw_fd() as usize;
                let connection = Connection::new(stream)?;
                watch(
                    &epoll,
                    libc::EPOLL_CTL_ADD,
                    &connection.stream,
                    libc::EPOLLIN,
                )?;
                if index >= connections.len() {
                    connections.resize_with(index + 1, || None);
                }
                connections[index] = Some(connection);
                continue;
            }

            let slot = &mut connections[fd];
            let Some(connection) = slot else { continue };
            let before = connection.interest();
            if let Err(err) = connection.echo()
                && !matches!(
                    err.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                )
            {
                // Closing the only descriptor removes its watch.
                *slot = None;
                continue;
            }
            let after = connection.interest();
            if before != after {
                watch(&epoll, libc::EPOLL_CTL_MOD, &connection.stream, after)?;
            }
        }
    }
}
