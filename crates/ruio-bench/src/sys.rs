//! The process setup a fair benchmark needs: CPU pinning, enough file
//! descriptors, `TCP_NODELAY`, receive buffers, and listeners that queue as
//! many connections on either runtime.

use std::io;
use std::mem;
use std::net::{SocketAddr, TcpListener};
use std::os::fd::{AsRawFd, RawFd};
use std::ptr;

/// Pins the calling thread, and every thread it starts from then on, to
/// `cpus`.
pub(crate) fn pin(cpus: &[usize]) -> io::Result<()> {
    // SAFETY: all zeroes is an empty CPU set.
    let mut set: libc::cpu_set_t = unsafe { mem::zeroed() };
    for &cpu in cpus {
        // SAFETY: `CPU_SET` writes inside the set, and ignores CPUs beyond
        // its size.
        unsafe { libc::CPU_SET(cpu, &mut set) };
    }
    // SAFETY: `sched_setaffinity` reads one CPU set of the size given.
    let pinned = unsafe { libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set) };
    check(pinned)
}

/// A builder of a ruio runtime whose ring, on io_uring, is `entries` deep
/// and has a table for `files` direct descriptors if the runtime is to have
/// any. No other engine has either.
#[cfg(ruio_uring)]
pub(crate) fn runtime_builder(entries: u32, files: Option<u32>) -> ruio::Builder {
    let builder = ruio::Runtime::builder().entries(entries);
    match files {
        Some(files) => builder.files(files),
        None => builder,
    }
}

#[cfg(not(ruio_uring))]
pub(crate) fn runtime_builder(_entries: u32, _files: Option<u32>) -> ruio::Builder {
    ruio::Runtime::builder()
}

/// Raises the soft limit on open files to the hard limit, for benchmarks
/// with thousands of connections.
pub(crate) fn raise_file_limit() -> io::Result<()> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `getrlimit` writes one `rlimit`.
    check(unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) })?;
    limit.rlim_cur = limit.rlim_max;
    // SAFETY: `setrlimit` reads one `rlimit`.
    check(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) })
}

/// Sets `TCP_NODELAY` on a listening socket; the connections it accepts
/// inherit it. Without it, Nagle's algorithm would hold back the last
/// segment of a multi-segment echo until the previous one is acknowledged,
/// which delayed acknowledgement puts off for tens of milliseconds.
pub(crate) fn set_nodelay(fd: RawFd) -> io::Result<()> {
    let on: libc::c_int = 1;
    // SAFETY: `setsockopt` reads the one `c_int` it is given.
    check(unsafe {
        libc::setsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_NODELAY,
            ptr::from_ref(&on).cast(),
            size_of::<libc::c_int>() as libc::socklen_t,
        )
    })
}

/// The connections a server's listener asks the kernel to queue for it: as
/// many as ruio's listeners ask for.
const BACKLOG: u32 = 1024;

/// A nonblocking listener for the raw epoll loop.
pub(crate) fn std_listener(addr: SocketAddr) -> io::Result<TcpListener> {
    let listener = TcpListener::bind(addr)?;
    // SAFETY: adjust std's backlog on the live listener before accepting.
    check(unsafe { libc::listen(listener.as_raw_fd(), BACKLOG as i32) })?;
    set_nodelay(listener.as_raw_fd())?;
    listener.set_nonblocking(true)?;
    Ok(listener)
}

/// A listener on `addr` for a server on tokio, made on its runtime: with
/// [`BACKLOG`], where `tokio::net::TcpListener::bind` asks for 128, and with
/// `TCP_NODELAY`, which its connections inherit (see [`set_nodelay`]).
///
/// With 128, the kernel turns away what a load of a thousand connections or
/// more makes while the server has that many yet to accept, and each such
/// connection tries again a second later, or two, or four: the server is
/// measured the same once they are all there, but the run takes that much
/// longer to start.
pub(crate) fn tokio_listener(addr: SocketAddr) -> io::Result<tokio::net::TcpListener> {
    let socket = match addr {
        SocketAddr::V4(_) => tokio::net::TcpSocket::new_v4()?,
        SocketAddr::V6(_) => tokio::net::TcpSocket::new_v6()?,
    };
    // As `TcpListener::bind` does.
    socket.set_reuseaddr(true)?;
    socket.set_nodelay(true)?;
    socket.bind(addr)?;
    socket.listen(BACKLOG)
}

/// Sets a socket's receive buffer to `bytes` (`SO_RCVBUF`), which the kernel
/// caps at what the host allows a socket, `net.core.rmem_max`.
pub(crate) fn set_receive_buffer(fd: RawFd, bytes: usize) -> io::Result<()> {
    let bytes = libc::c_int::try_from(bytes).unwrap_or(libc::c_int::MAX);
    // SAFETY: `setsockopt` reads the one `c_int` it is given.
    check(unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_RCVBUF,
            ptr::from_ref(&bytes).cast(),
            size_of::<libc::c_int>() as libc::socklen_t,
        )
    })
}

pub(crate) fn check(ret: libc::c_int) -> io::Result<()> {
    if ret == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Parses a CPU list such as `2-9,12`.
pub(crate) fn parse_cpus(list: &str) -> Result<Vec<usize>, String> {
    let mut cpus = Vec::new();
    for part in list.split(',') {
        let (first, last) = part.split_once('-').unwrap_or((part, part));
        let parse = |cpu: &str| {
            cpu.trim()
                .parse::<usize>()
                .map_err(|err| format!("bad CPU list {list:?}: {err}"))
        };
        let (first, last) = (parse(first)?, parse(last)?);
        if first > last {
            return Err(format!("bad CPU list {list:?}: {first} comes after {last}"));
        }
        cpus.extend(first..=last);
    }
    Ok(cpus)
}

#[cfg(test)]
mod tests {
    use std::os::fd::AsRawFd;

    use super::*;

    /// How many connections the kernel queues for a listening socket: what
    /// it made of the backlog the socket was listened on with.
    fn queued(listener: &impl AsRawFd) -> io::Result<u32> {
        // SAFETY: all zeroes is a `tcp_info` for the kernel to fill.
        let mut info: libc::tcp_info = unsafe { mem::zeroed() };
        let mut len = size_of::<libc::tcp_info>() as libc::socklen_t;
        // SAFETY: `getsockopt` writes one `tcp_info`, of `len` bytes.
        check(unsafe {
            libc::getsockopt(
                listener.as_raw_fd(),
                libc::IPPROTO_TCP,
                libc::TCP_INFO,
                ptr::from_mut(&mut info).cast(),
                &mut len,
            )
        })?;
        // Of a listening socket this is how many connections may wait to be
        // accepted, as `tcpi_unacked` is how many do.
        Ok(info.tcpi_sacked)
    }

    /// A load's connections find as much room at tokio's servers as at
    /// ruio's, whatever ruio's listeners ask for.
    #[test]
    fn tokios_listener_queues_as_many_connections_as_ruios() -> io::Result<()> {
        let addr = SocketAddr::from(([127, 0, 0, 1], 0));
        let ruio = ruio::Runtime::new()?
            .block_on(async { queued(&ruio::net::TcpListener::bind(addr)?) })?;
        let tokio = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .build()?
            .block_on(async { queued(&tokio_listener(addr)?) })?;
        assert_eq!(tokio, ruio);
        assert_eq!(queued(&std_listener(addr)?)?, ruio);
        Ok(())
    }

    #[test]
    fn cpu_lists_parse() {
        assert_eq!(parse_cpus("2-4,7").unwrap(), [2, 3, 4, 7]);
        assert_eq!(parse_cpus("0").unwrap(), [0]);
        assert!(parse_cpus("4-2").is_err());
        assert!(parse_cpus("x").is_err());
    }
}
