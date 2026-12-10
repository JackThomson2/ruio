//! UDP sockets, which send and receive datagrams through the port: to and
//! from any address with `WSASendTo` and `WSARecvFrom`, and to and from a
//! connected socket's peer with `WSASend` and `WSARecv`.

use std::cell::Cell;
use std::fmt;
use std::future::Future;
use std::io;
use std::net::{self, SocketAddr, ToSocketAddrs};
use std::os::windows::io::AsRawSocket;
use std::pin::Pin;
use std::ptr;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use ruio_buf::{BufResult, IoBuf, IoBufMut};

use super::datagrams::{Datagrams, RecvFromStream};
use super::{
    RawAddr, RecvStream, bind_to, cached_system_handle, family, first_bound, handle_of,
    has_system_handle, last_error, open_socket, outcome, socket_of, start_recv, start_send, taken,
};
use crate::buf::BufPool;
use crate::handle::{IoHandle, Raw};
use crate::op::{Limit, Op, Read, Start, Started, Write};
use crate::sys;

mod messages;

pub use messages::{RecvMsgStream, SendMsg, UdpMessage};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Receives {
    Fresh,
    /// A consuming overlapped receive may still be retiring on the port.
    Used,
    /// Even unread packets may now be aggregates; only receive with metadata.
    Messages,
}

/// Handles made by RUIO start with coalescing off. An external duplicate
/// can change an adopted socket's options after a future or stream is made.
#[derive(Clone, Copy)]
pub(super) enum PlainRecv {
    Allow,
    Check,
    Refuse,
}

impl PlainRecv {
    pub(super) fn check(self, socket: sys::Socket) -> io::Result<()> {
        match self {
            Self::Allow => Ok(()),
            Self::Check => messages::check_plain_recv(socket),
            Self::Refuse => Err(Self::error()),
        }
    }

    fn error() -> io::Error {
        io::Error::new(
            io::ErrorKind::Unsupported,
            "use recv_msg_stream on a coalescing UDP socket",
        )
    }
}

impl Raw for net::UdpSocket {
    fn raw(&self) -> sys::Handle {
        handle_of(self.as_raw_socket())
    }

    /// As a stream's socket may. A receive that cuts a datagram short
    /// fails the call that starts it with `WSAEMSGSIZE` though the system
    /// completed it, with a warning, and queues its completion all the
    /// same: `op` tells that from the status the call left.
    fn may_skip_port(&self) -> bool {
        has_system_handle(self.raw())
    }
}

/// A UDP socket, whose sends and receives complete to the port of the
/// engine current where it was bound, and which belongs to that engine's
/// thread.
///
/// A send or a receive takes its buffer and hands it back with the result,
/// as ruio's I/O does on io_uring. Two things are as they are on other
/// systems rather than as Windows has them by default. A datagram longer
/// than the buffer it is received into fills the buffer, and the rest of it
/// is lost, without an error. And a datagram sent to a port that nobody is
/// bound to fails no later receive of the socket's.
pub struct UdpSocket {
    socket: IoHandle<net::UdpSocket>,
    send_msg: Cell<Option<sys::WsaSendMsg>>,
    recv_msg: Cell<Option<Option<sys::WsaRecvMsg>>>,
    /// Cached per-socket option probes for sockets created directly by ruio
    /// (never used when `shared_options` is set on adopted sockets).
    checked_opts: Cell<u8>,
    /// Options on an adopted socket can also be set through a duplicate.
    shared_options: bool,
    receives: Cell<Receives>,
}

impl UdpSocket {
    /// Binds a socket to `addr`, or to the first address it resolves to
    /// that it can be bound to, as `std::net::UdpSocket::bind` does: a host
    /// name is resolved on the calling thread, which waits for it. A socket
    /// on an IPv6 address sends to and receives from IPv4 addresses too, as
    /// on Linux, in their IPv6 form.
    ///
    /// # Errors
    ///
    /// What binding reports, as when the address is in use, `InvalidInput`
    /// if `addr` resolves to no address, and an error of kind `Other` if
    /// the thread has no current engine, as outside a runtime.
    pub fn bind(addr: impl ToSocketAddrs) -> io::Result<Self> {
        Self::bind_on(addr, None)
    }

    /// Binds a socket for the calling processor. Sockets bound this way on
    /// distinct processors can share one address, each on its own port.
    /// Winsock steers incoming RSS flows to the socket for their processor.
    /// Loopback traffic can follow the sending thread's CPU instead.
    ///
    /// # Errors
    ///
    /// As for [`bind`](Self::bind), or [`io::ErrorKind::Unsupported`] if
    /// the provider does not support `SIO_CPU_AFFINITY`. There is no
    /// `SO_REUSEADDR` fallback: that option does not distribute unicast
    /// datagrams by flow.
    pub fn bind_reuseport(addr: impl ToSocketAddrs) -> io::Result<Self> {
        Self::bind_on(addr, Some(current_processor()?))
    }

    fn bind_on(addr: impl ToSocketAddrs, processor: Option<u16>) -> io::Result<Self> {
        let (socket, fam) = first_bound(addr, |addr| {
            let fam = family(addr);
            let socket = open_socket(fam, sys::SOCK_DGRAM, sys::IPPROTO_UDP)?;
            if let Some(processor) = processor {
                set_udp_control(&socket, sys::SIO_CPU_AFFINITY, &processor).map_err(|err| {
                    if err.raw_os_error() == Some(sys::WSAEOPNOTSUPP) {
                        io::Error::new(io::ErrorKind::Unsupported, err)
                    } else {
                        err
                    }
                })?;
            }
            bind_to(&socket, addr)?;
            Ok((net::UdpSocket::from(socket), fam))
        })?;
        Self::with_socket(socket, false, Some(fam))
    }

    /// Takes a socket from the standard library, for the port of the
    /// thread's current engine, with the signature `from_std` has in ruio's
    /// `net` on io_uring, where taking a socket checks nothing. A datagram
    /// sent to a port that nobody is bound to fails none of its receives
    /// after, as with a socket bound here.
    ///
    /// # Panics
    ///
    /// If the thread has no current engine, as outside a runtime, or the
    /// system refuses the socket: to associate it with its port, as when
    /// another port has it already, or to keep its receives from failing,
    /// as for a socket that is not UDP's.
    pub fn from_std(socket: net::UdpSocket) -> Self {
        Self::adopt(socket).unwrap_or_else(|err| panic!("cannot adopt UDP socket: {err}"))
    }

    fn adopt(socket: net::UdpSocket) -> io::Result<Self> {
        Self::with_socket(socket, true, None)
    }

    fn with_socket(
        socket: net::UdpSocket,
        shared_options: bool,
        cached_family: Option<u16>,
    ) -> io::Result<Self> {
        report_no_resets(&socket)?;
        let handle = match cached_family {
            Some(fam) => {
                let may_skip = cached_system_handle(fam, sys::SOCK_DGRAM, socket.raw());
                IoHandle::new_with_skip(socket, may_skip)?
            }
            None => IoHandle::new(socket)?,
        };
        Ok(Self {
            socket: handle,
            send_msg: Cell::new(None),
            recv_msg: Cell::new(None),
            checked_opts: Cell::new(0),
            shared_options,
            receives: Cell::new(Receives::Fresh),
        })
    }

    fn plain_recv(&self) -> PlainRecv {
        if self.receives.get() == Receives::Messages {
            PlainRecv::Refuse
        } else if self.shared_options {
            PlainRecv::Check
        } else {
            PlainRecv::Allow
        }
    }

    fn overlapped_recv(&self) -> PlainRecv {
        if self.receives.get() == Receives::Fresh {
            self.receives.set(Receives::Used);
        }
        self.plain_recv()
    }

    /// The address the socket is bound to.
    ///
    /// # Errors
    ///
    /// What the system reports.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.io().local_addr()
    }

    /// The address the socket is connected to.
    ///
    /// # Errors
    ///
    /// What the system reports, as when the socket is not connected.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.socket.io().peer_addr()
    }

    /// Connects the socket to `addr`, the peer that [`send`](Self::send)
    /// sends to and the only one [`recv`](Self::recv) receives from. Nothing
    /// goes over the network, but a host name is resolved on the calling
    /// thread, as for [`bind`](Self::bind).
    ///
    /// # Errors
    ///
    /// What resolving and connecting report.
    pub fn connect(&self, addr: impl ToSocketAddrs) -> io::Result<()> {
        self.socket.io().connect(addr)
    }

    /// Sets whether the socket may send to broadcast addresses
    /// (`SO_BROADCAST`).
    ///
    /// # Errors
    ///
    /// What the system reports.
    pub fn set_broadcast(&self, broadcast: bool) -> io::Result<()> {
        self.socket.io().set_broadcast(broadcast)
    }

    /// Whether the socket may send to broadcast addresses.
    ///
    /// # Errors
    ///
    /// What the system reports.
    pub fn broadcast(&self) -> io::Result<bool> {
        self.socket.io().broadcast()
    }

    /// Sends `buf`'s bytes as a datagram to the peer the socket is
    /// connected to; see [`Write`].
    pub fn send<B: IoBuf>(&self, buf: B) -> Write<'_, B> {
        let start: Start<B> = if self.shared_options {
            checked_send
        } else {
            start_send
        };
        Write::with(self.socket.target(), buf, 0, start, outcome)
    }

    /// Receives a datagram from the peer the socket is connected to into
    /// `buf`, up to its `bytes_total`; see [`Read`].
    pub fn recv<B: IoBufMut>(&self, buf: B) -> Read<'_, B> {
        let start: Start<B> = match self.overlapped_recv() {
            PlainRecv::Allow => start_recv,
            PlainRecv::Check => checked_recv,
            PlainRecv::Refuse => |_, _, _| Err(PlainRecv::error()),
        };
        Read::with(self.socket.target(), buf, 0, start, datagram_outcome)
    }

    /// Sends `buf`'s bytes as a datagram to `addr`; see [`SendTo`].
    pub fn send_to<B: IoBuf>(&self, buf: B, addr: SocketAddr) -> SendTo<'_, B> {
        let sending = Sending {
            buf,
            to: RawAddr::new(&addr),
        };
        SendTo {
            op: Op::new(self.socket.target(), sending, 0),
            start: if self.shared_options {
                checked_send_to
            } else {
                start_send_to
            },
        }
    }

    /// Receives a datagram into `buf`, up to its `bytes_total`, with the
    /// address it came from; see [`RecvFrom`].
    pub fn recv_from<B: IoBufMut>(&self, buf: B) -> RecvFrom<'_, B> {
        let receiving = Receiving {
            buf,
            from: RawAddr::room(),
            guard: self.overlapped_recv(),
        };
        RecvFrom {
            op: Op::new(self.socket.target(), receiving, 0),
        }
    }

    /// The datagrams arriving on the socket, each received into a buffer of
    /// `pool` as it arrives, without the address it came from: for a
    /// connected socket, whose datagrams all come from its peer; see
    /// [`RecvStream`]. [`recv_from_stream`](Self::recv_from_stream) gives
    /// each datagram's address, for a socket that answers whoever sends to
    /// it.
    pub fn recv_stream(&self, pool: &BufPool) -> RecvStream<'_> {
        RecvStream::of_datagrams(Datagrams::new(&self.socket, pool, 0, self.plain_recv()))
    }

    /// The datagrams arriving on the socket, each with the address it came
    /// from, received into buffers of `pool` as they arrive: what a socket
    /// that is not connected answers its senders from; see
    /// [`RecvFromStream`].
    ///
    /// Each datagram leaves out of its buffer the room that a header and the
    /// address take on io_uring: 32 bytes for an IPv4 socket, and 48 for an
    /// IPv6 one. A datagram longer than the rest of the buffer is cut short,
    /// and the rest of it lost, which [`Datagram::is_truncated`] tells.
    ///
    /// [`Datagram::is_truncated`]: super::Datagram::is_truncated
    ///
    /// ```no_run
    /// # async fn echo(socket: ruio_iocp::net::UdpSocket) -> std::io::Result<()> {
    /// let pool = ruio_iocp::buf::BufPool::new(256, 2048)?;
    /// let mut datagrams = socket.recv_from_stream(&pool)?;
    /// while let Some(datagram) = datagrams.next().await {
    ///     let (data, from) = datagram?.into_parts();
    ///     socket.send_to(data, from).await.0?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// `InvalidInput` if the pool's buffers have no room for a payload after
    /// the room each datagram leaves out, and what the system reports of the
    /// socket's address.
    pub fn recv_from_stream(&self, pool: &BufPool) -> io::Result<RecvFromStream<'_>> {
        let guard = self.plain_recv();
        guard.check(socket_of(self.socket.raw()))?;
        RecvFromStream::new(&self.socket, pool, self.local_addr()?, guard)
    }
}

impl fmt::Debug for UdpSocket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UdpSocket")
            .field("socket", self.socket.io())
            .finish()
    }
}

impl From<net::UdpSocket> for UdpSocket {
    fn from(socket: net::UdpSocket) -> Self {
        Self::from_std(socket)
    }
}

/// Winsock numbers processors across groups. Count the active processors
/// in preceding groups: a group need not have all 64 processors.
fn current_processor() -> io::Result<u16> {
    let mut cpu = sys::ProcessorNumber::default();
    sys::GetCurrentProcessorNumberEx(&mut cpu);
    let mut index = u32::from(cpu.number);
    for group in 0..cpu.group {
        let count = sys::GetActiveProcessorCount(group);
        if count == 0 {
            return Err(io::Error::last_os_error());
        }
        index += count;
    }
    u16::try_from(index).map_err(|_| {
        io::Error::new(
            io::ErrorKind::Unsupported,
            "UDP processor index exceeds USHORT",
        )
    })
}

/// Keeps `socket`'s receives from failing after it sent a datagram that
/// found nobody at its port, which by default has Windows fail them with a
/// reset, until one reports it.
fn report_no_resets(socket: &net::UdpSocket) -> io::Result<()> {
    set_udp_control(socket, sys::SIO_UDP_CONNRESET, &0_u32)
}

/// Sets an input-only UDP control whose argument is a Winsock integer.
fn set_udp_control<T>(socket: &impl AsRawSocket, code: u32, value: &T) -> io::Result<()> {
    let mut returned = 0;
    // SAFETY: both control codes read the integer supplied, with its size,
    // and write only the returned count. Without an OVERLAPPED the call is
    // done with those arguments when it returns.
    let failed = unsafe {
        sys::WSAIoctl(
            socket.as_raw_socket() as sys::Socket,
            code,
            ptr::from_ref(value).cast(),
            size_of::<T>() as u32,
            ptr::null_mut(),
            0,
            &mut returned,
            ptr::null_mut(),
            ptr::null(),
        )
    };
    if failed != 0 {
        return Err(last_error());
    }
    Ok(())
}

/// Reads the outcome of a datagram's receive, as `op`'s `Outcome` says. A
/// datagram longer than its buffer is received, as far as it fits, rather
/// than failed, as Winsock has it.
///
/// # Safety
///
/// As for `Outcome`.
unsafe fn datagram_outcome(
    socket: sys::Handle,
    overlapped: *const sys::Overlapped,
    bytes: u32,
) -> io::Result<u32> {
    // SAFETY: the caller's promise is the one `outcome` asks for.
    match unsafe { outcome(socket, overlapped, bytes) } {
        Err(err) if err.raw_os_error() == Some(sys::WSAEMSGSIZE) => Ok(bytes),
        result => result,
    }
}

/// What a send's slot holds while the system has the send: the datagram,
/// and the address it goes to.
struct Sending<B> {
    buf: B,
    to: RawAddr,
}

/// Starts an ordinary send on an adopted socket.
///
/// # Safety
///
/// As for [`Start`].
unsafe fn checked_send<B: IoBuf>(
    socket: sys::Handle,
    buf: &mut B,
    overlapped: *mut sys::Overlapped,
) -> io::Result<Started> {
    messages::check_send_size(socket_of(socket), false)?;
    // SAFETY: the caller supplies the live socket, buffer and OVERLAPPED.
    unsafe { start_send(socket, buf, overlapped) }
}

/// As [`checked_send`], with a destination.
///
/// # Safety
///
/// As for [`Start`].
unsafe fn checked_send_to<B: IoBuf>(
    socket: sys::Handle,
    sending: &mut Sending<B>,
    overlapped: *mut sys::Overlapped,
) -> io::Result<Started> {
    messages::check_send_size(socket_of(socket), false)?;
    // SAFETY: the caller keeps the slot, its buffer and the socket live.
    unsafe { start_send_to(socket, sending, overlapped) }
}

/// Starts a send of a datagram to an address, as `op`'s `Start` says.
///
/// # Safety
///
/// As for `Start`.
unsafe fn start_send_to<B: IoBuf>(
    socket: sys::Handle,
    sending: &mut Sending<B>,
    overlapped: *mut sys::Overlapped,
) -> io::Result<Started> {
    let buffer = sys::WsaBuf {
        len: u32::try_from(sending.buf.bytes_init()).unwrap_or(u32::MAX),
        buf: sending.buf.stable_ptr().cast_mut(),
    };
    let mut sent = 0;
    // SAFETY: the caller's promise for the socket, the slot and the
    // `OVERLAPPED`; the buffer holds that many initialized bytes, as `IoBuf`
    // promises, which a send only reads; the address is in the slot; and
    // Winsock copies the `WSABUF` and writes the count before the call
    // returns.
    let failed = unsafe {
        sys::WSASendTo(
            socket_of(socket),
            &buffer,
            1,
            &mut sent,
            0,
            sending.to.bytes.as_ptr(),
            sending.to.len,
            overlapped,
            ptr::null(),
        )
    };
    taken(failed == 0, sent)
}

/// The future of [`UdpSocket::send_to`]. It hands the buffer, an [`IoBuf`],
/// back with how many bytes it sent: all of them, as a datagram goes whole
/// or not at all.
///
/// It starts the send when first polled. Dropping it before the send
/// completes cancels the send, and the buffer is dropped once the
/// cancellation has completed.
#[must_use = "futures do nothing unless polled"]
pub struct SendTo<'a, B: IoBuf> {
    op: Op<'a, Sending<B>>,
    start: Start<Sending<B>>,
}

impl<B: IoBuf> SendTo<'_, B> {
    /// Cancels the send if it has not completed `duration` after it starts:
    /// it then fails with `ERROR_TIMEOUT`, of [`io::ErrorKind::TimedOut`],
    /// and hands the buffer back, as with any other error.
    ///
    /// This has no effect once the send has started.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.op.set_limit(Limit::After(duration));
        self
    }
}

impl<B: IoBuf> Future for SendTo<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let start = self.start;
        let (result, sending) = ready!(self.op.poll_with(cx, start, outcome));
        Poll::Ready((result.map(|sent| sent as usize), sending.buf))
    }
}

impl<B: IoBuf> fmt::Debug for SendTo<'_, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SendTo").finish_non_exhaustive()
    }
}

/// What a receive's slot holds while the system has the receive: the
/// buffer, and the room for the sender's address and its length, which the
/// system writes as the receive completes.
struct Receiving<B> {
    buf: B,
    from: RawAddr,
    guard: PlainRecv,
}

/// Starts a connected UDP receive only if it can return a single datagram.
///
/// # Safety
///
/// As for [`Start`].
unsafe fn checked_recv<B: IoBufMut>(
    socket: sys::Handle,
    buf: &mut B,
    overlapped: *mut sys::Overlapped,
) -> io::Result<Started> {
    messages::check_plain_recv(socket_of(socket))?;
    // SAFETY: the caller supplies the live socket, buffer and OVERLAPPED.
    unsafe { start_recv(socket, buf, overlapped) }
}

/// Starts a receive of a datagram and its sender's address, as `op`'s
/// `Start` says.
///
/// # Safety
///
/// As for `Start`.
unsafe fn start_recv_from<B: IoBufMut>(
    socket: sys::Handle,
    receiving: &mut Receiving<B>,
    overlapped: *mut sys::Overlapped,
) -> io::Result<Started> {
    receiving.guard.check(socket_of(socket))?;
    let mut buffer = sys::WsaBuf {
        len: u32::try_from(receiving.buf.bytes_total()).unwrap_or(u32::MAX),
        buf: receiving.buf.stable_mut_ptr(),
    };
    let mut flags = 0;
    let mut received = 0;
    // SAFETY: the caller's promise for the socket, the slot and the
    // `OVERLAPPED`; the buffer is writable for that many bytes, as
    // `IoBufMut` promises; the room for the address and its length are in
    // the slot, where the system writes them as the receive completes; and
    // Winsock copies the `WSABUF`, reads the flags and writes the count
    // before the call returns.
    let failed = unsafe {
        sys::WSARecvFrom(
            socket_of(socket),
            &mut buffer,
            1,
            &mut received,
            &mut flags,
            receiving.from.bytes.as_mut_ptr(),
            &mut receiving.from.len,
            overlapped,
            ptr::null(),
        )
    };
    taken(failed == 0, received)
}

/// The future of [`UdpSocket::recv_from`]. It hands the buffer, an
/// [`IoBufMut`], back with how many bytes of the datagram it holds and the
/// address the datagram came from.
///
/// It starts the receive when first polled. Dropping it before the receive
/// completes cancels the receive, and the buffer is dropped once the
/// cancellation has completed.
#[must_use = "futures do nothing unless polled"]
pub struct RecvFrom<'a, B: IoBufMut> {
    op: Op<'a, Receiving<B>>,
}

impl<B: IoBufMut> RecvFrom<'_, B> {
    /// Cancels the receive if no datagram has come `duration` after it
    /// starts: it then fails with `ERROR_TIMEOUT`, of
    /// [`io::ErrorKind::TimedOut`], and hands the buffer back, as with any
    /// other error. A datagram received before the cancellation can stop
    /// the receive is the receive's.
    ///
    /// This has no effect once the receive has started.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.op.set_limit(Limit::After(duration));
        self
    }
}

impl<B: IoBufMut> Future for RecvFrom<'_, B> {
    type Output = BufResult<(usize, SocketAddr), B>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let start = start_recv_from::<B>;
        let (result, receiving) = ready!(self.op.poll_with(cx, start, datagram_outcome));
        let Receiving { mut buf, from, .. } = receiving;
        let result = result.and_then(|received| {
            // A count beyond the buffer would be the length of a datagram
            // that did not fit, of which the buffer holds what did.
            let received = (received as usize).min(buf.bytes_total());
            // SAFETY: the system wrote the bytes it reports receiving from
            // the start of the buffer, within its `bytes_total`.
            unsafe { buf.set_init(received) };
            Ok((received, from.to_socket_addr()?))
        });
        Poll::Ready((result, buf))
    }
}

impl<B: IoBufMut> fmt::Debug for RecvFrom<'_, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RecvFrom").finish_non_exhaustive()
    }
}
