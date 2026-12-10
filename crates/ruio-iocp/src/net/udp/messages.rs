//! Per-packet controls for UDP. Winsock hands out the message operations
//! for each socket's provider, separately from the ordinary UDP calls.

use std::fmt;
use std::future::{Future, poll_fn};
use std::io;
use std::net::{self, IpAddr, SocketAddr};
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::ptr;
use std::task::{Context, Poll, ready};

use ruio_buf::{BufResult, IoBuf};
use ruio_udp::{EcnCodepoint, UdpCapabilities, UdpRecvMeta, UdpRecvOptions, UdpSendMeta};

use super::super::datagrams::{Datagrams, receive_from};
use super::super::{extension, last_error, outcome, socket_of, taken};
use super::{PlainRecv, RawAddr, Receives, Sending, UdpSocket, start_send_to};
use crate::buf::{BufLease, BufPool};
use crate::op::{Op, Started};
use crate::sys;
use crate::udp_cmsg::{Control, RecvControl};

/// One datagram received with [`UdpSocket::recv_msg_stream`].
pub type UdpMessage = ruio_udp::UdpMessage<BufLease>;

/// RUIO's send batch budget, not a guarantee about a particular route.
const MAX_SEND_SEGMENTS: usize = 64;

/// Cached capability bits for non-adopted sockets (`UdpSocket::checked_opts`).
const OPT_SEND_SEG: u8 = 1 << 0;
const OPT_PKTINFO_V4: u8 = 1 << 1;
const OPT_PKTINFO_V6: u8 = 1 << 2;
const OPT_ECN_V4: u8 = 1 << 3;
const OPT_ECN_V6: u8 = 1 << 4;

/// The receive option is a byte limit, not a segment count. Leave room
/// for the UDP header within a 16-bit packet length.
const MAX_COALESCED_BYTES: u32 = u16::MAX as u32 - 8;

impl UdpSocket {
    /// Adopts the existing socket on the current engine without rebinding.
    /// See [`configure_messages`](Self::configure_messages) for the options.
    pub fn from_std_with_messages(
        socket: net::UdpSocket,
        options: UdpRecvOptions,
    ) -> io::Result<(Self, UdpCapabilities)> {
        let mut socket = Self::adopt(socket)?;
        let capabilities = socket.configure_messages(options)?;
        Ok((socket, capabilities))
    }

    /// Enables requested packet info, ECN and receive coalescing where the
    /// provider supports them. Existing settings are not cleared. Enabling
    /// coalescing (or observing it already enabled) makes subsequent receives
    /// message-only, even after the stream is dropped.
    ///
    /// Configure at setup. After a plain overlapped receive, enabling
    /// coalescing can return `ResourceBusy` until the port has reaped pending
    /// I/O. Aliases must not change offloads during I/O or read without
    /// metadata on a coalescing socket.
    pub fn configure_messages(&mut self, options: UdpRecvOptions) -> io::Result<UdpCapabilities> {
        let socket = socket_of(self.socket.raw());
        let local = self.local_addr()?;
        // The ordinary path needs no IP controls. In particular, Wine 9
        // reports IPV6_V6ONLY as one byte rather than a Winsock DWORD.
        // Leave the IP options alone and report conservative limits.
        if sys::is_wine() {
            check_plain_recv(socket)?;
            return Ok(UdpCapabilities::default());
        }
        let levels = ip_levels(socket, local)?;
        let recv = self.recv_extension()?;
        if (options.dst_ip || options.ecn) && recv.is_some() {
            for level in levels.into_iter().flatten() {
                if options.dst_ip {
                    enable_control(socket, level, sys::IP_PKTINFO)?;
                }
                if options.ecn {
                    enable_control(socket, level, sys::IP_RECVECN)?;
                }
            }
        }
        let mut caps = UdpCapabilities::default();
        // Probe the socket we will use. Setting a size and restoring it
        // would also change sends issued through a duplicate in the meantime.
        if udp_option(socket, sys::UDP_SEND_MSG_SIZE)? == Some(0)
            && self.send_extension()?.is_some()
        {
            caps.max_transmit_segments = MAX_SEND_SEGMENTS;
        }
        // Do not infer a no-fragmentation guarantee from the address family
        // or a requested setting. Require explicit PMTU enforcement for
        // every IP version the socket can use.
        caps.may_fragment = levels.into_iter().flatten().any(|level| {
            get_option(socket, level, sys::IP_MTU_DISCOVER).ok() != Some(sys::IP_PMTUDISC_DO)
        });
        if let Some(bytes) = self.configure_coalescing(socket, options.gro, recv.is_some())? {
            caps.max_coalesced_bytes = Some(bytes);
            // In the worst case each full datagram carries only one byte.
            caps.max_receive_segments = bytes.get();
        }
        Ok(caps)
    }

    fn configure_coalescing(
        &mut self,
        socket: sys::Socket,
        enable: bool,
        has_recv_msg: bool,
    ) -> io::Result<Option<NonZeroUsize>> {
        let option = sys::UDP_RECV_MAX_COALESCED_SIZE;
        let Some(mut bytes) = udp_option(socket, option)? else {
            return Ok(None);
        };
        if bytes == 0 {
            if !enable || !has_recv_msg {
                return Ok(None);
            }
            // &mut excludes live receive futures, but a dropped one's
            // cancellation may still be in flight. A zero-byte peek never
            // consumes a datagram and does not constrain this transition.
            if self.receives.get() == Receives::Used && self.socket.engine().has_pending_io() {
                return Err(io::ErrorKind::ResourceBusy.into());
            }
            match set_option(socket, sys::IPPROTO_UDP, option, MAX_COALESCED_BYTES) {
                Err(err) if unsupported_option(&err) => return Ok(None),
                result => result?,
            }
        }
        // Fail closed even if the provider can't deliver metadata or
        // reading back a setting we just enabled fails.
        self.receives.set(Receives::Messages);
        if !has_recv_msg {
            return Err(unsupported("coalesced UDP receives require WSARecvMsg"));
        }
        if bytes == 0 {
            bytes = get_option(socket, sys::IPPROTO_UDP, option)?;
        }
        let limit = NonZeroUsize::new(bytes as usize)
            .ok_or_else(|| unsupported("provider did not enable UDP receive coalescing"))?;
        Ok(Some(limit))
    }

    /// Sends a datagram, or segments the payload for this send alone.
    /// A rejected batch returns the buffer and is never retried unsplit.
    pub fn send_msg<B: IoBuf>(&self, buf: B, meta: UdpSendMeta) -> SendMsg<'_, B> {
        let controls = self.send_controls(meta, buf.bytes_init());
        let check_send_size = self.shared_options;
        let sending = SendingMsg {
            datagram: Sending {
                buf,
                to: RawAddr::new(&meta.destination),
            },
            controls,
            segmented: meta.segment_size.is_some(),
            check_send_size,
            message: None,
        };
        SendMsg {
            op: Op::new(self.socket.target(), sending, 0),
        }
    }

    fn check_cached_option(&self, bit: u8, level: i32, name: i32) -> io::Result<()> {
        if !self.shared_options && self.checked_opts.get() & bit != 0 {
            return Ok(());
        }
        get_option(socket_of(self.socket.raw()), level, name)?;
        if !self.shared_options {
            self.checked_opts.set(self.checked_opts.get() | bit);
        }
        Ok(())
    }

    fn send_controls(&self, meta: UdpSendMeta, bytes: usize) -> io::Result<Option<SendControls>> {
        if meta.src_ip.is_none() && meta.ecn.is_none() && meta.segment_size.is_none() {
            return Ok(None);
        }
        // Wine 9 advertises WSASendMsg but ignores its entire control
        // buffer, even when IP_PKTINFO is supported as a socket option.
        if sys::is_wine() {
            return Err(unsupported(
                "the UDP provider cannot send per-packet controls",
            ));
        }
        if meta.ecn == Some(EcnCodepoint::Ce) {
            return Err(unsupported("Winsock does not allow setting CE on send"));
        }
        let socket = socket_of(self.socket.raw());
        let destination = meta.destination.ip().to_canonical();
        let is_v4 = destination.is_ipv4();
        let level = if is_v4 {
            sys::IPPROTO_IP
        } else {
            sys::IPPROTO_IPV6
        };
        let mut control = Control::new();
        let mut len = 0;
        if let Some(size) = meta.segment_size {
            if bytes.div_ceil(usize::from(size.get())) > MAX_SEND_SEGMENTS {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "too many UDP segments",
                ));
            }
            if !self.shared_options && self.checked_opts.get() & OPT_SEND_SEG == 0 {
                check_send_size(socket, true)?;
                self.checked_opts
                    .set(self.checked_opts.get() | OPT_SEND_SEG);
            }
            control.push_segment(&mut len, size);
        }
        if let Some(source) = meta.src_ip {
            let source = source.to_canonical();
            if source.is_unspecified() || source.is_ipv4() != is_v4 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "UDP source must specify an address of the destination's IP version",
                ));
            }
            // Do not submit a control an older provider may not recognize.
            let bit = if is_v4 {
                OPT_PKTINFO_V4
            } else {
                OPT_PKTINFO_V6
            };
            self.check_cached_option(bit, level, sys::IP_PKTINFO)?;
            // IN_PKTINFO and IN6_PKTINFO end with the interface index.
            // Leave it zero to use the interface of the given address.
            let mut info = [0; 20];
            let info = match source {
                IpAddr::V4(ip) => {
                    info[..4].copy_from_slice(&ip.octets());
                    &info[..8]
                }
                IpAddr::V6(ip) => {
                    info[..16].copy_from_slice(&ip.octets());
                    &info[..]
                }
            };
            control.push(&mut len, level, sys::IP_PKTINFO, info);
        }
        if let Some(ecn) = meta.ecn {
            let bit = if is_v4 { OPT_ECN_V4 } else { OPT_ECN_V6 };
            self.check_cached_option(bit, level, sys::IP_RECVECN)?;
            control.push(
                &mut len,
                level,
                sys::IP_RECVECN,
                &(ecn as i32).to_ne_bytes(),
            );
        }

        let send = self
            .send_extension()?
            .ok_or_else(|| unsupported("the UDP provider has no WSASendMsg"))?;
        Ok(Some(SendControls { send, control, len }))
    }

    fn recv_extension(&self) -> io::Result<Option<sys::WsaRecvMsg>> {
        if let Some(cached) = self.recv_msg.get() {
            return Ok(cached);
        }
        let recv = recv_extension(socket_of(self.socket.raw()))?;
        self.recv_msg.set(Some(recv));
        Ok(recv)
    }

    fn send_extension(&self) -> io::Result<Option<sys::WsaSendMsg>> {
        if let Some(send) = self.send_msg.get() {
            return Ok(Some(send));
        }
        let mut send: Option<sys::WsaSendMsg> = None;
        // SAFETY: the option is a nullable pointer of the exact type the ID names.
        let status = unsafe {
            extension(
                socket_of(self.socket.raw()),
                &sys::WSAID_WSASENDMSG,
                (&raw mut send).cast(),
            )
        };
        let send = optional_extension(status, send)?;
        self.send_msg.set(send);
        Ok(send)
    }

    /// Receives into the pool's full buffers, with any controls the socket
    /// reports. If the provider has no reliable `WSARecvMsg`, returns
    /// ordinary datagrams without ancillary observations only if the socket
    /// is not coalescing.
    pub fn recv_msg_stream(&self, pool: &BufPool) -> io::Result<RecvMsgStream<'_>> {
        let socket = socket_of(self.socket.raw());
        let recv = self.recv_extension()?;
        let guard = if recv.is_some() {
            PlainRecv::Allow
        } else {
            self.plain_recv()
        };
        guard.check(socket)?;
        Ok(RecvMsgStream {
            datagrams: Datagrams::new(&self.socket, pool, 0, guard),
            recv,
        })
    }
}

fn unsupported(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, reason)
}

fn unsupported_option(err: &io::Error) -> bool {
    matches!(
        err.raw_os_error(),
        Some(sys::WSAENOPROTOOPT | sys::WSAEOPNOTSUPP)
    )
}

fn optional_extension<T>(status: io::Result<()>, function: Option<T>) -> io::Result<Option<T>> {
    match status {
        Ok(()) => Ok(function),
        // Providers also use WSAEINVAL for an unknown extension GUID.
        Err(err) if unsupported_option(&err) || err.raw_os_error() == Some(sys::WSAEINVAL) => {
            Ok(None)
        }
        Err(err) => Err(err),
    }
}

fn recv_extension(socket: sys::Socket) -> io::Result<Option<sys::WsaRecvMsg>> {
    // Wine 9 advertises WSARecvMsg but can report WSAEMSGSIZE without
    // MSG_TRUNC or a valid byte count. Select WSARecvFrom before a receive
    // can consume the datagram, not after a message call fails.
    if sys::is_wine() {
        return Ok(None);
    }
    let mut recv: Option<sys::WsaRecvMsg> = None;
    // SAFETY: the option is a nullable pointer of the exact type the ID names.
    let status = unsafe { extension(socket, &sys::WSAID_WSARECVMSG, (&raw mut recv).cast()) };
    optional_extension(status, recv)
}

/// The value of one of `socket`'s options, as a `u32`. The system may give
/// a boolean in fewer bytes, as Windows build 26300 gives `IPV6_V6ONLY` in
/// one: those are the value's first on a little-endian machine, as every
/// Windows one is, and the rest stay zero.
fn get_option(socket: sys::Socket, level: i32, name: i32) -> io::Result<u32> {
    let mut value = 0_u32;
    let mut len = size_of_val(&value) as i32;
    // SAFETY: the socket is open and the output is writable for `len` bytes.
    let status = unsafe { sys::getsockopt(socket, level, name, (&raw mut value).cast(), &mut len) };
    if status != 0 {
        return Err(last_error());
    }
    // A partial DWORD is not a valid segmentation/coalescing size; in
    // particular its low byte alone must not be taken to mean disabled.
    if !(1..=size_of_val(&value)).contains(&(len as usize))
        || (level == sys::IPPROTO_UDP && len as usize != size_of_val(&value))
    {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(value)
}

fn enable_control(socket: sys::Socket, level: i32, name: i32) -> io::Result<()> {
    match set_option(socket, level, name, 1) {
        Err(err) if unsupported_option(&err) => Ok(()),
        result => result,
    }
}

fn set_option(socket: sys::Socket, level: i32, name: i32, value: u32) -> io::Result<()> {
    // SAFETY: the socket is open and Winsock reads only the supplied bytes.
    let status = unsafe {
        sys::setsockopt(
            socket,
            level,
            name,
            (&raw const value).cast(),
            size_of_val(&value) as i32,
        )
    };
    if status != 0 {
        return Err(last_error());
    }
    Ok(())
}

fn ip_levels(socket: sys::Socket, local: SocketAddr) -> io::Result<[Option<i32>; 2]> {
    let (v4, v6) = match local.ip() {
        IpAddr::V4(_) => (true, false),
        IpAddr::V6(ip) if ip.to_ipv4_mapped().is_some() => (true, false),
        IpAddr::V6(ip) => (
            ip.is_unspecified() && get_option(socket, sys::IPPROTO_IPV6, sys::IPV6_V6ONLY)? == 0,
            true,
        ),
    };
    Ok([
        v4.then_some(sys::IPPROTO_IP),
        v6.then_some(sys::IPPROTO_IPV6),
    ])
}

fn udp_option(socket: sys::Socket, name: i32) -> io::Result<Option<u32>> {
    match get_option(socket, sys::IPPROTO_UDP, name) {
        Ok(value) => Ok(Some(value)),
        Err(err) if unsupported_option(&err) => Ok(None),
        // Only these IPPROTO_UDP queries have this exception: Wine 9
        // rejects the whole level with WSAEINVAL. Keep probing, since
        // providers that implement the option may report a nonzero value.
        Err(err) if err.raw_os_error() == Some(sys::WSAEINVAL) && sys::is_wine() => Ok(None),
        Err(err) => Err(err),
    }
}

pub(super) fn check_plain_recv(socket: sys::Socket) -> io::Result<()> {
    if udp_option(socket, sys::UDP_RECV_MAX_COALESCED_SIZE)?.is_some_and(|size| size != 0) {
        return Err(PlainRecv::error());
    }
    Ok(())
}

/// Do not send a super-packet on a provider without segmentation, or let
/// an inherited socket-wide setting split an ordinary datagram.
pub(super) fn check_send_size(socket: sys::Socket, segmented: bool) -> io::Result<()> {
    match udp_option(socket, sys::UDP_SEND_MSG_SIZE)? {
        Some(0) => Ok(()),
        Some(_) => Err(unsupported("socket-wide UDP segmentation is enabled")),
        None if segmented => Err(unsupported("UDP segmentation is unavailable")),
        None => Ok(()),
    }
}

/// The future of [`UdpSocket::send_msg`]. Dropping it cancels a pending
/// send; the operation retains the buffer until its completion is reaped.
#[must_use = "futures do nothing unless polled"]
pub struct SendMsg<'a, B: IoBuf> {
    op: Op<'a, SendingMsg<B>>,
}

impl<B: IoBuf> Future for SendMsg<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let (result, sending) = ready!(self.op.poll_with(cx, start_send_msg::<B>, outcome));
        Poll::Ready((result.map(|sent| sent as usize), sending.datagram.buf))
    }
}

impl<B: IoBuf> fmt::Debug for SendMsg<'_, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SendMsg").finish_non_exhaustive()
    }
}

struct SendingMsg<B> {
    datagram: Sending<B>,
    controls: io::Result<Option<SendControls>>,
    segmented: bool,
    check_send_size: bool,
    message: Option<sys::WsaMsg>,
}

struct SendControls {
    send: sys::WsaSendMsg,
    control: Control,
    len: usize,
}

/// Starts a message as `op`'s `Start` says.
///
/// # Safety
///
/// As for `Start`.
unsafe fn start_send_msg<B: IoBuf>(
    handle: sys::Handle,
    sending: &mut SendingMsg<B>,
    overlapped: *mut sys::Overlapped,
) -> io::Result<Started> {
    let controls = match &mut sending.controls {
        Ok(controls) => controls,
        Err(err) => return Err(std::mem::replace(err, io::ErrorKind::Unsupported.into())),
    };
    let socket = socket_of(handle);
    if sending.check_send_size {
        check_send_size(socket, sending.segmented)?;
    }
    let len = u32::try_from(sending.datagram.buf.bytes_init())
        .map_err(|_| io::ErrorKind::InvalidInput)?;
    let Some(controls) = controls else {
        // SAFETY: the same slot and OVERLAPPED are valid for an ordinary send.
        return unsafe { start_send_to(handle, &mut sending.datagram, overlapped) };
    };

    let mut buffer = sys::WsaBuf {
        len,
        buf: sending.datagram.buf.stable_ptr().cast_mut(),
    };
    let message = sending.message.insert(sys::WsaMsg {
        name: sending.datagram.to.bytes.as_mut_ptr(),
        name_len: sending.datagram.to.len,
        buffers: &mut buffer,
        buffer_count: 1,
        control: controls.control.buffer(controls.len),
        flags: 0,
    });
    let mut sent = 0;
    // SAFETY: the message, address, payload and controls live in the slot
    // until delivery. Winsock copies the WSABUF descriptor and writes the
    // count before returning.
    let status = unsafe { (controls.send)(socket, message, 0, &mut sent, overlapped, None) };
    taken(status == 0, sent)
}

/// A UDP message stream. It waits on the socket's port without holding a
/// lease, then receives without waiting once a buffer is available.
pub struct RecvMsgStream<'a> {
    datagrams: Datagrams<'a>,
    recv: Option<sys::WsaRecvMsg>,
}

impl RecvMsgStream<'_> {
    /// Polls for the next message. An error ends the stream.
    pub fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<io::Result<UdpMessage>>> {
        self.step(Some(cx))
    }

    /// Receives the next message.
    pub async fn next(&mut self) -> Option<io::Result<UdpMessage>> {
        poll_fn(|cx| self.poll_next(cx)).await
    }

    /// Takes the next message if the stream can receive it without waiting.
    pub fn next_ready(&mut self) -> Option<io::Result<UdpMessage>> {
        match self.step(None) {
            Poll::Ready(next) => next,
            Poll::Pending => None,
        }
    }

    /// Whether the stream has yielded its final error.
    pub fn is_ended(&self) -> bool {
        self.datagrams.is_ended()
    }

    fn step(&mut self, cx: Option<&mut Context<'_>>) -> Poll<Option<io::Result<UdpMessage>>> {
        match self.recv {
            Some(recv) => self
                .datagrams
                .step_with(cx, |socket, lease| receive_msg(recv, socket, lease)),
            None => self.datagrams.step_with(cx, |socket, lease| {
                let received = receive_from(socket, lease)?;
                let mut meta = UdpRecvMeta::new(received.from.to_socket_addr()?);
                meta.payload_truncated = received.truncated;
                Ok(UdpMessage {
                    data: received.lease,
                    meta,
                })
            }),
        }
    }
}

impl fmt::Debug for RecvMsgStream<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RecvMsgStream")
            .field("ended", &self.is_ended())
            .finish_non_exhaustive()
    }
}

fn receive_msg(
    recv: sys::WsaRecvMsg,
    socket: sys::Handle,
    mut data: BufLease,
) -> io::Result<UdpMessage> {
    let mut from = RawAddr::room();
    let mut control = RecvControl::uninit();
    let mut control_len = control.capacity();
    let mut flags = 0;
    data.fill(|room| {
        let mut buffer = sys::WsaBuf {
            len: u32::try_from(room.len()).unwrap_or(u32::MAX),
            buf: room.as_mut_ptr(),
        };
        let mut message = sys::WsaMsg {
            name: from.bytes.as_mut_ptr(),
            name_len: from.len,
            buffers: &mut buffer,
            buffer_count: 1,
            control: sys::WsaBuf {
                len: control_len as u32,
                buf: control.as_mut_ptr(),
            },
            flags: 0,
        };
        let mut received = u32::MAX;
        // SAFETY: the socket is open and nonblocking. No OVERLAPPED is
        // supplied, so all writable buffers need only live through the call.
        let status = unsafe {
            recv(
                socket_of(socket),
                &mut message,
                &mut received,
                ptr::null_mut(),
                None,
            )
        };
        flags = message.flags;
        if status != 0 {
            let err = last_error();
            // This error can mean either kind of truncation, or both.
            if err.raw_os_error() != Some(sys::WSAEMSGSIZE)
                || flags & (sys::MSG_TRUNC | sys::MSG_CTRUNC) == 0
            {
                return Err(err);
            }
        }
        from.len = message.name_len;
        control_len = message.control.len as usize;
        if flags & sys::MSG_TRUNC != 0 {
            Ok(buffer.len as usize)
        } else if received <= buffer.len && received != u32::MAX {
            Ok(received as usize)
        } else {
            Err(io::ErrorKind::InvalidData.into())
        }
    })?;

    let mut meta = UdpRecvMeta::new(from.to_socket_addr()?);
    meta.payload_truncated = flags & sys::MSG_TRUNC != 0;
    meta.control_truncated = flags & sys::MSG_CTRUNC != 0;
    // SAFETY: `WSARecvMsg` initialized `control_len` bytes of `control`
    // (and `decode` validates `control_len <= control.capacity()`).
    unsafe { control.decode(control_len, data.len(), &mut meta) }?;
    Ok(UdpMessage { data, meta })
}

impl Control {
    fn buffer(&mut self, len: usize) -> sys::WsaBuf {
        sys::WsaBuf {
            len: len as u32,
            buf: self.bytes.as_mut_ptr(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::windows::io::AsRawSocket;
    use std::task::Waker;

    #[test]
    fn plain_receives_check_the_adopted_socket_before_consuming() -> io::Result<()> {
        crate::net::tests::run(async {
            let raw = net::UdpSocket::bind("127.0.0.1:0")?;
            let fd = raw.as_raw_socket() as sys::Socket;
            if recv_extension(fd)?.is_none()
                || udp_option(fd, sys::UDP_RECV_MAX_COALESCED_SIZE)?.is_none()
            {
                return Ok(());
            }
            let mut socket = UdpSocket::adopt(raw.try_clone()?)?;
            let peer = net::UdpSocket::bind("127.0.0.1:0")?;
            socket.connect(peer.local_addr()?)?;
            let pool = BufPool::new(1, 2048)?;
            {
                let connected = socket.recv(Vec::with_capacity(100));
                let addressed = socket.recv_from(Vec::with_capacity(100));
                let mut connected_stream = socket.recv_stream(&pool);
                let mut addressed_stream = socket.recv_from_stream(&pool)?;
                set_option(fd, sys::IPPROTO_UDP, sys::UDP_RECV_MAX_COALESCED_SIZE, 4096)?;
                peer.send_to(b"kept", socket.local_addr()?)?;
                assert_eq!(
                    connected.await.0.unwrap_err().kind(),
                    io::ErrorKind::Unsupported
                );
                assert_eq!(
                    addressed.await.0.unwrap_err().kind(),
                    io::ErrorKind::Unsupported
                );
                assert_eq!(
                    connected_stream.next().await.unwrap().unwrap_err().kind(),
                    io::ErrorKind::Unsupported
                );
                assert_eq!(
                    addressed_stream.next().await.unwrap().unwrap_err().kind(),
                    io::ErrorKind::Unsupported
                );
                assert!(connected_stream.is_ended() && addressed_stream.is_ended());
            }
            let caps = socket.configure_messages(UdpRecvOptions::default())?;
            assert_eq!(caps.max_receive_segments, 4096);
            assert_eq!(
                udp_option(fd, sys::UDP_RECV_MAX_COALESCED_SIZE)?,
                Some(4096)
            );
            let mut messages = socket.recv_msg_stream(&pool)?;
            let kept = messages.next().await.unwrap()?;
            assert_eq!(&*kept.data, b"kept");
            assert_eq!(kept.stride(), Some(4));
            Ok(())
        })
    }

    #[test]
    fn coalescing_waits_for_a_cancelled_plain_receive_to_retire() -> io::Result<()> {
        crate::net::tests::run(async {
            let mut socket = UdpSocket::bind("127.0.0.1:0")?;
            let fd = socket_of(socket.socket.raw());
            if recv_extension(fd)?.is_none()
                || udp_option(fd, sys::UDP_RECV_MAX_COALESCED_SIZE)? != Some(0)
            {
                return Ok(());
            }
            let mut pending = Box::pin(socket.recv_from(Vec::with_capacity(4)));
            assert!(
                pending
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            drop(pending);
            let mut options = UdpRecvOptions::default();
            options.gro = true;
            assert_eq!(
                socket.configure_messages(options).unwrap_err().kind(),
                io::ErrorKind::ResourceBusy
            );
            assert_eq!(udp_option(fd, sys::UDP_RECV_MAX_COALESCED_SIZE)?, Some(0));
            Ok(())
        })
    }

    #[test]
    fn an_inherited_send_size_is_not_used_or_overwritten() -> io::Result<()> {
        crate::net::tests::run(async {
            let raw = net::UdpSocket::bind("127.0.0.1:0")?;
            let fd = raw.as_raw_socket() as sys::Socket;
            if sys::is_wine() || udp_option(fd, sys::UDP_SEND_MSG_SIZE)?.is_none() {
                return Ok(());
            }
            let socket = UdpSocket::adopt(raw.try_clone()?)?;
            let peer = net::UdpSocket::bind("127.0.0.1:0")?;
            let addr = peer.local_addr()?;
            socket.connect(addr)?;
            let connected = socket.send(vec![1; 1400]);
            let addressed = socket.send_to(vec![2; 1400], addr);
            let message = socket.send_msg(vec![3; 1400], UdpSendMeta::new(addr));
            set_option(fd, sys::IPPROTO_UDP, sys::UDP_SEND_MSG_SIZE, 1200)?;
            for (i, (result, buf)) in [connected.await, addressed.await, message.await]
                .into_iter()
                .enumerate()
            {
                assert_eq!(result.unwrap_err().kind(), io::ErrorKind::Unsupported);
                assert_eq!(buf, vec![i as u8 + 1; 1400]);
            }
            assert_eq!(udp_option(fd, sys::UDP_SEND_MSG_SIZE)?, Some(1200));
            peer.set_nonblocking(true)?;
            assert_eq!(
                peer.recv_from(&mut [0; 1]).unwrap_err().kind(),
                io::ErrorKind::WouldBlock
            );
            Ok(())
        })
    }
}
