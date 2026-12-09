//! Per-packet controls for UDP. Winsock hands out the message operations
//! for each socket's provider, separately from the ordinary UDP calls.

use std::fmt;
use std::future::{Future, poll_fn};
use std::io;
use std::net::{self, IpAddr, SocketAddr};
use std::pin::Pin;
use std::ptr;
use std::task::{Context, Poll, ready};

use ruio_buf::{BufResult, IoBuf};
use ruio_udp::{EcnCodepoint, UdpCapabilities, UdpRecvMeta, UdpRecvOptions, UdpSendMeta};

use super::super::datagrams::{Datagrams, receive_from};
use super::super::{extension, last_error, outcome, socket_of, taken};
use super::{RawAddr, Sending, UdpSocket, start_send_to};
use crate::buf::{BufLease, BufPool};
use crate::op::{Op, Started};
use crate::sys;

/// One datagram received with [`UdpSocket::recv_msg_stream`].
pub type UdpMessage = ruio_udp::UdpMessage<BufLease>;

/// RUIO's send batch budget, not a guarantee about a particular route.
const MAX_SEND_SEGMENTS: usize = 64;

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

    /// Enables the requested packet info and ECN controls where the provider
    /// supports them. Existing receive settings are not cleared. Coalescing
    /// and timestamps are not enabled, and an already coalescing socket is
    /// rejected rather than treating its aggregates as single datagrams.
    pub fn configure_messages(&mut self, options: UdpRecvOptions) -> io::Result<UdpCapabilities> {
        let socket = socket_of(self.socket.raw());
        let local = self.local_addr()?;
        require_no_offload(socket, sys::UDP_RECV_MAX_COALESCED_SIZE)?;
        // The ordinary path needs no IP controls. In particular, Wine 9
        // reports IPV6_V6ONLY as one byte rather than a Winsock DWORD.
        // Leave the IP options alone and report conservative limits.
        if sys::is_wine() {
            return Ok(UdpCapabilities::default());
        }
        let levels = ip_levels(socket, local)?;
        if (options.dst_ip || options.ecn) && recv_extension(socket)?.is_some() {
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
        Ok(caps)
    }

    /// Sends a datagram, or segments the payload for this send alone.
    /// A rejected batch returns the buffer and is never retried unsplit.
    pub fn send_msg<B: IoBuf>(&self, buf: B, meta: UdpSendMeta) -> SendMsg<'_, B> {
        let controls = self.send_controls(meta, buf.bytes_init());
        let sending = SendingMsg {
            datagram: Sending {
                buf,
                to: RawAddr::new(&meta.destination),
            },
            controls,
            segmented: meta.segment_size.is_some(),
            message: None,
        };
        SendMsg {
            op: Op::new(self.socket.target(), sending, 0),
        }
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
        let level = if destination.is_ipv4() {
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
            // Winsock takes a DWORD here, not Linux's u16 UDP_SEGMENT.
            control.push(
                &mut len,
                sys::IPPROTO_UDP,
                sys::UDP_SEND_MSG_SIZE,
                &u32::from(size.get()).to_ne_bytes(),
            );
        }
        if let Some(source) = meta.src_ip {
            let source = source.to_canonical();
            if source.is_unspecified() || source.is_ipv4() != destination.is_ipv4() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "UDP source must specify an address of the destination's IP version",
                ));
            }
            // Do not submit a control an older provider may not recognize.
            get_option(socket, level, sys::IP_PKTINFO)?;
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
            get_option(socket, level, sys::IP_RECVECN)?;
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
    /// ordinary datagrams without ancillary observations. A coalescing
    /// socket is not supported by either path.
    pub fn recv_msg_stream(&self, pool: &BufPool) -> io::Result<RecvMsgStream<'_>> {
        let socket = socket_of(self.socket.raw());
        require_no_offload(socket, sys::UDP_RECV_MAX_COALESCED_SIZE)?;
        Ok(RecvMsgStream {
            datagrams: Datagrams::new(&self.socket, pool, 0),
            recv: recv_extension(socket)?,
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
    if !(1..=size_of_val(&value)).contains(&(len as usize)) {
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

fn require_no_offload(socket: sys::Socket, name: i32) -> io::Result<()> {
    if udp_option(socket, name)?.is_some_and(|size| size != 0) {
        return Err(unsupported(
            "the UDP socket has a socket-wide offload enabled",
        ));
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
    check_send_size(socket, sending.segmented)?;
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
    let mut control = Control::new();
    let mut control_len = control.bytes.len();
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
            control: control.buffer(control_len),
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
    if control_len <= control.bytes.len() {
        read_controls(&control.bytes[..control_len], &mut meta);
    } else if !meta.control_truncated {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(UdpMessage { data, meta })
}

// WSA_CMSG_LEN and WSA_CMSG_SPACE: a native SIZE_T and two INTs, with
// each following header aligned to the alignment of the first.
const CMSG_HEADER: usize = size_of::<usize>() + 2 * size_of::<i32>();
const CMSG_ALIGN: usize = align_of::<usize>();

#[repr(C)]
struct Control {
    _align: [usize; 0],
    bytes: [u8; 128],
}

impl Control {
    fn new() -> Self {
        Self {
            _align: [],
            bytes: [0; 128],
        }
    }

    fn buffer(&mut self, len: usize) -> sys::WsaBuf {
        sys::WsaBuf {
            len: len as u32,
            buf: self.bytes.as_mut_ptr(),
        }
    }

    // Room for IN6_PKTINFO, ECN and the UDP segmentation DWORD together.
    fn push(&mut self, cursor: &mut usize, level: i32, kind: i32, data: &[u8]) {
        let len = CMSG_HEADER + data.len();
        let head = *cursor + size_of::<usize>();
        self.bytes[*cursor..head].copy_from_slice(&len.to_ne_bytes());
        self.bytes[head..head + 4].copy_from_slice(&level.to_ne_bytes());
        self.bytes[head + 4..head + 8].copy_from_slice(&kind.to_ne_bytes());
        self.bytes[*cursor + CMSG_HEADER..*cursor + len].copy_from_slice(data);
        *cursor += len.next_multiple_of(CMSG_ALIGN);
    }
}

fn read_controls(mut bytes: &[u8], meta: &mut UdpRecvMeta) {
    while let Some((len, header)) = bytes.split_first_chunk::<{ size_of::<usize>() }>()
        && let Some((level, header)) = header.split_first_chunk::<4>()
        && let Some((kind, _)) = header.split_first_chunk::<4>()
    {
        let len = usize::from_ne_bytes(*len);
        let Some(data) = bytes.get(CMSG_HEADER..len) else {
            break;
        };
        match (i32::from_ne_bytes(*level), i32::from_ne_bytes(*kind)) {
            (sys::IPPROTO_IP, sys::IP_PKTINFO) => {
                if let Some((ip, index)) = data.split_first_chunk::<4>()
                    && let Some(index) = index.first_chunk::<4>()
                {
                    meta.dst_ip = Some(IpAddr::from(*ip));
                    meta.interface_index = Some(u32::from_ne_bytes(*index));
                }
            }
            (sys::IPPROTO_IPV6, sys::IP_PKTINFO) => {
                if let Some((ip, index)) = data.split_first_chunk::<16>()
                    && let Some(index) = index.first_chunk::<4>()
                {
                    meta.dst_ip = Some(IpAddr::from(*ip));
                    meta.interface_index = Some(u32::from_ne_bytes(*index));
                }
            }
            (sys::IPPROTO_IP | sys::IPPROTO_IPV6, sys::IP_RECVECN) => {
                if let Some(value) = data.first_chunk::<4>() {
                    let ecn = i32::from_ne_bytes(*value);
                    if (0..=3).contains(&ecn) {
                        meta.ecn = Some(EcnCodepoint::from_traffic_class(ecn as u8));
                    }
                }
            }
            _ => {}
        }
        // Winsock may omit trailing alignment padding on the last record.
        bytes = bytes.get(len.next_multiple_of(CMSG_ALIGN)..).unwrap_or(&[]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::windows::io::AsRawSocket;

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
