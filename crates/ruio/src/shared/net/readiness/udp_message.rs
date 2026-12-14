//! UDP messages: a datagram and the metadata of its packet, sent and
//! received one at a time, or received several in a call.

use std::collections::VecDeque;
use std::io::{self, IoSlice};
use std::mem::{self, MaybeUninit};
use std::net::SocketAddr;
use std::os::fd::{AsFd, AsRawFd};
use std::pin::Pin;
use std::ptr;
use std::task::{Context, Poll};

use socket2::{MsgHdr, SockAddr, SockAddrStorage, SockRef};

use super::engine::{Interest, Registration};
use super::op::Operation;
use super::udp::backend::{self, Message};
use super::udp_batch::decode_inet_storage;
use super::{MAX_BYTES, UdpMessage, UdpRecvMeta, UdpSendMeta, inet, initialized, writable};
use crate::buf::{BufLease, BufResult, IoBuf, IoBufMut};

/// Whether `err` is of an option or a control message the system lacks.
/// The codes are compared one at a time: two of them are one on Linux,
/// which a pattern of all three would not allow.
pub(super) fn unavailable(err: &io::Error) -> bool {
    err.raw_os_error().is_some_and(|code| {
        code == libc::ENOPROTOOPT || code == libc::EOPNOTSUPP || code == libc::ENOTSUP
    })
}

/// Whether `err` is of a call the system lacks, whose work then goes a
/// datagram at a time.
pub(super) fn unbatched(err: &io::Error) -> bool {
    err.raw_os_error().is_some_and(|code| {
        code == libc::ENOSYS || code == libc::EOPNOTSUPP || code == libc::ENOTSUP
    })
}

/// The room a receive has for control messages.
const CONTROL_ROOM: usize = 512;

/// Room for a receive's control messages, aligned as the system aligns
/// their headers.
#[repr(C)]
struct ControlRoom {
    _align: [libc::cmsghdr; 0],
    bytes: [MaybeUninit<u8>; CONTROL_ROOM],
}

impl ControlRoom {
    const UNINIT: Self = Self {
        _align: [],
        bytes: [MaybeUninit::uninit(); CONTROL_ROOM],
    };

    /// The metadata of a datagram from `peer`, with what the control
    /// messages that a receive left here say of it. The receive was given
    /// `room` bytes of this room, counted `len` bytes of control messages
    /// and set `flags`; `cut` says whether the payload was cut short.
    ///
    /// # Safety
    ///
    /// The receive wrote the control messages it counted to the start of
    /// this room, or as many of them as `room` bytes hold.
    unsafe fn meta(
        &self,
        peer: SocketAddr,
        cut: bool,
        flags: libc::c_int,
        len: usize,
        room: usize,
    ) -> UdpRecvMeta {
        let mut meta = UdpRecvMeta::new(peer);
        meta.payload_truncated = cut;
        meta.control_truncated = flags & libc::MSG_CTRUNC != 0 || len > room;
        // SAFETY: the caller's, as this function's.
        let controls = unsafe { self.bytes[..len.min(room)].assume_init_ref() };
        backend::decode_controls(controls, &mut meta);
        meta
    }
}

/// How many bytes of a datagram a buffer with `room` took, and whether the
/// datagram was cut short: `len` is what the receive counted, which is more
/// than the room where the receive had a byte beyond it to tell by, and
/// `flags` are those it set.
pub(super) fn taken(len: usize, room: usize, flags: libc::c_int) -> (usize, bool) {
    (len.min(room), len > room || flags & backend::TRUNCATED != 0)
}

/// Sends one UDP message, returning the original buffer on success or error.
/// Dropping a pending send releases its write readiness wait.
#[must_use = "futures do nothing unless polled"]
#[derive(Debug)]
pub struct SendMsg<'a, B> {
    op: Operation<'a, B>,
    meta: UdpSendMeta,
}

impl<'a, B> SendMsg<'a, B> {
    pub(super) fn new(registration: &'a Registration, buf: B, meta: UdpSendMeta) -> Self {
        Self {
            op: Operation::new(registration, buf),
            meta,
        }
    }
}

impl<B: IoBuf> Future for SendMsg<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Self { op, meta } = self.get_mut();
        op.poll_with(cx, Interest::Writable, |socket, buf| {
            send(socket, initialized(buf), *meta)
        })
    }
}

pub(super) fn send(socket: &SockRef<'_>, data: &[u8], meta: UdpSendMeta) -> io::Result<usize> {
    let mut slot = MaybeUninit::uninit();
    let control = backend::encode_send_control(socket, meta, &mut slot)?;

    let addr = SockAddr::from(meta.destination);
    let iov = [IoSlice::new(data)];
    let mut msg = MsgHdr::new().with_addr(&addr).with_buffers(&iov);
    if !control.is_empty() {
        msg = msg.with_control(control);
    }
    match socket.sendmsg(&msg, libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL) {
        Err(err) if !control.is_empty() && unavailable(&err) => {
            Err(io::Error::new(io::ErrorKind::Unsupported, err))
        }
        result => result,
    }
}

pub(super) fn recv<B: IoBufMut>(socket: &Registration, buf: &mut B) -> io::Result<UdpRecvMeta> {
    // Leave room for inherited controls as well as the ones we request; the
    // kernel fills up to `msg_controllen` so zeroing beforehand is unnecessary.
    let mut control = ControlRoom::UNINIT;
    let mut peer = SockAddrStorage::zeroed();
    let dst = writable(buf);
    let mut iov = libc::iovec {
        iov_base: dst.as_mut_ptr().cast(),
        iov_len: dst.len().min(MAX_BYTES),
    };
    // SAFETY: null pointers and zero lengths form an empty msghdr.
    let mut msg: libc::msghdr = unsafe { mem::zeroed() };
    msg.msg_name = ptr::from_mut(&mut peer).cast();
    msg.msg_namelen = size_of_val(&peer) as _;
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    if backend::native_controls() {
        msg.msg_control = control.bytes.as_mut_ptr().cast();
        msg.msg_controllen = CONTROL_ROOM as _;
    }
    let control_len = msg.msg_controllen as usize;
    // SAFETY: each pointer in msg covers writable storage for the length
    // supplied; this nonblocking call does not retain any of them.
    let n = unsafe { libc::recvmsg(socket.as_fd().as_raw_fd(), &mut msg, libc::MSG_DONTWAIT) };
    let n = usize::try_from(n).map_err(|_| io::Error::last_os_error())?;
    if msg.msg_namelen as usize > size_of_val(&peer) {
        return Err(io::ErrorKind::InvalidData.into());
    }
    // SAFETY: recvmsg wrote a UDP address of this length into zeroed storage.
    let peer = inet(unsafe { SockAddr::new(peer, msg.msg_namelen) })?;
    let (copied, cut) = taken(n, iov.iov_len, msg.msg_flags);
    // SAFETY: recvmsg initialized the copied prefix of the sole iovec.
    unsafe { buf.set_init(copied) };
    let len = msg.msg_controllen as usize;
    // SAFETY: recvmsg wrote the control messages into the room it was
    // given, which is none when no control buffer was passed.
    Ok(unsafe { control.meta(peer, cut, msg.msg_flags, len, control_len) })
}

/// Maximum number of UDP messages received in one call by
/// [`RecvMsgStream`](super::RecvMsgStream).
pub(super) const MSG_RECV_BATCH: usize = 16;

/// Receives up to `leases.len()` (capped at [`MSG_RECV_BATCH`]) datagrams and
/// their ancillary data in one call, returning the first item and
/// appending any additional items to `buffered`.
pub(super) fn recv_batch(
    socket: &Registration,
    leases: &mut [Option<BufLease>],
    buffered: &mut VecDeque<io::Result<UdpMessage>>,
) -> io::Result<UdpMessage> {
    let count = leases.len().min(MSG_RECV_BATCH);
    let mut controls = [const { ControlRoom::UNINIT }; MSG_RECV_BATCH];
    let mut peers = [MaybeUninit::<libc::sockaddr_storage>::uninit(); MSG_RECV_BATCH];
    let mut overflow = [MaybeUninit::<u8>::uninit(); MSG_RECV_BATCH];
    let mut caps = [0usize; MSG_RECV_BATCH];
    let mut iovs = [[MaybeUninit::<libc::iovec>::uninit(); 2]; MSG_RECV_BATCH];
    let mut msgs = [MaybeUninit::<Message>::uninit(); MSG_RECV_BATCH];

    let addr_cap = size_of::<libc::sockaddr_storage>();
    for i in 0..count {
        let lease = leases[i].as_mut().expect("caller supplied count leases");
        let dst = writable(lease);
        let cap = dst.len().min(MAX_BYTES);
        caps[i] = cap;
        let iovlen = if cap == 0 {
            iovs[i][0].write(libc::iovec {
                iov_base: overflow[i].as_mut_ptr().cast(),
                iov_len: 1,
            });
            1
        } else {
            iovs[i][0].write(libc::iovec {
                iov_base: dst.as_mut_ptr().cast(),
                iov_len: cap,
            });
            iovs[i][1].write(libc::iovec {
                iov_base: overflow[i].as_mut_ptr().cast(),
                iov_len: 1,
            });
            2
        };
        msgs[i].write(
            Message::new(iovs[i].as_mut_ptr().cast(), iovlen)
                .name(peers[i].as_mut_ptr().cast(), addr_cap as _)
                .control(controls[i].bytes.as_mut_ptr().cast(), CONTROL_ROOM),
        );
    }

    // SAFETY: `msgs[..count]` was initialized in the loop above.
    let msgs = unsafe { msgs[..count].assume_init_mut() };
    // SAFETY: `socket` is live and every pointer in `msgs` covers
    // distinct writable storage valid for this nonblocking call.
    let received = unsafe { backend::recv(socket.as_fd().as_raw_fd(), msgs) }?.get();
    // Release unused leases back to the pool before returning.
    for slot in &mut leases[received..count] {
        drop(slot.take());
    }

    let mut first = None;
    for i in 0..received {
        let mut data = leases[i].take().expect("lease present for received packet");
        let msg = &msgs[i];
        // SAFETY: the receive wrote `msg.name_len()` bytes of peer address into `peers[i]`.
        let item = unsafe { decode_inet_storage(&peers[i], msg.name_len()) }.map(|peer| {
            let (copied, cut) = taken(msg.data_len(), caps[i], msg.flags());
            // SAFETY: the receive initialized `copied` bytes of `data`.
            unsafe { data.set_init(copied) };
            let len = msg.control_len();
            // SAFETY: the receive wrote the control messages into `controls[i]`.
            let meta = unsafe { controls[i].meta(peer, cut, msg.flags(), len, CONTROL_ROOM) };
            UdpMessage { data, meta }
        });
        if i == 0 {
            first = Some(item);
        } else {
            buffered.push_back(item);
        }
    }
    first.expect("a receive fills at least one")
}
