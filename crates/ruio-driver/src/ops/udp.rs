//! Per-message UDP controls on Linux.

use std::fmt;
use std::io;
use std::mem;
use std::net::IpAddr;
use std::ptr;

use ruio_sys as sys;
use ruio_udp::UdpSendMeta;

use crate::buf::{BufResult, IoBuf};
use crate::{Completion, Fd, Operation, SockAddr};

// Linux CMSG_LEN(0) and CMSG_SPACE(sizeof(T)). Even a record containing
// only a byte starts the following header on a native word boundary.
const ALIGN: usize = size_of::<usize>();
const HEADER: usize = size_of::<libc::cmsghdr>().next_multiple_of(ALIGN);
const fn space<T>() -> usize {
    HEADER + size_of::<T>().next_multiple_of(ALIGN)
}

const SEND_ROOM: usize = space::<libc::in6_pktinfo>() + space::<libc::c_int>() + space::<u16>();
const _: () = assert!(space::<libc::in_pktinfo>() <= space::<libc::in6_pktinfo>());

#[repr(C)]
struct Control {
    _align: [libc::cmsghdr; 0],
    bytes: [u8; SEND_ROOM],
    used: usize,
}

impl Control {
    fn encode(meta: UdpSendMeta) -> io::Result<Self> {
        let mut control = Self {
            _align: [],
            bytes: [0; SEND_ROOM],
            used: 0,
        };
        let v4 = meta.destination.ip().to_canonical().is_ipv4();
        if let Some(ip) = meta.src_ip {
            match ip.to_canonical() {
                IpAddr::V4(ip) if v4 => control.push(
                    libc::IPPROTO_IP,
                    libc::IP_PKTINFO,
                    libc::in_pktinfo {
                        ipi_ifindex: 0,
                        ipi_spec_dst: libc::in_addr {
                            s_addr: u32::from_ne_bytes(ip.octets()),
                        },
                        ipi_addr: libc::in_addr { s_addr: 0 },
                    },
                ),
                IpAddr::V6(ip) if !v4 => control.push(
                    libc::IPPROTO_IPV6,
                    libc::IPV6_PKTINFO,
                    libc::in6_pktinfo {
                        ipi6_addr: libc::in6_addr {
                            s6_addr: ip.octets(),
                        },
                        ipi6_ifindex: 0,
                    },
                ),
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "UDP source and destination IP families differ",
                    ));
                }
            }
        }
        if let Some(ecn) = meta.ecn {
            let (level, kind) = if v4 {
                (libc::IPPROTO_IP, libc::IP_TOS)
            } else {
                (libc::IPPROTO_IPV6, libc::IPV6_TCLASS)
            };
            control.push(level, kind, ecn as libc::c_int);
        }
        // Zero overrides an adopted socket's nonzero UDP_SEGMENT default.
        // Never retry a failed GSO send without its segmentation record.
        control.push(
            libc::IPPROTO_UDP,
            libc::UDP_SEGMENT,
            meta.segment_size.map_or(0, |n| n.get()),
        );
        Ok(control)
    }

    fn push<T: Copy>(&mut self, level: i32, kind: i32, value: T) {
        let record = &mut self.bytes[self.used..][..space::<T>()];
        let p = record.as_mut_ptr();
        // SAFETY: the aligned, zeroed record holds a cmsghdr and its payload.
        let header = unsafe { &mut *p.cast::<libc::cmsghdr>() };
        header.cmsg_level = level;
        header.cmsg_type = kind;
        header.cmsg_len = (HEADER + size_of::<T>()) as _;
        // SAFETY: the slice reserves sizeof(T) bytes after the header.
        unsafe {
            record[HEADER..]
                .as_mut_ptr()
                .cast::<T>()
                .write_unaligned(value)
        };
        self.used += record.len();
    }
}

struct Message {
    header: libc::msghdr,
    iov: libc::iovec,
    addr: SockAddr,
    control: Control,
}

/// One owned UDP `SENDMSG`. Its control messages apply only to this send.
pub struct SendMsg<B> {
    fd: Fd,
    buf: B,
    msg: Box<Message>,
}

impl<B: IoBuf> SendMsg<B> {
    /// Builds a send without consuming the buffer on invalid metadata.
    pub fn new(fd: impl Into<Fd>, buf: B, meta: UdpSendMeta) -> Result<Self, (io::Error, B)> {
        let control = match Control::encode(meta) {
            Ok(control) => control,
            Err(err) => return Err((err, buf)),
        };
        let msg = Box::new(Message {
            // SAFETY: null pointers and zero lengths form an empty msghdr.
            header: unsafe { mem::zeroed() },
            iov: libc::iovec {
                iov_base: ptr::null_mut(),
                iov_len: 0,
            },
            addr: meta.destination.into(),
            control,
        });
        Ok(Self {
            fd: fd.into(),
            buf,
            msg,
        })
    }
}

// SAFETY: all pointers other than the payload point within one box, which
// stays put when the operation moves. IoBuf keeps the payload in place and
// readable. A copying SENDMSG posts one terminal CQE; even on cancellation
// the driver owns the operation until the kernel has finished with it.
unsafe impl<B: IoBuf> Operation for SendMsg<B> {
    type Output = BufResult<usize, B>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        let msg = &mut *self.msg;
        msg.iov.iov_base = self.buf.stable_ptr().cast_mut().cast();
        msg.iov.iov_len = self.buf.bytes_init();
        msg.header.msg_iov = &raw mut msg.iov;
        msg.header.msg_iovlen = 1;
        msg.header.msg_name = msg.addr.as_ptr().cast_mut().cast();
        msg.header.msg_namelen = msg.addr.len() as _;
        msg.header.msg_control = msg.control.bytes.as_mut_ptr().cast();
        msg.header.msg_controllen = msg.control.used as _;
        self.fd.apply(sqe);
        sqe.opcode = sys::IORING_OP_SENDMSG;
        sqe.addr = (&raw const msg.header).expose_provenance() as u64;
        sqe.len = 1;
    }

    fn complete(self, completion: Completion) -> Self::Output {
        (completion.result().map(|n| n as usize), self.buf)
    }
}

impl<B> fmt::Debug for SendMsg<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SendMsg")
            .field("fd", &self.fd)
            .field("destination", &self.msg.addr)
            .finish_non_exhaustive()
    }
}
