use std::io;
use std::mem::MaybeUninit;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::os::fd::AsRawFd;
use std::ptr;

use socket2::{Domain, Protocol, SockAddr, SockAddrStorage, Socket, Type};

use crate::msgx::{self, MsgHdrX};

pub(super) const BATCH: usize = 16;
const MAX_DATAGRAM: usize = 64 * 1024;
const CONTROL_WORDS: usize = 64;

pub(super) fn bind(addr: SocketAddr) -> io::Result<UdpSocket> {
    let (level, pktinfo) = match addr {
        SocketAddr::V4(_) => (libc::IPPROTO_IP, libc::IP_RECVDSTADDR),
        SocketAddr::V6(_) => (libc::IPPROTO_IPV6, libc::IPV6_RECVPKTINFO),
    };
    let socket = Socket::new(Domain::for_address(addr), Type::DGRAM, Some(Protocol::UDP))?;
    socket.set_nonblocking(true)?;
    socket.set_reuse_port(true)?;

    let on: libc::c_int = 1;
    // Destination metadata is optional. Some kernels reject the option and
    // others accept it without emitting the corresponding control message.
    // SAFETY: socket is live and both packet-info options take a C int.
    if unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            level,
            pktinfo,
            ptr::from_ref(&on).cast(),
            size_of_val(&on) as _,
        )
    } == -1
    {
        let error = io::Error::last_os_error();
        if !matches!(
            error.raw_os_error(),
            Some(libc::ENOPROTOOPT | libc::EOPNOTSUPP | libc::ENOTSUP)
        ) {
            return Err(error);
        }
    }
    socket.bind(&addr.into())?;
    Ok(socket.into())
}

pub(super) struct Datagram<'a> {
    pub(super) data: &'a [u8],
    pub(super) from: SocketAddr,
    pub(super) truncated: bool,
    pub(super) unicast: bool,
}

pub(super) struct Scratch {
    /// `BATCH` contiguous 64 KiB payload slots, lazily page-faulted by the OS
    /// as slots are actually written by `recvmsg_x`.
    data: Box<[MaybeUninit<u8>]>,
    /// Peer address storage for each slot; kept zeroed between calls.
    froms: Box<[SockAddrStorage; BATCH]>,
    /// Darwin ancillary records align to 4 bytes; left uninitialized up to
    /// `msg_controllen`.
    controls: Box<[[MaybeUninit<u32>; CONTROL_WORDS]; BATCH]>,
    /// 1-byte overflow sentinels so `recvmsg_x` reports truncation via
    /// `msg_datalen > MAX_DATAGRAM` even though XNU omits `MSG_TRUNC`.
    overflow: [MaybeUninit<u8>; BATCH],
    iovs: [[libc::iovec; 2]; BATCH],
    msgs: [MsgHdrX; BATCH],
    /// Adaptive batching hint: `true` uses `recvmsg_x`, `false` probes once
    /// with `recvmsg` to avoid `msghdr_x` copy-in on single-packet traffic and
    /// switches back to `recvmsg_x` as soon as a burst arrives.
    batching: bool,
    single_streak: u8,
}

impl Scratch {
    pub(super) fn new() -> Self {
        Self {
            data: Box::new_uninit_slice(BATCH * MAX_DATAGRAM),
            froms: Box::new(std::array::from_fn(|_| SockAddrStorage::zeroed())),
            controls: Box::new([[MaybeUninit::uninit(); CONTROL_WORDS]; BATCH]),
            overflow: [MaybeUninit::uninit(); BATCH],
            iovs: [[libc::iovec {
                iov_base: ptr::null_mut(),
                iov_len: 0,
            }; 2]; BATCH],
            msgs: [const { MsgHdrX::EMPTY }; BATCH],
            batching: true,
            single_streak: 0,
        }
    }

    #[inline]
    pub(super) fn prefer_batch(&self) -> bool {
        self.batching
    }

    #[inline]
    pub(super) fn note_burst(&mut self) {
        self.batching = true;
        self.single_streak = 0;
    }

    pub(super) fn recv_batch(
        &mut self,
        socket: &UdpSocket,
        bound: IpAddr,
        max_count: usize,
        mut on_datagram: impl FnMut(Datagram<'_>),
    ) -> io::Result<usize> {
        let limit = max_count.clamp(1, BATCH);
        let base_data = self.data.as_mut_ptr();
        let control_cap = CONTROL_WORDS * size_of::<u32>();
        let addr_cap = size_of::<SockAddrStorage>();
        for i in 0..limit {
            // SAFETY: `self.data` has `BATCH * MAX_DATAGRAM` elements.
            let slot_ptr = unsafe { base_data.add(i * MAX_DATAGRAM) };
            self.iovs[i][0] = libc::iovec {
                iov_base: slot_ptr.cast(),
                iov_len: MAX_DATAGRAM,
            };
            self.iovs[i][1] = libc::iovec {
                iov_base: self.overflow[i].as_mut_ptr().cast(),
                iov_len: 1,
            };
            self.msgs[i] = MsgHdrX {
                msg_name: ptr::from_mut(&mut self.froms[i]).cast(),
                msg_namelen: addr_cap as _,
                msg_iov: self.iovs[i].as_mut_ptr(),
                msg_iovlen: 2,
                msg_control: self.controls[i].as_mut_ptr().cast(),
                msg_controllen: control_cap as _,
                msg_flags: 0,
                msg_datalen: 0,
            };
        }
        // SAFETY: `socket` is live and every pointer in `self.msgs[..limit]`
        // refers to distinct writable storage in `self` valid for the call.
        let count = unsafe {
            msgx::recvmsg_x(
                socket.as_raw_fd(),
                &mut self.msgs[..limit],
                libc::MSG_DONTWAIT,
            )
        }?;
        if count <= 1 {
            self.single_streak = self.single_streak.saturating_add(1);
            if self.single_streak >= 4 {
                self.batching = false;
            }
        } else {
            self.single_streak = 0;
        }
        let mut decode_err = None;
        for i in 0..count {
            let msg = &self.msgs[i];
            let namelen = msg.msg_namelen;
            let controllen = msg.msg_controllen;
            let flags = msg.msg_flags;
            let datalen = msg.msg_datalen;
            let from_storage = std::mem::replace(&mut self.froms[i], SockAddrStorage::zeroed());
            if decode_err.is_some() {
                continue;
            }
            if namelen as usize > addr_cap {
                decode_err = Some(io::Error::from(io::ErrorKind::InvalidData));
                continue;
            }
            // SAFETY: `recvmsg_x` wrote a UDP peer address into zeroed storage
            // and its reported length fits.
            let Some(from) = unsafe { SockAddr::new(from_storage, namelen) }.as_socket() else {
                decode_err = Some(io::Error::from(io::ErrorKind::InvalidData));
                continue;
            };
            let len = datalen.min(MAX_DATAGRAM);
            let slot = &self.data[i * MAX_DATAGRAM..i * MAX_DATAGRAM + len];
            // SAFETY: `recvmsg_x` initialized the first `len` bytes of slot `i`.
            let data = unsafe { slot.assume_init_ref() };
            let dst = if flags & libc::MSG_CTRUNC == 0 && controllen as usize <= control_cap {
                let header = libc::msghdr {
                    msg_name: ptr::null_mut(),
                    msg_namelen: 0,
                    msg_iov: ptr::null_mut(),
                    msg_iovlen: 0,
                    msg_control: self.controls[i].as_mut_ptr().cast(),
                    msg_controllen: controllen,
                    msg_flags: flags,
                };
                // SAFETY: `self.controls[i]` is 4-byte aligned, live, and
                // initialized up to `controllen`.
                unsafe { destination(&header) }
            } else {
                None
            };
            let unicast =
                dst.map_or_else(|| bound.is_unspecified() || is_unicast(bound), is_unicast);
            on_datagram(Datagram {
                data,
                from,
                truncated: datalen > MAX_DATAGRAM || flags & libc::MSG_TRUNC != 0,
                unicast,
            });
        }
        if let Some(err) = decode_err {
            return Err(err);
        }
        Ok(count)
    }

    pub(super) fn recv(
        &mut self,
        socket: &UdpSocket,
        bound: IpAddr,
    ) -> io::Result<Option<Datagram<'_>>> {
        let mut from = SockAddrStorage::zeroed();
        // Darwin ancillary records, including their headers, align to 4 bytes.
        // Leave the scratch buffer uninitialized: `destination` only inspects
        // the prefix written by `recvmsg` up to `msg_controllen`.
        let mut control = [MaybeUninit::<u32>::uninit(); CONTROL_WORDS];
        let slot = &mut self.data[..MAX_DATAGRAM];
        let mut iov = libc::iovec {
            iov_base: slot.as_mut_ptr().cast(),
            iov_len: slot.len(),
        };
        let mut msg = libc::msghdr {
            msg_name: ptr::from_mut(&mut from).cast(),
            msg_namelen: size_of_val(&from) as _,
            msg_iov: &mut iov,
            msg_iovlen: 1,
            msg_control: control.as_mut_ptr().cast(),
            msg_controllen: size_of_val(&control) as _,
            msg_flags: 0,
        };
        // SAFETY: every pointer in msg refers to writable memory of the
        // indicated length, and the socket is live for the duration.
        let n = unsafe { libc::recvmsg(socket.as_raw_fd(), &mut msg, libc::MSG_DONTWAIT) };
        if n < 0 {
            return Err(io::Error::last_os_error());
        }
        if n == 0 && msg.msg_namelen == 0 {
            // A zero-length packet still has a source address. A shut-down
            // receive side can instead return a stream-like EOF.
            return Ok(None);
        }
        if msg.msg_namelen as usize > size_of_val(&from) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        // SAFETY: recvmsg wrote a UDP peer address into zeroed storage, and
        // its reported length fits. The UDP socket only returns IPv4 or IPv6.
        let from = unsafe { SockAddr::new(from, msg.msg_namelen) }
            .as_socket()
            .ok_or(io::ErrorKind::InvalidData)?;
        let len = (n as usize).min(MAX_DATAGRAM);
        // SAFETY: recvmsg successfully initialized the first len bytes.
        let data = unsafe { self.data[..len].assume_init_ref() };
        let dst = if msg.msg_flags & libc::MSG_CTRUNC == 0
            && msg.msg_controllen as usize <= size_of_val(&control)
        {
            // SAFETY: the initialized, aligned control buffer is still
            // live, and the returned length fits in it.
            unsafe { destination(&msg) }
        } else {
            None
        };
        let unicast = dst.map_or_else(|| bound.is_unspecified() || is_unicast(bound), is_unicast);
        Ok(Some(Datagram {
            data,
            from,
            truncated: msg.msg_flags & libc::MSG_TRUNC != 0 || len < n as usize,
            unicast,
        }))
    }
}

fn ipv4(addr: libc::in_addr) -> Ipv4Addr {
    Ipv4Addr::from(addr.s_addr.to_ne_bytes())
}

fn is_unicast(addr: IpAddr) -> bool {
    match addr.to_canonical() {
        IpAddr::V4(addr) => !(addr.is_multicast() || addr.is_broadcast() || addr.is_unspecified()),
        IpAddr::V6(addr) => !(addr.is_multicast() || addr.is_unspecified()),
    }
}

// SAFETY: msg must describe live initialized control storage aligned to 4
// bytes and valid for msg_controllen bytes.
unsafe fn destination(msg: &libc::msghdr) -> Option<IpAddr> {
    // SAFETY: the caller guarantees valid control storage.
    let mut cmsg = unsafe { libc::CMSG_FIRSTHDR(msg) };
    // SAFETY: CMSG_LEN only computes Darwin's padded header length.
    let header_len = unsafe { libc::CMSG_LEN(0) } as usize;
    while !cmsg.is_null() {
        // SAFETY: CMSG_FIRSTHDR and CMSG_NXTHDR checked the header fits.
        let header = unsafe { &*cmsg };
        let remaining = msg.msg_controllen as usize - (cmsg.addr() - msg.msg_control.addr());
        let len = header.cmsg_len as usize;
        if len < header_len || len > remaining {
            break;
        }
        let data_len = len - header_len;
        // SAFETY: the validated length includes the padded header.
        let data = unsafe { libc::CMSG_DATA(cmsg) };
        match (header.cmsg_level, header.cmsg_type) {
            (libc::IPPROTO_IP, libc::IP_RECVDSTADDR) if data_len >= size_of::<libc::in_addr>() => {
                // SAFETY: validated payload is long enough for in_addr.
                let addr = unsafe { data.cast::<libc::in_addr>().read_unaligned() };
                return Some(ipv4(addr).into());
            }
            (libc::IPPROTO_IPV6, libc::IPV6_PKTINFO)
                if data_len >= size_of::<libc::in6_pktinfo>() =>
            {
                // SAFETY: validated payload is long enough for in6_pktinfo.
                let info = unsafe { data.cast::<libc::in6_pktinfo>().read_unaligned() };
                return Some(Ipv6Addr::from(info.ipi6_addr.s6_addr).into());
            }
            _ => {}
        }
        // SAFETY: the current record and its validated length are in bounds.
        cmsg = unsafe { libc::CMSG_NXTHDR(msg, cmsg) };
    }
    None
}
