//! Winsock UDP ancillary data. The wire layout needs no Winsock calls.

use std::io;
use std::mem::MaybeUninit;
use std::net::IpAddr;
use std::num::NonZeroU16;

use ruio_udp::{EcnCodepoint, UdpRecvMeta};

pub(crate) const IPPROTO_IP: i32 = 0;
pub(crate) const IPPROTO_UDP: i32 = 17;
pub(crate) const IPPROTO_IPV6: i32 = 41;
// At both IP levels the packet info and ECN controls use the receive
// option's number.
pub(crate) const IP_PKTINFO: i32 = 19;
pub(crate) const IP_RECVECN: i32 = 50;
pub(crate) const UDP_SEND_MSG_SIZE: i32 = 2;
const UDP_COALESCED_INFO: i32 = 3;

// WSA_CMSG_LEN and WSA_CMSG_SPACE: a native SIZE_T and two INTs, with
// each following header aligned to the alignment of the first.
const HEADER: usize = size_of::<usize>() + 2 * size_of::<i32>();
const ALIGN: usize = align_of::<usize>();

#[repr(C)]
pub(crate) struct RecvControl {
    _align: [usize; 0],
    bytes: [MaybeUninit<u8>; 128],
}

impl RecvControl {
    #[inline]
    pub(crate) const fn uninit() -> Self {
        Self {
            _align: [],
            bytes: [MaybeUninit::uninit(); 128],
        }
    }

    #[inline]
    pub(crate) const fn capacity(&self) -> usize {
        self.bytes.len()
    }

    #[inline]
    pub(crate) fn as_mut_ptr(&mut self) -> *mut u8 {
        self.bytes.as_mut_ptr().cast()
    }

    /// Decodes the first `len` bytes written by `WSARecvMsg`.
    ///
    /// # Safety
    ///
    /// The caller must guarantee that the first `len` bytes (when
    /// `len <= self.capacity()`) have been initialized by Winsock.
    pub(crate) unsafe fn decode(
        &self,
        len: usize,
        payload: usize,
        meta: &mut UdpRecvMeta,
    ) -> io::Result<()> {
        if meta.control_truncated {
            return Ok(());
        }
        if len > self.bytes.len() {
            return Err(malformed());
        }
        // SAFETY: caller guarantees the first `len` bytes are initialized.
        let bytes = unsafe { std::slice::from_raw_parts(self.bytes.as_ptr().cast::<u8>(), len) };
        decode_bytes(bytes, payload, meta)
    }
}

#[repr(C)]
pub(crate) struct Control {
    _align: [usize; 0],
    pub(crate) bytes: [u8; 128],
}

impl Control {
    pub(crate) fn new() -> Self {
        Self {
            _align: [],
            bytes: [0; 128],
        }
    }

    // Room for IN6_PKTINFO, ECN and the segmentation DWORD together.
    pub(crate) fn push(&mut self, cursor: &mut usize, level: i32, kind: i32, data: &[u8]) {
        let len = HEADER + data.len();
        let head = *cursor + size_of::<usize>();
        self.bytes[*cursor..head].copy_from_slice(&len.to_ne_bytes());
        self.bytes[head..head + 4].copy_from_slice(&level.to_ne_bytes());
        self.bytes[head + 4..head + 8].copy_from_slice(&kind.to_ne_bytes());
        self.bytes[*cursor + HEADER..*cursor + len].copy_from_slice(data);
        *cursor += len.next_multiple_of(ALIGN);
    }

    pub(crate) fn push_segment(&mut self, len: &mut usize, size: NonZeroU16) {
        self.push(
            len,
            IPPROTO_UDP,
            UDP_SEND_MSG_SIZE,
            &u32::from(size.get()).to_ne_bytes(),
        );
    }

    /// No boundary is inferred from a partial control buffer, even if its
    /// last record appears complete. With intact controls, an invalid
    /// header must not hide a stride and turn an aggregate into one packet.
    #[cfg(test)]
    pub(crate) fn decode(
        &self,
        len: usize,
        payload: usize,
        meta: &mut UdpRecvMeta,
    ) -> io::Result<()> {
        if meta.control_truncated {
            return Ok(());
        }
        let bytes = self.bytes.get(..len).ok_or_else(malformed)?;
        decode_bytes(bytes, payload, meta)
    }
}

fn decode_bytes(mut bytes: &[u8], payload: usize, meta: &mut UdpRecvMeta) -> io::Result<()> {
    while !bytes.is_empty() {
        let (len, rest) = bytes
            .split_first_chunk::<{ size_of::<usize>() }>()
            .ok_or_else(malformed)?;
        let (level, rest) = rest.split_first_chunk::<4>().ok_or_else(malformed)?;
        let kind = rest.first_chunk::<4>().ok_or_else(malformed)?;
        let len = usize::from_ne_bytes(*len);
        let data = bytes.get(HEADER..len).ok_or_else(malformed)?;
        match (i32::from_ne_bytes(*level), i32::from_ne_bytes(*kind)) {
            (IPPROTO_IP, IP_PKTINFO) => {
                let (ip, index) = data.split_first_chunk::<4>().ok_or_else(malformed)?;
                meta.dst_ip = Some(IpAddr::from(*ip));
                meta.interface_index = Some(dword(index)?);
            }
            (IPPROTO_IPV6, IP_PKTINFO) => {
                let (ip, index) = data.split_first_chunk::<16>().ok_or_else(malformed)?;
                meta.dst_ip = Some(IpAddr::from(*ip));
                meta.interface_index = Some(dword(index)?);
            }
            (IPPROTO_IP | IPPROTO_IPV6, IP_RECVECN) => {
                let ecn = dword(data)?;
                if ecn <= 3 {
                    meta.ecn = Some(EcnCodepoint::from_traffic_class(ecn as u8));
                }
            }
            (IPPROTO_UDP, UDP_COALESCED_INFO) => {
                let stride = u16::try_from(dword(data)?)
                    .ok()
                    .and_then(NonZeroU16::new)
                    .ok_or_else(malformed)?;
                if (!meta.payload_truncated && usize::from(stride.get()) > payload)
                    || meta.gro_segment_size.replace(stride).is_some()
                {
                    return Err(malformed());
                }
            }
            _ => {}
        }
        // The last record need not have trailing alignment padding.
        bytes = bytes.get(len.next_multiple_of(ALIGN)..).unwrap_or_default();
    }
    Ok(())
}

fn malformed() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid Winsock UDP control message",
    )
}

fn dword(data: &[u8]) -> io::Result<u32> {
    Ok(u32::from_ne_bytes(
        data.try_into().map_err(|_| malformed())?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ruio_udp::UdpMessage;

    fn meta() -> UdpRecvMeta {
        UdpRecvMeta::new(([127, 0, 0, 1], 4000).into())
    }

    #[test]
    fn segmentation_on_send_is_a_udp_dword() {
        let mut control = Control::new();
        let mut len = 0;
        control.push(&mut len, IPPROTO_IPV6, IP_PKTINFO, &[0; 20]);
        control.push(&mut len, IPPROTO_IPV6, IP_RECVECN, &2_u32.to_ne_bytes());
        let start = len;
        control.push_segment(&mut len, NonZeroU16::new(1200).unwrap());
        let record = &control.bytes[start..len];
        assert_eq!(&record[..size_of::<usize>()], &(HEADER + 4).to_ne_bytes());
        assert_eq!(&record[HEADER - 8..HEADER - 4], &17_i32.to_ne_bytes());
        assert_eq!(&record[HEADER - 4..HEADER], &2_i32.to_ne_bytes());
        assert_eq!(&record[HEADER..HEADER + 4], &1200_u32.to_ne_bytes());
        assert_eq!(len % ALIGN, 0);
    }

    #[test]
    fn coalesced_info_survives_other_controls_and_a_short_last_segment() {
        let mut control = Control::new();
        let mut len = 0;
        control.push(&mut len, IPPROTO_IP, IP_RECVECN, &2_u32.to_ne_bytes());
        let end = len + HEADER + 4;
        // IPPROTO_UDP / UDP_COALESCED_INFO in a Winsock receive buffer.
        control.push(&mut len, 17, 3, &1200_u32.to_ne_bytes());
        let mut msg = UdpMessage {
            data: vec![1; 2437],
            meta: meta(),
        };
        let mut recv = RecvControl::uninit();
        assert_eq!(recv.capacity(), control.bytes.len());
        // SAFETY: both slices have length `end <= 128` and do not overlap.
        unsafe {
            std::ptr::copy_nonoverlapping(control.bytes.as_ptr(), recv.as_mut_ptr(), end);
        }
        // SAFETY: the first `end` bytes of `recv` were initialized above.
        unsafe { recv.decode(end, msg.data.len(), &mut msg.meta) }.unwrap();
        assert_eq!(msg.meta.ecn, Some(EcnCodepoint::Ect0));
        let lens: Vec<_> = msg
            .data
            .chunks(msg.stride().unwrap())
            .map(<[u8]>::len)
            .collect();
        assert_eq!(lens, [1200, 1200, 37]);

        // The original stride may exceed the copied prefix on MSG_TRUNC.
        msg.data.truncate(20);
        msg.meta = meta();
        msg.meta.payload_truncated = true;
        control.decode(end, msg.data.len(), &mut msg.meta).unwrap();
        assert_eq!(msg.stride(), None);
    }

    #[test]
    fn malformed_or_truncated_controls_do_not_fabricate_boundaries() {
        let mut control = Control::new();
        for data in [
            &[3, 0][..],
            &[0; 4],
            &65536_u32.to_ne_bytes(),
            &5_u32.to_ne_bytes(),
        ] {
            let mut len = 0;
            control.push(&mut len, IPPROTO_UDP, UDP_COALESCED_INFO, data);
            assert!(control.decode(len, 4, &mut meta()).is_err());
        }
        let mut len = 0;
        for _ in 0..2 {
            control.push(
                &mut len,
                IPPROTO_UDP,
                UDP_COALESCED_INFO,
                &2_u32.to_ne_bytes(),
            );
        }
        assert!(control.decode(len, 4, &mut meta()).is_err());
        control.bytes[..size_of::<usize>()].copy_from_slice(&usize::MAX.to_ne_bytes());
        assert!(control.decode(len, 4, &mut meta()).is_err());
        let mut msg = UdpMessage {
            data: vec![0; 4],
            meta: meta(),
        };
        msg.meta.control_truncated = true;
        control.decode(len, 4, &mut msg.meta).unwrap();
        assert_eq!(msg.stride(), None);
    }
}
