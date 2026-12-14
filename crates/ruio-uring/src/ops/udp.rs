//! UDP sends that carry controls of their own.

use std::fmt;
use std::io;
use std::mem;
use std::ptr;

use ruio_sys as sys;
use ruio_udp::UdpSendMeta;
use ruio_udp::linux::SendControl;

use crate::buf::{BufResult, IoBuf};
use crate::{Completion, Fd, Operation, SockAddr};

struct Message {
    header: libc::msghdr,
    iov: libc::iovec,
    addr: SockAddr,
    control: SendControl,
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
        let control = match SendControl::encode(meta) {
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
        let control = msg.control.as_bytes();
        msg.header.msg_control = control.as_ptr().cast_mut().cast();
        msg.header.msg_controllen = control.len() as _;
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
