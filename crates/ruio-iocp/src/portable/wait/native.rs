//! NT wait completion packets. Only confirmed idle packets may be pooled.

use std::io;
use std::os::windows::io::{AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle};
use std::ptr;
use std::sync::Mutex;

use super::lock;
use crate::engine::{SIGNALED, Shared};
use crate::sys;

const SPARE_PACKETS: usize = 64;
static SPARE: Mutex<Vec<OwnedHandle>> = Mutex::new(Vec::new());

pub(super) struct Native {
    api: &'static sys::WaitPacketApi,
    packet: OwnedHandle,
}

impl Native {
    pub(super) fn new(api: &'static sys::WaitPacketApi) -> io::Result<Self> {
        let spare = lock(&SPARE).pop();
        let packet = match spare {
            Some(packet) => packet,
            None => {
                let mut raw = ptr::null_mut();
                // SAFETY: the output is writable; default object attributes.
                let status = unsafe { (api.create)(&mut raw, sys::GENERIC_ALL, ptr::null()) };
                if status < sys::STATUS_SUCCESS {
                    return Err(io::Error::from_raw_os_error(
                        sys::RtlNtStatusToDosError(status) as i32,
                    ));
                }
                // SAFETY: successful creation transferred this handle to us.
                unsafe { OwnedHandle::from_raw_handle(raw) }
            }
        };
        Ok(Self { api, packet })
    }

    pub(super) fn associate(
        &self,
        port: &Shared,
        target: BorrowedHandle<'_>,
        key: usize,
    ) -> io::Result<bool> {
        let mut signaled = 0;
        // SAFETY: the idle packet, port and target are open. The system
        // copies the key without dereferencing it and writes signaled.
        let status = unsafe {
            (self.api.associate)(
                self.packet.as_raw_handle(),
                port.port(),
                target.as_raw_handle(),
                ptr::without_provenance_mut(SIGNALED),
                ptr::without_provenance_mut(key),
                sys::STATUS_SUCCESS,
                0,
                &mut signaled,
            )
        };
        if status < sys::STATUS_SUCCESS {
            return Err(io::Error::from_raw_os_error(
                sys::RtlNtStatusToDosError(status) as i32,
            ));
        }
        // If an engine dequeued an immediate packet first, delivery
        // still owns its registration.
        Ok(signaled != 0 && self.retract(true))
    }

    pub(super) fn retract(&self, remove_signaled: bool) -> bool {
        // SAFETY: the packet is ours. Only exact success establishes
        // that no packet is queued, stashed, or waiting to post.
        unsafe {
            (self.api.cancel)(self.packet.as_raw_handle(), u8::from(remove_signaled))
                == sys::STATUS_SUCCESS
        }
    }

    /// The containing slot confirmed retirement before handing it back.
    pub(super) fn recycle(self) {
        let mut spare = lock(&SPARE);
        if spare.len() < SPARE_PACKETS {
            spare.push(self.packet);
        }
    }
}
