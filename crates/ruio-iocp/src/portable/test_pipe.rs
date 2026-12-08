//! A duplex pipe with an overlapped server and bounded buffers. Neither
//! end is attached to a port; the peer can withhold data or backpressure
//! a write until a test releases it.

use std::fs::{File, OpenOptions};
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::{FromRawHandle, OwnedHandle};
use std::ptr;

use crate::sys;

pub(super) fn pair(test: &str, buffer: u32, client_flags: u32) -> (OwnedHandle, File) {
    let name = format!(r"\\.\pipe\ruio-iocp-portable-{}-{test}", std::process::id());
    let wide: Vec<u16> = name.encode_utf16().chain([0]).collect();
    // SAFETY: the name is read during the call, which makes the pipe's
    // first instance and returns its server's end.
    let server = unsafe {
        sys::CreateNamedPipeW(
            wide.as_ptr(),
            sys::PIPE_ACCESS_DUPLEX
                | sys::FILE_FLAG_FIRST_PIPE_INSTANCE
                | sys::FILE_FLAG_OVERLAPPED,
            sys::PIPE_REJECT_REMOTE_CLIENTS,
            1,
            buffer,
            buffer,
            0,
            ptr::null(),
        )
    };
    assert_ne!(server, sys::INVALID_HANDLE_VALUE);
    // SAFETY: the handle is new, and nothing else owns it.
    let server = unsafe { OwnedHandle::from_raw_handle(server) };
    let client = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(client_flags)
        .open(name)
        .unwrap();
    (server, client)
}
