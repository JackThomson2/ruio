//! The Windows functions and structures the engine uses, declared by hand
//! from the Windows SDK's headers (`minwinbase.h`, `winbase.h`,
//! `ioapiset.h`, `fileapi.h`, `namedpipeapi.h`, `handleapi.h`,
//! `synchapi.h`, `processthreadsapi.h`, `winternl.h`, `winsock2.h`,
//! `mswsock.h`, `mstcpip.h`), as `ruio-sys`
//! declares io_uring's; and the wait completion packets of `ntdll`, which
//! the headers do not declare.

use std::ffi::{CStr, c_char, c_void};
use std::ptr;
use std::sync::OnceLock;

/// `HANDLE`.
pub(crate) type Handle = *mut c_void;

/// `BOOL`: zero for false.
pub(crate) type Bool = i32;

/// `INVALID_HANDLE_VALUE`, which `CreateIoCompletionPort` takes for no
/// file, and `CreateNamedPipeW` returns on failure.
pub(crate) const INVALID_HANDLE_VALUE: Handle = ptr::without_provenance_mut(usize::MAX);

/// `INFINITE`: a wait without a timeout.
pub(crate) const INFINITE: u32 = u32::MAX;

/// `WAIT_TIMEOUT`: the error of a wait that timed out.
pub(crate) const WAIT_TIMEOUT: u32 = 258;

/// A relative Win32 timer due time: negative units of 100 ns, rounded up
/// so that the timer does not fire early.
pub(crate) fn relative_due(delay: std::time::Duration) -> i64 {
    -i64::try_from(delay.as_nanos().div_ceil(100))
        .unwrap_or(i64::MAX)
        .max(1)
}

/// `ERROR_HANDLE_EOF`: a read at or past the end of a file.
pub(crate) const ERROR_HANDLE_EOF: u32 = 38;

/// `ERROR_BROKEN_PIPE`: a read of a pipe whose other end has closed.
pub(crate) const ERROR_BROKEN_PIPE: u32 = 109;

/// `ERROR_IO_PENDING`: the system took an operation, which completes later.
pub(crate) const ERROR_IO_PENDING: u32 = 997;

/// `ERROR_PIPE_CONNECTED`: a client opened a named pipe before its server's
/// end was made to wait for one, and is connected.
pub(crate) const ERROR_PIPE_CONNECTED: u32 = 535;

/// `ERROR_OPERATION_ABORTED`: the error of an operation that was
/// cancelled, which Winsock's `WSA_OPERATION_ABORTED` is too.
pub(crate) const ERROR_OPERATION_ABORTED: u32 = 995;

/// `ERROR_TIMEOUT`: the error of an operation whose time ran out.
pub(crate) const ERROR_TIMEOUT: u32 = 1460;

/// `STATUS_PENDING`: the status in the `OVERLAPPED` of an operation that
/// has not completed, which the calls that start one set before they ask
/// the system for it.
pub(crate) const STATUS_PENDING: u32 = 0x0000_0103;

/// `STATUS_SUCCESS`.
pub(crate) const STATUS_SUCCESS: i32 = 0;

/// `STATUS_CANCELLED`: the status of an operation that was cancelled.
pub(crate) const STATUS_CANCELLED: i32 = 0xC000_0120_u32 as i32;

/// `STATUS_UNSUCCESSFUL`: what moving a file off its port fails with while
/// an operation on it has yet to be delivered by the port.
pub(crate) const STATUS_UNSUCCESSFUL: i32 = 0xC000_0001_u32 as i32;

/// `STATUS_INVALID_INFO_CLASS`: a class of query or setting that the
/// system does not have.
pub(crate) const STATUS_INVALID_INFO_CLASS: i32 = 0xC000_0003_u32 as i32;

/// `SYNCHRONIZE`: the right to wait for an object, which is all a handle of
/// the AFD driver's needs for the polls made through it.
pub(crate) const SYNCHRONIZE: u32 = 0x0010_0000;

/// `FILE_SHARE_READ`.
pub(crate) const FILE_SHARE_READ: u32 = 0x0000_0001;

/// `FILE_SHARE_WRITE`.
pub(crate) const FILE_SHARE_WRITE: u32 = 0x0000_0002;

/// `FILE_OPEN`: open what exists, and fail if nothing does.
pub(crate) const FILE_OPEN: u32 = 0x0000_0001;

/// `IOCTL_AFD_POLL`: the control code of the AFD driver's poll, which
/// completes once one of the sockets an [`AfdPollInfo`] names has one of
/// the events asked for, at once if it has one already. The SDK does not
/// declare it; Windows' own `ws2_32` makes it for `WSAPoll`.
pub(crate) const IOCTL_AFD_POLL: u32 = 0x0001_2024;

/// `SIO_BASE_HANDLE`: the `WSAIoctl` that gives the socket of the base
/// provider beneath any layered one, which the AFD driver knows.
pub(crate) const SIO_BASE_HANDLE: u32 = 0x4800_0022;

/// `CREATE_WAITABLE_TIMER_HIGH_RESOLUTION`: a timer that expires when it
/// is due rather than at the next tick of the system's timer, which
/// Windows 10 has from its version 1803.
pub(crate) const CREATE_WAITABLE_TIMER_HIGH_RESOLUTION: u32 = 0x0000_0002;

/// `TIMER_ALL_ACCESS`: every right to a timer.
pub(crate) const TIMER_ALL_ACCESS: u32 = 0x001F_0003;

/// `GENERIC_ALL`: every right to an object.
pub(crate) const GENERIC_ALL: u32 = 0x1000_0000;

/// `FILE_FLAG_OVERLAPPED`: a handle opened for overlapped I/O, whose
/// operations may complete after the calls that start them return.
pub(crate) const FILE_FLAG_OVERLAPPED: u32 = 0x4000_0000;

/// `FILE_SKIP_COMPLETION_PORT_ON_SUCCESS`: no completion is queued to the
/// port for an operation on the handle that succeeds during the call that
/// starts it.
pub(crate) const FILE_SKIP_COMPLETION_PORT_ON_SUCCESS: u8 = 0x1;

/// `FILE_SKIP_SET_EVENT_ON_HANDLE`: the handle is not signaled as its
/// operations complete, which nothing of the engine's waits for.
pub(crate) const FILE_SKIP_SET_EVENT_ON_HANDLE: u8 = 0x2;

/// `FILE_TYPE_DISK`: a file on a disk.
pub(crate) const FILE_TYPE_DISK: u32 = 0x0001;

/// Win32 `FILE_INFO_BY_HANDLE_CLASS` values, not NT file information classes.
pub(crate) const FILE_STANDARD_INFO: u32 = 1;
pub(crate) const FILE_ALLOCATION_INFO: u32 = 5;

/// `FS_INFORMATION_CLASS` for `FILE_FS_DEVICE_INFORMATION`.
pub(crate) const FILE_FS_DEVICE_INFORMATION: u32 = 4;
pub(crate) const FILE_DEVICE_DISK: u32 = 0x07;
pub(crate) const FILE_DEVICE_DISK_FILE_SYSTEM: u32 = 0x08;
pub(crate) const FILE_REMOTE_DEVICE: u32 = 0x10;

pub(crate) const FILE_ATTRIBUTE_SPARSE_FILE: u32 = 0x0200;
pub(crate) const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
pub(crate) const FILE_ATTRIBUTE_COMPRESSED: u32 = 0x0800;
pub(crate) const FILE_ATTRIBUTE_OFFLINE: u32 = 0x1000;
pub(crate) const FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS: u32 = 0x0040_0000;

/// `FileModeInformation`: the class of `NtQueryInformationFile` that asks
/// how a file was opened, which `FILE_MODE_INFORMATION` holds.
pub(crate) const FILE_MODE_INFORMATION: u32 = 16;

/// `FileAccessInformation`: the class of `NtQueryInformationFile` that asks
/// for the rights a handle grants, which `FILE_ACCESS_INFORMATION` holds.
pub(crate) const FILE_ACCESS_INFORMATION: u32 = 8;

/// `FileReplaceCompletionInformation`: the class of `NtSetInformationFile`
/// that moves a file to another port, or off its own, as
/// `FILE_COMPLETION_INFORMATION` says. Windows 8.1 and later have it.
pub(crate) const FILE_REPLACE_COMPLETION_INFORMATION: u32 = 61;

/// `FILE_SYNCHRONOUS_IO_ALERT` and `FILE_SYNCHRONOUS_IO_NONALERT`: a file
/// opened for I/O that waits, which the system does in full during the
/// call that asks for it, whatever `OVERLAPPED` the call names.
pub(crate) const FILE_SYNCHRONOUS_IO: u32 = 0x0000_0010 | 0x0000_0020;

/// `FILE_WRITE_DATA`: the right to write anywhere in a file.
pub(crate) const FILE_WRITE_DATA: u32 = 0x0002;

/// `FILE_APPEND_DATA`: the right to write at the end of a file.
pub(crate) const FILE_APPEND_DATA: u32 = 0x0004;

/// `PIPE_ACCESS_DUPLEX`: a pipe that both ends read and write.
pub(crate) const PIPE_ACCESS_DUPLEX: u32 = 0x0000_0003;

/// `FILE_FLAG_FIRST_PIPE_INSTANCE`: fail if the pipe exists already.
pub(crate) const FILE_FLAG_FIRST_PIPE_INSTANCE: u32 = 0x0008_0000;

/// `PIPE_REJECT_REMOTE_CLIENTS`: a pipe only this machine connects to. With
/// no other mode flag, the pipe carries bytes rather than messages.
pub(crate) const PIPE_REJECT_REMOTE_CLIENTS: u32 = 0x0000_0008;

/// `SOCKET`.
pub(crate) type Socket = usize;

/// `INVALID_SOCKET`, which `WSASocketW` returns on failure.
pub(crate) const INVALID_SOCKET: Socket = usize::MAX;

/// `WSA_IO_PENDING`: Winsock took an operation, which completes later.
pub(crate) const WSA_IO_PENDING: i32 = 997;

pub(crate) const WSAEINVAL: i32 = 10022;

/// `WSAEMSGSIZE`: a datagram or its controls did not fit.
pub(crate) const WSAEMSGSIZE: i32 = 10040;

/// `WSAESHUTDOWN`: the half of the socket that an operation needs was shut
/// down.
pub(crate) const WSAESHUTDOWN: i32 = 10058;

/// `WSAEWOULDBLOCK`: a call on a nonblocking socket that would have had to
/// wait: for data, for room, for a connection to accept, or for one to be
/// made.
pub(crate) const WSAEWOULDBLOCK: i32 = 10035;

/// `WSAECONNRESET`: the peer reset the connection; for an accept, one
/// that the peer gave up before it was taken.
pub(crate) const WSAECONNRESET: i32 = 10054;

/// `FIONBIO`: the `ioctlsocket` that makes a socket nonblocking, given a
/// `u_long` that is not zero, or blocking again, given zero.
pub(crate) const FIONBIO: i32 = 0x8004_667E_u32 as i32;

/// `MSG_PEEK`: a receive that leaves what it receives in the socket, for
/// the next receive to take.
pub(crate) const MSG_PEEK: u32 = 0x2;
pub(crate) const MSG_TRUNC: u32 = 0x100;
pub(crate) const MSG_CTRUNC: u32 = 0x200;

pub(crate) const WSAENOPROTOOPT: i32 = 10042;
pub(crate) const WSAEOPNOTSUPP: i32 = 10045;

/// `POLLRDNORM`: data to receive, a connection to accept, or the end, for
/// `WSAPoll`.
pub(crate) const POLLRDNORM: i16 = 0x0100;

/// `POLLRDBAND`: out-of-band data to receive, for `WSAPoll`.
pub(crate) const POLLRDBAND: i16 = 0x0200;

/// `POLLWRNORM`: room to send, for `WSAPoll`.
pub(crate) const POLLWRNORM: i16 = 0x0010;

/// `POLLERR`: an error, which `WSAPoll` reports whether asked for or not.
pub(crate) const POLLERR: i16 = 0x0001;

/// `POLLHUP`: the connection ended, which `WSAPoll` reports whether asked
/// for or not.
pub(crate) const POLLHUP: i16 = 0x0002;

/// `POLLNVAL`: no socket, which `WSAPoll` reports whether asked for or
/// not.
pub(crate) const POLLNVAL: i16 = 0x0004;

/// `AF_INET`: the address family of IPv4.
pub(crate) const AF_INET: u16 = 2;

/// `AF_INET6`: the address family of IPv6.
pub(crate) const AF_INET6: u16 = 23;

/// `SOCK_STREAM`: a stream socket.
pub(crate) const SOCK_STREAM: i32 = 1;

/// `SOCK_DGRAM`: a datagram socket.
pub(crate) const SOCK_DGRAM: i32 = 2;

pub(crate) const IPPROTO_IP: i32 = 0;

/// `IPPROTO_TCP`.
pub(crate) const IPPROTO_TCP: i32 = 6;

/// `IPPROTO_UDP`.
pub(crate) const IPPROTO_UDP: i32 = 17;

/// `IPPROTO_IPV6`: the level of the options of IPv6 sockets.
pub(crate) const IPPROTO_IPV6: i32 = 41;

/// `IPV6_V6ONLY`: whether an IPv6 socket reaches IPv6 addresses alone,
/// rather than IPv4 ones too, in their IPv6 form; a `DWORD`, which Windows
/// sets by default.
pub(crate) const IPV6_V6ONLY: i32 = 27;

// The option and control numbers below are the same at IPPROTO_IP and
// IPPROTO_IPV6. IP_ECN/IPV6_ECN (control) share the receive option number.
pub(crate) const IP_PKTINFO: i32 = 19;
pub(crate) const IP_RECVECN: i32 = 50;
pub(crate) const IP_MTU_DISCOVER: i32 = 71;
pub(crate) const IP_PMTUDISC_DO: u32 = 1;
pub(crate) const UDP_SEND_MSG_SIZE: i32 = 2;
pub(crate) const UDP_RECV_MAX_COALESCED_SIZE: i32 = 3;

/// `WSA_FLAG_OVERLAPPED`: a socket for overlapped I/O.
pub(crate) const WSA_FLAG_OVERLAPPED: u32 = 0x01;

/// `WSA_FLAG_NO_HANDLE_INHERIT`: a socket that child processes do not
/// inherit.
pub(crate) const WSA_FLAG_NO_HANDLE_INHERIT: u32 = 0x80;

/// `SOL_SOCKET`: the level of the options of sockets themselves.
pub(crate) const SOL_SOCKET: i32 = 0xffff;

/// `SO_UPDATE_ACCEPT_CONTEXT`: makes a socket that `AcceptEx` accepted a
/// connection on a connected socket in full, given the listener's socket.
pub(crate) const SO_UPDATE_ACCEPT_CONTEXT: i32 = 0x700B;

/// `SO_UPDATE_CONNECT_CONTEXT`: the same for a socket that `ConnectEx`
/// connected.
pub(crate) const SO_UPDATE_CONNECT_CONTEXT: i32 = 0x7010;

/// `SO_LINGER`: whether closing a socket waits for what it has left to
/// send, and for how long; its value is a [`Linger`].
pub(crate) const SO_LINGER: i32 = 0x0080;

/// `SO_PROTOCOL_INFOW`: what the socket's provider is, as a
/// [`ProtocolInfo`].
pub(crate) const SO_PROTOCOL_INFOW: i32 = 0x2005;

/// `XP1_IFS_HANDLES`: a provider whose sockets are handles of the system's
/// own, with no layer between that would have to see their completions.
pub(crate) const XP1_IFS_HANDLES: u32 = 0x0002_0000;

/// `SIO_GET_EXTENSION_FUNCTION_POINTER`: the `WSAIoctl` that asks a
/// socket's provider for the function a `GUID` names.
pub(crate) const SIO_GET_EXTENSION_FUNCTION_POINTER: u32 = 0xC800_0006;

/// `SIO_UDP_CONNRESET`: the `WSAIoctl` that sets whether a UDP socket's
/// receives fail with a reset once a datagram it sent found nobody at its
/// port.
pub(crate) const SIO_UDP_CONNRESET: u32 = 0x9800_000C;

/// `SIO_CPU_AFFINITY`: share a UDP port by processor. The input is the
/// system-wide processor index as a `USHORT`, supplied before `bind`.
pub(crate) const SIO_CPU_AFFINITY: u32 = 0x9800_0015;

/// `WSAID_ACCEPTEX`: names `AcceptEx`.
pub(crate) const WSAID_ACCEPTEX: Guid = Guid {
    data1: 0xb536_7df1,
    data2: 0xcbac,
    data3: 0x11cf,
    data4: [0x95, 0xca, 0x00, 0x80, 0x5f, 0x48, 0xa1, 0x92],
};

/// `WSAID_CONNECTEX`: names `ConnectEx`.
pub(crate) const WSAID_CONNECTEX: Guid = Guid {
    data1: 0x25a2_07b9,
    data2: 0xddf3,
    data3: 0x4660,
    data4: [0x8e, 0xe9, 0x76, 0xe5, 0x8c, 0x74, 0x06, 0x3e],
};

/// `WSAID_GETACCEPTEXSOCKADDRS`: names `GetAcceptExSockaddrs`.
pub(crate) const WSAID_GETACCEPTEXSOCKADDRS: Guid = Guid {
    data1: 0xb536_7df2,
    data2: 0xcbac,
    data3: 0x11cf,
    data4: [0x95, 0xca, 0x00, 0x80, 0x5f, 0x48, 0xa1, 0x92],
};

pub(crate) const WSAID_WSASENDMSG: Guid = Guid {
    data1: 0xa441_e712,
    data2: 0x754f,
    data3: 0x43ca,
    data4: [0x84, 0xa7, 0x0d, 0xee, 0x44, 0xcf, 0x60, 0x6d],
};

pub(crate) const WSAID_WSARECVMSG: Guid = Guid {
    data1: 0xf689_d7c8,
    data2: 0x6f1f,
    data3: 0x436b,
    data4: [0x8a, 0x53, 0xe5, 0x4f, 0xe3, 0x51, 0xc3, 0x22],
};

/// `PROCESSOR_NUMBER`: a logical processor within a processor group.
#[repr(C)]
#[derive(Default)]
pub(crate) struct ProcessorNumber {
    pub(crate) group: u16,
    pub(crate) number: u8,
    reserved: u8,
}

/// `OVERLAPPED`: an operation's state, which the system fills in as it
/// runs, and where in a file it reads or writes.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct Overlapped {
    /// `Internal`: the operation's status, an `NTSTATUS`, once it completes.
    pub(crate) internal: usize,
    /// `InternalHigh`: how many bytes it transferred.
    pub(crate) internal_high: usize,
    /// `Offset`: the low half of where in a file it reads or writes.
    pub(crate) offset: u32,
    /// `OffsetHigh`: the high half.
    pub(crate) offset_high: u32,
    /// `hEvent`: an event to signal as well, which the engine never asks
    /// for.
    pub(crate) event: Handle,
}

/// `OVERLAPPED_ENTRY`: a completion taken from a port.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct OverlappedEntry {
    /// `lpCompletionKey`: the key of the handle the operation was on, or of
    /// the packet posted.
    pub(crate) completion_key: usize,
    /// `lpOverlapped`: the operation's `OVERLAPPED`, or what the packet
    /// posted carried.
    pub(crate) overlapped: *mut Overlapped,
    /// `Internal`: reserved.
    pub(crate) internal: usize,
    /// `dwNumberOfBytesTransferred`.
    pub(crate) bytes_transferred: u32,
}

impl OverlappedEntry {
    /// An entry for the port to fill in.
    pub(crate) const EMPTY: Self = Self {
        completion_key: 0,
        overlapped: ptr::null_mut(),
        internal: 0,
        bytes_transferred: 0,
    };
}

/// `GUID`.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct Guid {
    pub(crate) data1: u32,
    pub(crate) data2: u16,
    pub(crate) data3: u16,
    pub(crate) data4: [u8; 8],
}

/// `WSABUF`: a buffer that a socket's operation reads into or sends.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct WsaBuf {
    /// `len`: how many bytes it has.
    pub(crate) len: u32,
    /// `buf`: where they are.
    pub(crate) buf: *mut u8,
}

/// `WSAMSG`: the address, payload buffers and ancillary data of a message.
#[repr(C)]
pub(crate) struct WsaMsg {
    pub(crate) name: *mut u8,
    pub(crate) name_len: i32,
    pub(crate) buffers: *mut WsaBuf,
    pub(crate) buffer_count: u32,
    pub(crate) control: WsaBuf,
    pub(crate) flags: u32,
}

pub(crate) type WsaSendMsg = unsafe extern "system" fn(
    Socket,
    *const WsaMsg,
    u32,
    *mut u32,
    *mut Overlapped,
    Option<WsaCompletion>,
) -> i32;

pub(crate) type WsaRecvMsg = unsafe extern "system" fn(
    Socket,
    *mut WsaMsg,
    *mut u32,
    *mut Overlapped,
    Option<WsaCompletion>,
) -> i32;

type WsaCompletion = unsafe extern "system" fn(u32, u32, *mut Overlapped, u32);

/// `WSAPOLLFD`: a socket that `WSAPoll` polls, the events it asks for, and
/// those it found.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct WsaPollFd {
    /// `fd`.
    pub(crate) fd: Socket,
    /// `events`: the `POLL*` events asked for.
    pub(crate) events: i16,
    /// `revents`: the `POLL*` events found.
    pub(crate) revents: i16,
}

/// `LINGER`: the value of `SO_LINGER`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Linger {
    /// `l_onoff`: whether closing the socket waits, zero if not.
    pub(crate) onoff: u16,
    /// `l_linger`: for how many seconds it does.
    pub(crate) linger: u16,
}

/// `WSAPROTOCOL_INFOW`: what a socket's provider is and can do, of which
/// the engine reads the first of its flags.
#[repr(C)]
pub(crate) struct ProtocolInfo {
    /// `dwServiceFlags1`.
    pub(crate) service_flags1: u32,
    /// The rest of it.
    rest: [u8; 624],
}

impl ProtocolInfo {
    /// One for the system to fill in.
    pub(crate) const EMPTY: Self = Self {
        service_flags1: 0,
        rest: [0; 624],
    };
}

const _: () = assert!(size_of::<ProtocolInfo>() == 628);

/// `LPFN_ACCEPTEX`: starts an accept on `listener` of a connection onto
/// `accepted`, a socket made for it, and writes the connection's local and
/// remote addresses to `output`, which needs `local_len` and `remote_len`
/// bytes for them, each 16 more than the largest address. True if it
/// completed at once, false with `WSA_IO_PENDING` if it completes later.
pub(crate) type AcceptEx = unsafe extern "system" fn(
    listener: Socket,
    accepted: Socket,
    output: *mut c_void,
    receive_len: u32,
    local_len: u32,
    remote_len: u32,
    received: *mut u32,
    overlapped: *mut Overlapped,
) -> Bool;

/// `LPFN_CONNECTEX`: starts connecting `socket`, which must be bound, to
/// `name`, sending `send` with the connection if it is not null. True if it
/// completed at once, false with `WSA_IO_PENDING` if it completes later.
pub(crate) type ConnectEx = unsafe extern "system" fn(
    socket: Socket,
    name: *const u8,
    name_len: i32,
    send: *const c_void,
    send_len: u32,
    sent: *mut u32,
    overlapped: *mut Overlapped,
) -> Bool;

/// `PTP_WAIT_CALLBACK`: what the thread pool calls once the handle that a
/// wait of its waits for is signaled, with the wait's context and the wait.
pub(crate) type WaitCallback = unsafe extern "system" fn(
    instance: *mut c_void,
    context: *mut c_void,
    wait: *mut c_void,
    result: u32,
);

/// `TP_CALLBACK_ENVIRON_V3`, as initialized by the inline SDK helpers
/// `InitializeThreadpoolEnvironment` and `SetThreadpoolCallbackPersistent`.
#[repr(C)]
pub(crate) struct CallbackEnvironment {
    version: u32,
    pool: *mut c_void,
    cleanup_group: *mut c_void,
    cleanup_callback: Option<unsafe extern "system" fn(*mut c_void, *mut c_void)>,
    race_dll: *mut c_void,
    activation_context: *mut c_void,
    finalization_callback: Option<unsafe extern "system" fn(*mut c_void, *mut c_void)>,
    flags: u32,
    priority: i32,
    size: u32,
}

impl CallbackEnvironment {
    /// Persistent worker of the default pool, with normal priority.
    pub(crate) const PERSISTENT: Self = Self {
        version: 3,
        pool: ptr::null_mut(),
        cleanup_group: ptr::null_mut(),
        cleanup_callback: None,
        race_dll: ptr::null_mut(),
        activation_context: ptr::null_mut(),
        finalization_callback: None,
        flags: 1 << 1, // u.s.Persistent
        priority: 1,   // TP_CALLBACK_PRIORITY_NORMAL
        size: size_of::<Self>() as u32,
    };
}

/// `LPFN_GETACCEPTEXSOCKADDRS`: finds the local and remote addresses that
/// `AcceptEx` wrote to `output`, given the lengths `AcceptEx` was given,
/// and points `local` and `remote` at them, within `output`, writing
/// their lengths to `local_addr_len` and `remote_addr_len`.
pub(crate) type GetAcceptExSockaddrs = unsafe extern "system" fn(
    output: *mut c_void,
    receive_len: u32,
    local_len: u32,
    remote_len: u32,
    local: *mut *mut u8,
    local_addr_len: *mut i32,
    remote: *mut *mut u8,
    remote_addr_len: *mut i32,
);

#[cfg(target_pointer_width = "64")]
const _: () = assert!(
    size_of::<Overlapped>() == 32
        && size_of::<OverlappedEntry>() == 32
        && size_of::<WsaBuf>() == 16
        && size_of::<CallbackEnvironment>() == 72
);
#[cfg(target_pointer_width = "32")]
const _: () = assert!(
    size_of::<Overlapped>() == 20
        && size_of::<OverlappedEntry>() == 16
        && size_of::<WsaBuf>() == 8
        && size_of::<CallbackEnvironment>() == 40
);
const _: () = assert!(size_of::<Guid>() == 16);

/// `FILE_STANDARD_INFO`: allocation size and logical EOF of an open stream.
#[repr(C)]
#[derive(Default)]
pub(crate) struct FileStandardInfo {
    pub(crate) allocation_size: i64,
    pub(crate) end_of_file: i64,
    links: u32,
    delete_pending: u8,
    pub(crate) directory: u8,
}

/// `FILE_FS_DEVICE_INFORMATION`: volume device type and characteristics.
#[repr(C)]
#[derive(Default)]
pub(crate) struct FsDeviceInfo {
    pub(crate) device_type: u32,
    pub(crate) characteristics: u32,
}

/// `IO_STATUS_BLOCK`: where the system writes the outcome of an operation
/// started with the native calls: its status, an `NTSTATUS` in the low half
/// of the first word, and what it transferred.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct IoStatusBlock {
    /// `Status`, in a union with a pointer, which gives it its size.
    pub(crate) status: usize,
    /// `Information`.
    pub(crate) information: usize,
}

/// `FILE_COMPLETION_INFORMATION`: the port a file's operations complete
/// to, none if it is null, and the key their completions carry.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct FileCompletionInformation {
    /// `Port`.
    pub(crate) port: Handle,
    /// `Key`.
    pub(crate) key: usize,
}

/// `UNICODE_STRING`: a name the native calls take, in UTF-16.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct UnicodeString {
    /// `Length`: how many bytes the name has.
    pub(crate) length: u16,
    /// `MaximumLength`: how many bytes the buffer has.
    pub(crate) maximum_length: u16,
    /// `Buffer`.
    pub(crate) buffer: *const u16,
}

/// `OBJECT_ATTRIBUTES`: what `NtCreateFile` opens, by name here.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct ObjectAttributes {
    /// `Length`: the size of the structure.
    pub(crate) length: u32,
    /// `RootDirectory`: none here, the name being absolute.
    pub(crate) root_directory: Handle,
    /// `ObjectName`.
    pub(crate) object_name: *const UnicodeString,
    /// `Attributes`.
    pub(crate) attributes: u32,
    /// `SecurityDescriptor`.
    pub(crate) security_descriptor: *const c_void,
    /// `SecurityQualityOfService`.
    pub(crate) security_quality_of_service: *const c_void,
}

/// `AFD_POLL_HANDLE_INFO`: a socket to poll, by its base handle, the events
/// to poll it for, and, once the poll has completed, those it has.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct AfdPollHandleInfo {
    /// `Handle`.
    pub(crate) handle: Handle,
    /// `PollEvents`: the `AFD_POLL_*` bits.
    pub(crate) events: u32,
    /// `Status`.
    pub(crate) status: i32,
}

/// `AFD_POLL_INFO`: a poll of the AFD driver's, of one socket here, which
/// the driver reads and writes back with the events that it found.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct AfdPollInfo {
    /// `Timeout`, in units of 100 ns, of which the largest waits for ever.
    pub(crate) timeout: i64,
    /// `NumberOfHandles`: how many of `handles` there are, and once the
    /// poll has completed, how many have events.
    pub(crate) number_of_handles: u32,
    /// `Exclusive`: whether this poll replaces the others on its sockets,
    /// which none here does.
    pub(crate) exclusive: u32,
    /// `Handles`.
    pub(crate) handles: [AfdPollHandleInfo; 1],
}

#[cfg(target_pointer_width = "64")]
const _: () = assert!(
    size_of::<IoStatusBlock>() == 16
        && size_of::<ObjectAttributes>() == 48
        && size_of::<AfdPollInfo>() == 32
);

#[link(name = "kernel32")]
unsafe extern "system" {
    fn GetModuleHandleA(name: *const c_char) -> Handle;
    fn GetProcAddress(module: Handle, name: *const c_char) -> Option<Proc>;

    /// The processor the calling thread is running on.
    pub(crate) safe fn GetCurrentProcessorNumberEx(number: &mut ProcessorNumber);

    /// The number of active processors in `group`, or zero on failure.
    pub(crate) safe fn GetActiveProcessorCount(group: u16) -> u32;

    /// Writes how Windows' clock is adjusted: by `adjustment` at each
    /// interrupt of its timer, which comes every `increment`, in units of
    /// 100 ns, at the coarsest the timer runs at, unless `disabled`. False
    /// on failure.
    pub(crate) safe fn GetSystemTimeAdjustment(
        adjustment: &mut u32,
        increment: &mut u32,
        disabled: &mut Bool,
    ) -> Bool;

    /// Makes a port, given no file and no port, or associates a file's
    /// handle with a port under a completion key. Null on failure.
    pub(crate) fn CreateIoCompletionPort(
        file: Handle,
        existing_port: Handle,
        completion_key: usize,
        concurrent_threads: u32,
    ) -> Handle;

    /// Takes up to `count` completions from the port into `entries`,
    /// waiting up to `milliseconds` for the first, and says how many in
    /// `removed`. False, with `WAIT_TIMEOUT`, if the wait timed out.
    pub(crate) fn GetQueuedCompletionStatusEx(
        port: Handle,
        entries: *mut OverlappedEntry,
        count: u32,
        removed: *mut u32,
        milliseconds: u32,
        alertable: Bool,
    ) -> Bool;

    /// Posts a packet of the caller's to the port.
    pub(crate) fn PostQueuedCompletionStatus(
        port: Handle,
        bytes_transferred: u32,
        completion_key: usize,
        overlapped: *mut Overlapped,
    ) -> Bool;

    /// Starts a read of `file` into `buffer`. True if it completed at once,
    /// false with `ERROR_IO_PENDING` if it completes later; either way its
    /// completion goes to the file's port. False with another error if it
    /// failed at once, when nothing goes to the port.
    pub(crate) fn ReadFile(
        file: Handle,
        buffer: *mut c_void,
        to_read: u32,
        read: *mut u32,
        overlapped: *mut Overlapped,
    ) -> Bool;

    /// Starts a write of `buffer` to `file`, as `ReadFile` starts a read.
    pub(crate) fn WriteFile(
        file: Handle,
        buffer: *const c_void,
        to_write: u32,
        written: *mut u32,
        overlapped: *mut Overlapped,
    ) -> Bool;

    /// Cancels the operation on `file` that `overlapped` names, whose
    /// completion still goes to the port, with `STATUS_CANCELLED` unless it
    /// completed first. False, with `ERROR_NOT_FOUND`, if it has completed.
    pub(crate) fn CancelIoEx(file: Handle, overlapped: *mut Overlapped) -> Bool;

    /// Starts waiting on a named pipe's server end for a client to open the
    /// pipe. False with `ERROR_IO_PENDING` if it completes later, its
    /// completion going to the pipe's port, and with `ERROR_PIPE_CONNECTED`
    /// if a client has opened the pipe already, when nothing goes there.
    pub(crate) fn ConnectNamedPipe(pipe: Handle, overlapped: *mut Overlapped) -> Bool;

    /// Creates a named pipe's instance, and returns its server's end, or
    /// `INVALID_HANDLE_VALUE` on failure.
    pub(crate) fn CreateNamedPipeW(
        name: *const u16,
        open_mode: u32,
        pipe_mode: u32,
        max_instances: u32,
        out_buffer_size: u32,
        in_buffer_size: u32,
        default_timeout: u32,
        security_attributes: *const c_void,
    ) -> Handle;

    /// Closes a handle.
    pub(crate) fn CloseHandle(handle: Handle) -> Bool;

    /// Sets how the completions of `handle`'s operations are reported, as
    /// `modes` say: `FILE_SKIP_COMPLETION_PORT_ON_SUCCESS`,
    /// `FILE_SKIP_SET_EVENT_ON_HANDLE`, or both. False on failure.
    pub(crate) fn SetFileCompletionNotificationModes(handle: Handle, modes: u8) -> Bool;

    /// What kind of file `handle` is: `FILE_TYPE_DISK`, or another.
    pub(crate) fn GetFileType(handle: Handle) -> u32;

    pub(crate) fn GetFileInformationByHandleEx(
        file: Handle,
        class: u32,
        info: *mut c_void,
        len: u32,
    ) -> Bool;
    pub(crate) fn SetFileInformationByHandle(
        file: Handle,
        class: u32,
        info: *const c_void,
        len: u32,
    ) -> Bool;

    #[cfg(test)]
    pub(crate) fn DeviceIoControl(
        file: Handle,
        code: u32,
        input: *const c_void,
        input_len: u32,
        output: *mut c_void,
        output_len: u32,
        returned: *mut u32,
        overlapped: *mut Overlapped,
    ) -> Bool;

    /// Creates a waitable timer with no name, as `flags` say and with the
    /// rights of `access`, or returns null.
    pub(crate) fn CreateWaitableTimerExW(
        attributes: *const c_void,
        name: *const u16,
        flags: u32,
        access: u32,
    ) -> Handle;

    /// Sets `timer` to expire at `due`, in units of 100 ns: a time from now
    /// if negative. A timer that was set is set anew, and is not signaled
    /// meanwhile, so that what waits for it still does.
    pub(crate) fn SetWaitableTimer(
        timer: Handle,
        due: *const i64,
        period: i32,
        completion: *const c_void,
        completion_arg: *const c_void,
        resume: Bool,
    ) -> Bool;

    /// Stops `timer` without changing its signaled state.
    pub(crate) fn CancelWaitableTimer(timer: Handle) -> Bool;

    /// The calling thread's last error.
    /// Creates an event with no name and the default security: one that
    /// stays signaled until it is reset if `manual_reset`, and signaled to
    /// begin with if `initial`. Null on failure.
    pub(crate) fn CreateEventW(
        attributes: *const c_void,
        manual_reset: Bool,
        initial: Bool,
        name: *const u16,
    ) -> Handle;

    /// Waits for an object to be signaled. Zero means it was signaled.
    pub(crate) fn WaitForSingleObject(object: Handle, milliseconds: u32) -> u32;

    #[cfg(test)]
    pub(crate) fn ResetEvent(event: Handle) -> Bool;

    #[cfg(test)]
    pub(crate) fn SetEvent(event: Handle) -> Bool;
    #[cfg(test)]
    pub(crate) fn CreateMutexW(attributes: *const c_void, owner: Bool, name: *const u16) -> Handle;

    /// The outcome of the operation on `file` that `overlapped` names: true
    /// and how many bytes it transferred, or false, with its error as the
    /// thread's last error, `ERROR_IO_INCOMPLETE` if it has not completed
    /// and `wait` is false. If `wait` is true, it waits for the operation
    /// to complete first, on the event that `overlapped` names.
    pub(crate) fn GetOverlappedResult(
        file: Handle,
        overlapped: *const Overlapped,
        transferred: *mut u32,
        wait: Bool,
    ) -> Bool;

    /// Creates a wait of the system's thread pool, whose `callback` is
    /// called with `context` on a thread of the pool once the handle it is
    /// set to wait for is signaled. Null on failure.
    pub(crate) fn CreateThreadpoolWait(
        callback: WaitCallback,
        context: *mut c_void,
        environment: *const CallbackEnvironment,
    ) -> *mut c_void;

    /// Has the pool's `wait` wait for `handle`, with no timeout if `timeout`
    /// is null, and call its callback once.
    pub(crate) fn SetThreadpoolWait(wait: *mut c_void, handle: Handle, timeout: *const i64);

    pub(crate) fn WaitForThreadpoolWaitCallbacks(wait: *mut c_void, cancel_pending: Bool);
    pub(crate) fn DisassociateCurrentThreadFromCallback(instance: *mut c_void);

    /// Frees the pool's `wait`, at once, or once its callback has returned
    /// if it is running, as in a call from the callback itself.
    pub(crate) fn CloseThreadpoolWait(wait: *mut c_void);

    /// Creates a thread-pool timer; null on failure.
    pub(crate) fn CreateThreadpoolTimer(
        callback: unsafe extern "system" fn(*mut c_void, *mut c_void, *mut c_void),
        context: *mut c_void,
        environment: *const c_void,
    ) -> *mut c_void;

    /// Arms the timer, or disarms it if the due time is null.
    pub(crate) fn SetThreadpoolTimer(timer: *mut c_void, due: *const i64, period: u32, window: u32);
    pub(crate) fn WaitForThreadpoolTimerCallbacks(timer: *mut c_void, cancel_pending: Bool);
    pub(crate) fn CloseThreadpoolTimer(timer: *mut c_void);

    pub(crate) safe fn GetLastError() -> u32;
}

#[link(name = "ntdll")]
unsafe extern "system" {
    /// The Windows error that an `NTSTATUS`, as an operation's `OVERLAPPED`
    /// holds, stands for.
    pub(crate) safe fn RtlNtStatusToDosError(status: i32) -> u32;
}

type Proc = unsafe extern "system" fn() -> isize;

fn ntdll_export(name: &CStr) -> Option<Proc> {
    // SAFETY: the library name is NUL-terminated.
    let module = unsafe { GetModuleHandleA(c"ntdll.dll".as_ptr()) };
    if module.is_null() {
        return None;
    }
    // SAFETY: ntdll remains loaded and the name is valid for the lookup.
    unsafe { GetProcAddress(module, name.as_ptr()) }
}

/// Detects Wine without using its reported Windows version. Some Wine
/// Winsock extensions are advertised before they faithfully implement
/// Winsock semantics, so their presence alone does not establish support.
pub(crate) fn is_wine() -> bool {
    static WINE: OnceLock<bool> = OnceLock::new();
    *WINE.get_or_init(|| ntdll_export(c"wine_get_version").is_some())
}

type CreatePacket =
    unsafe extern "system" fn(packet: *mut Handle, access: u32, attributes: *const c_void) -> i32;
type AssociatePacket = unsafe extern "system" fn(
    packet: Handle,
    port: Handle,
    target: Handle,
    key: *mut c_void,
    overlapped: *mut c_void,
    status: i32,
    information: usize,
    signaled: *mut u8,
) -> i32;
type CancelPacket = unsafe extern "system" fn(packet: Handle, remove_signaled: u8) -> i32;

/// The three operations on a wait completion packet. A packet is only made
/// where it can also be armed and cancelled. Each returns an `NTSTATUS`.
pub(crate) struct WaitPacketApi {
    /// Creates a packet with the given access and attributes.
    pub(crate) create: CreatePacket,
    /// Posts the packet to the port once the target is signaled. The last
    /// argument records whether the target was already signaled.
    pub(crate) associate: AssociatePacket,
    /// Cancels the wait, also removing a queued packet if requested.
    pub(crate) cancel: CancelPacket,
}

impl WaitPacketApi {
    pub(crate) fn get() -> Option<&'static Self> {
        static API: OnceLock<Option<WaitPacketApi>> = OnceLock::new();
        API.get_or_init(Self::load).as_ref()
    }

    fn load() -> Option<Self> {
        let create = ntdll_export(c"NtCreateWaitCompletionPacket")?;
        let associate = ntdll_export(c"NtAssociateWaitCompletionPacket")?;
        let cancel = ntdll_export(c"NtCancelWaitCompletionPacket")?;
        Some(Self {
            // SAFETY: CreatePacket is the ABI of NtCreateWaitCompletionPacket.
            create: unsafe { std::mem::transmute::<Proc, CreatePacket>(create) },
            // SAFETY: AssociatePacket is the ABI of NtAssociateWaitCompletionPacket.
            associate: unsafe { std::mem::transmute::<Proc, AssociatePacket>(associate) },
            // SAFETY: CancelPacket is the ABI of NtCancelWaitCompletionPacket.
            cancel: unsafe { std::mem::transmute::<Proc, CancelPacket>(cancel) },
        })
    }
}

// By name from the library itself, as the SDK's import library need not
// have what its headers do not declare.
#[cfg_attr(
    target_arch = "x86",
    link(name = "ntdll", kind = "raw-dylib", import_name_type = "undecorated")
)]
#[cfg_attr(not(target_arch = "x86"), link(name = "ntdll", kind = "raw-dylib"))]
unsafe extern "system" {
    /// Opens the file, the device or the driver's object that `attributes`
    /// names, and writes its handle to `file` and the outcome to `status`.
    /// An `NTSTATUS`: negative on failure.
    pub(crate) fn NtCreateFile(
        file: *mut Handle,
        access: u32,
        attributes: *const ObjectAttributes,
        status: *mut IoStatusBlock,
        allocation_size: *const i64,
        file_attributes: u32,
        share_access: u32,
        create_disposition: u32,
        create_options: u32,
        extended_attributes: *const c_void,
        extended_attributes_len: u32,
    ) -> i32;

    /// Queries an object manager handle, including its kernel object type.
    pub(crate) fn NtQueryObject(
        object: Handle,
        class: u32,
        output: *mut c_void,
        len: u32,
        returned: *mut u32,
    ) -> i32;

    /// Starts the control operation `code` on `file`, with `input` and
    /// `output`, which it uses until the operation completes, as it writes
    /// the outcome to `status`. With no event and no routine, a file
    /// associated with a port has the completion go there, carrying
    /// `context`. An `NTSTATUS`: `STATUS_PENDING` if it completes later;
    /// one that is no error if it completed at once, its completion still
    /// going to the port; an error if it failed at once, when nothing goes
    /// there.
    pub(crate) fn NtDeviceIoControlFile(
        file: Handle,
        event: Handle,
        routine: *const c_void,
        context: *mut c_void,
        status: *mut IoStatusBlock,
        code: u32,
        input: *const c_void,
        input_len: u32,
        output: *mut c_void,
        output_len: u32,
    ) -> i32;

    /// Writes what the query `class` asks of `file` to `info`, which has
    /// room for `len` bytes, and the outcome to `status`. An `NTSTATUS`:
    /// negative on failure.
    pub(crate) fn NtQueryInformationFile(
        file: Handle,
        status: *mut IoStatusBlock,
        info: *mut c_void,
        len: u32,
        class: u32,
    ) -> i32;

    pub(crate) fn NtQueryVolumeInformationFile(
        file: Handle,
        status: *mut IoStatusBlock,
        info: *mut c_void,
        len: u32,
        class: u32,
    ) -> i32;

    /// Sets what the class `class` names of `file` to `info`, `len`
    /// bytes of it, and writes the outcome to `status`. An `NTSTATUS`:
    /// negative on failure.
    pub(crate) fn NtSetInformationFile(
        file: Handle,
        status: *mut IoStatusBlock,
        info: *const c_void,
        len: u32,
        class: u32,
    ) -> i32;
}

#[link(name = "ws2_32")]
unsafe extern "system" {
    /// Starts Winsock for the process, at `version`, and describes it in
    /// `data`, a `WSADATA`. Returns zero, or the error.
    pub(crate) fn WSAStartup(version: u16, data: *mut c_void) -> i32;

    /// Makes a socket, or returns `INVALID_SOCKET`.
    pub(crate) fn WSASocketW(
        family: i32,
        kind: i32,
        protocol: i32,
        protocol_info: *const c_void,
        group: u32,
        flags: u32,
    ) -> Socket;

    /// Binds `socket` to the address `name`. Zero on success.
    pub(crate) fn bind(socket: Socket, name: *const u8, name_len: i32) -> i32;

    /// Makes `socket`, which is bound, listen for connections, of which the
    /// system queues up to `backlog` until they are accepted. Zero on
    /// success.
    pub(crate) fn listen(socket: Socket, backlog: i32) -> i32;

    /// Connects `socket` to the address `name`. Zero on success; on a
    /// nonblocking socket, `SOCKET_ERROR` with `WSAEWOULDBLOCK` if the
    /// connection is being made, which makes the socket writable once it
    /// is, or has failed, as `SO_ERROR` then says.
    pub(crate) fn connect(socket: Socket, name: *const u8, name_len: i32) -> i32;

    /// Controls `socket` as `command` says, with the `u_long` at
    /// `argument`: here, makes it nonblocking or blocking again. Zero on
    /// success.
    pub(crate) fn ioctlsocket(socket: Socket, command: i32, argument: *mut u32) -> i32;

    /// Polls the `count` sockets of `sockets` for the events each asks
    /// for, waiting up to `timeout` milliseconds for one to have some, and
    /// writes those each has: how many have some, or `SOCKET_ERROR`.
    pub(crate) fn WSAPoll(sockets: *mut WsaPollFd, count: u32, timeout: i32) -> i32;

    /// Sets an option of `socket`. Zero on success.
    pub(crate) fn setsockopt(
        socket: Socket,
        level: i32,
        name: i32,
        value: *const u8,
        value_len: i32,
    ) -> i32;

    /// Reads an option of `socket` into `value`, which has room for
    /// `value_len` bytes, and sets `value_len` to how many it wrote. Zero
    /// on success.
    pub(crate) fn getsockopt(
        socket: Socket,
        level: i32,
        name: i32,
        value: *mut u8,
        value_len: *mut i32,
    ) -> i32;

    /// Controls `socket`: here, asks its provider for a function. Zero on
    /// success.
    pub(crate) fn WSAIoctl(
        socket: Socket,
        code: u32,
        input: *const c_void,
        input_len: u32,
        output: *mut c_void,
        output_len: u32,
        returned: *mut u32,
        overlapped: *mut Overlapped,
        completion: *const c_void,
    ) -> i32;

    /// Starts a receive on `socket` into `buffers`, which it copies before
    /// it returns. Zero if it completed at once, or `SOCKET_ERROR` with
    /// `WSA_IO_PENDING` if it completes later; either way its completion
    /// goes to the socket's port.
    pub(crate) fn WSARecv(
        socket: Socket,
        buffers: *mut WsaBuf,
        count: u32,
        received: *mut u32,
        flags: *mut u32,
        overlapped: *mut Overlapped,
        completion: *const c_void,
    ) -> i32;

    /// Starts a send of `buffers` on `socket`, as `WSARecv` starts a
    /// receive.
    pub(crate) fn WSASend(
        socket: Socket,
        buffers: *const WsaBuf,
        count: u32,
        sent: *mut u32,
        flags: u32,
        overlapped: *mut Overlapped,
        completion: *const c_void,
    ) -> i32;

    /// Starts a send of `buffers` on `socket` to the address `to`, as
    /// `WSASend` starts one to the socket's peer.
    pub(crate) fn WSASendTo(
        socket: Socket,
        buffers: *const WsaBuf,
        count: u32,
        sent: *mut u32,
        flags: u32,
        to: *const u8,
        to_len: i32,
        overlapped: *mut Overlapped,
        completion: *const c_void,
    ) -> i32;

    /// Starts a receive on `socket` into `buffers`, as `WSARecv` does, and
    /// writes the sender's address to `from` and its length to `from_len`,
    /// both of which it uses until the operation completes.
    pub(crate) fn WSARecvFrom(
        socket: Socket,
        buffers: *mut WsaBuf,
        count: u32,
        received: *mut u32,
        flags: *mut u32,
        from: *mut u8,
        from_len: *mut i32,
        overlapped: *mut Overlapped,
        completion: *const c_void,
    ) -> i32;

    /// The outcome of the operation on `socket` that `overlapped` names:
    /// true and how many bytes it transferred, or false, with its error as
    /// the thread's last Winsock error.
    pub(crate) fn WSAGetOverlappedResult(
        socket: Socket,
        overlapped: *const Overlapped,
        transferred: *mut u32,
        wait: Bool,
        flags: *mut u32,
    ) -> Bool;

    /// The calling thread's last Winsock error.
    pub(crate) safe fn WSAGetLastError() -> i32;
}
