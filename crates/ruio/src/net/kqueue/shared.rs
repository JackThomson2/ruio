use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::io;
use std::net::SocketAddr;
use std::os::fd::AsFd;
use std::sync::{LazyLock, Mutex, PoisonError};

use ruio_kqueue::Registration;
use socket2::Socket;

use super::{current, inet, listening_socket};

struct Listener {
    socket: Socket,
    shares: usize,
}

// The registry owns one descriptor per address, independent of any kqueue.
// Each listener owns a registered duplicate. Dropping the final share closes
// the registry's descriptor under the same lock that serializes shared binds,
// so a racing bind can only duplicate a live socket or start a new one.
static LISTENERS: LazyLock<Mutex<HashMap<SocketAddr, Listener>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[derive(Debug)]
pub(super) struct Share(SocketAddr);

impl Drop for Share {
    fn drop(&mut self) {
        let mut listeners = LISTENERS.lock().unwrap_or_else(PoisonError::into_inner);
        if let Entry::Occupied(mut entry) = listeners.entry(self.0) {
            let listener = entry.get_mut();
            listener.shares -= 1;
            if listener.shares == 0 {
                drop(entry.remove());
            }
        }
    }
}

pub(super) fn bind(mut addr: SocketAddr) -> io::Result<(Registration, Share)> {
    let handle = current()?;
    // A flow label is not part of the local address returned by getsockname.
    if let SocketAddr::V6(addr) = &mut addr {
        addr.set_flowinfo(0);
    }
    let mut listeners = LISTENERS.lock().unwrap_or_else(PoisonError::into_inner);
    if addr.port() != 0
        && let Some(listener) = listeners.get_mut(&addr)
    {
        let registration = handle.register(listener.socket.as_fd())?;
        listener.shares += 1;
        return Ok((registration, Share(addr)));
    }

    // Do not set SO_REUSEPORT: we need one queue, and the ordinary bind
    // must conflict with any listener already using the address.
    let socket = listening_socket(&addr.into())?;
    let addr = inet(socket.local_addr()?)?;
    let Entry::Vacant(entry) = listeners.entry(addr) else {
        return Err(io::ErrorKind::AddrInUse.into());
    };
    let registration = handle.register(socket.as_fd())?;
    entry.insert(Listener { socket, shares: 1 });
    Ok((registration, Share(addr)))
}
