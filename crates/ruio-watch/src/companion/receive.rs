use std::ffi::OsStr;
use std::fs;
use std::io;
use std::path::Path;

use ruio_sync::mpsc::TrySendError;

use super::{Delivery, Input};

/// Which WatchConnectivity transport a report relates to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Transport {
    /// Replaceable application context.
    Context = 0,
    /// Ordered background user-info transfers.
    UserInfo = 1,
    /// Background file transfers.
    File = 2,
    /// Immediate one-way messages.
    Message = 3,
}

/// Why an incoming item could not be accepted by the local inbox.
#[derive(Debug)]
pub enum ReceiveError {
    /// The bounded delivery queue was full.
    Full,
    /// The corresponding inbox receiver was gone.
    Closed,
    /// The counterpart did not send data in the bridge's wire format.
    InvalidPayload,
    /// The temporary file could not be moved into the receive directory.
    File(io::Error),
}

impl<T> From<TrySendError<T>> for ReceiveError {
    fn from(error: TrySendError<T>) -> Self {
        match error {
            TrySendError::Full(_) => Self::Full,
            TrySendError::Closed(_) => Self::Closed,
        }
    }
}

pub(super) fn data(
    input: &Input,
    kind: Transport,
    payload: Option<&[u8]>,
) -> Result<(), ReceiveError> {
    let payload = payload.ok_or(ReceiveError::InvalidPayload)?;
    let delivery = match kind {
        Transport::Context => {
            return input
                .context
                .send(Some(payload.to_vec()))
                .map_err(|_| ReceiveError::Closed);
        }
        Transport::UserInfo => Delivery::UserInfo,
        Transport::Message => Delivery::Message,
        Transport::File => return Err(ReceiveError::InvalidPayload),
    };
    input
        .deliveries
        .try_reserve()?
        .send(delivery(payload.to_vec()));
    Ok(())
}

pub(super) fn file(
    input: &Input,
    temporary: &Path,
    destination: &Path,
    id: &OsStr,
    metadata: Option<&[u8]>,
) -> Result<(), ReceiveError> {
    let permit = input.deliveries.try_reserve()?;

    // The native delegate supplies a UUID as a single path component. Reserve
    // the directory first so rename cannot overwrite a previous delivery.
    let directory = destination.join(id);
    fs::create_dir(&directory).map_err(ReceiveError::File)?;
    let path = directory.join("file");
    if let Err(error) = fs::rename(temporary, &path) {
        let _ = fs::remove_dir(&directory);
        return Err(ReceiveError::File(error));
    }

    // After the move the file belongs to the app, even if it drops its
    // receiver before observing the delivery.
    permit.send(Delivery::File {
        path,
        metadata: metadata.map(<[u8]>::to_vec),
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU16;

    use super::*;
    use crate::companion::channel;

    #[test]
    fn context_replaces_while_discrete_deliveries_queue_in_order() {
        let (input, mut inbox) = channel(NonZeroU16::new(2).unwrap());
        data(&input, Transport::Context, Some(b"old")).unwrap();
        data(&input, Transport::UserInfo, Some(b"first")).unwrap();
        data(&input, Transport::Message, Some(b"")).unwrap();
        assert!(matches!(
            data(&input, Transport::File, None),
            Err(ReceiveError::InvalidPayload)
        ));
        assert!(matches!(
            data(&input, Transport::Message, Some(b"full")),
            Err(ReceiveError::Full)
        ));
        data(&input, Transport::Context, Some(b"new")).unwrap();
        assert_eq!(inbox.context.borrow().as_deref(), Some(b"new".as_slice()));
        assert_eq!(
            inbox.deliveries.try_recv().unwrap(),
            Delivery::UserInfo(b"first".to_vec())
        );
        assert_eq!(
            inbox.deliveries.try_recv().unwrap(),
            Delivery::Message(Vec::new())
        );
    }

    #[test]
    fn file_is_moved_only_with_room_and_a_new_destination() -> io::Result<()> {
        let root = std::env::temp_dir().join(format!("ruio-watch-file-{}", std::process::id()));
        fs::create_dir(&root)?;
        struct Cleanup<'a>(&'a Path);
        impl Drop for Cleanup<'_> {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(self.0);
            }
        }
        let _cleanup = Cleanup(&root);
        let temporary = root.join("temporary");
        let id = OsStr::new("test-id");
        let destination = root.join(id).join("file");
        fs::write(&temporary, b"first")?;
        let (input, mut inbox) = channel(NonZeroU16::MIN);

        file(&input, &temporary, &root, id, Some(b"metadata")).unwrap();
        assert!(!temporary.exists());
        fs::write(&temporary, b"second")?;
        assert!(matches!(
            file(&input, &temporary, &root, OsStr::new("other"), None),
            Err(ReceiveError::Full)
        ));
        assert_eq!(
            inbox.deliveries.try_recv().unwrap(),
            Delivery::File {
                path: destination.clone(),
                metadata: Some(b"metadata".to_vec()),
            }
        );
        assert!(matches!(
            file(&input, &temporary, &root, id, None),
            Err(ReceiveError::File(e)) if e.kind() == io::ErrorKind::AlreadyExists
        ));
        let missing_id = OsStr::new("missing");
        assert!(matches!(
            file(&input, &root.join("missing-source"), &root, missing_id, None),
            Err(ReceiveError::File(e)) if e.kind() == io::ErrorKind::NotFound
        ));
        assert!(!root.join(missing_id).exists());
        file(&input, &temporary, &root, missing_id, None).unwrap();
        assert_eq!(fs::read(destination)?, b"first");
        drop(inbox);
        fs::write(&temporary, b"third")?;
        assert!(matches!(
            file(&input, &temporary, &root, OsStr::new("other"), None),
            Err(ReceiveError::Closed)
        ));
        assert_eq!(fs::read(temporary)?, b"third");
        Ok(())
    }
}
