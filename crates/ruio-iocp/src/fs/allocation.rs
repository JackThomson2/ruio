//! Storage reservation on an already-open Windows file.

use std::fs::File;
use std::io::{self, ErrorKind};
use std::os::windows::fs::MetadataExt;
use std::os::windows::io::AsRawHandle;
use std::ptr;

use crate::handle::query_file;
use crate::sys;

// These storage modes do not describe a dense, locally backed data stream.
const NON_DENSE: u32 = sys::FILE_ATTRIBUTE_SPARSE_FILE
    | sys::FILE_ATTRIBUTE_COMPRESSED
    | sys::FILE_ATTRIBUTE_REPARSE_POINT
    | sys::FILE_ATTRIBUTE_OFFLINE
    | sys::FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS;

/// Reserves space through the end of `[offset, offset + len)` on an
/// ordinary writable local disk file. Existing bytes and the cursor are left
/// alone. Windows reserves at the end of a stream, not at an arbitrary
/// offset, so growth also backs the gap between the old EOF and `offset`.
///
/// This is a blocking call. Serialize it with changes to the file's size,
/// allocation or attributes through any handle. On success the filesystem
/// reports backing for the range, not a guarantee against future
/// copy-on-write or quota failures. An error after reservation can leave
/// space reserved, and an error after extending EOF can leave it extended.
///
/// # Errors
///
/// Zero length gives `InvalidInput`; an end past the signed file-offset
/// limit gives `FileTooLarge`. Requires `FILE_WRITE_DATA`, even within EOF.
/// Remote, sparse, compressed, reparse and offline files, and filesystems
/// that cannot establish the reservation, give `Unsupported`.
pub fn allocate(file: &File, offset: u64, len: u64) -> io::Result<()> {
    if len == 0 {
        return Err(ErrorKind::InvalidInput.into());
    }
    let end = offset
        .checked_add(len)
        .and_then(|end| i64::try_from(end).ok())
        .ok_or(ErrorKind::FileTooLarge)?;
    require_local_disk(file)?;
    let info = standard_info(file)?;
    if info.directory != 0 {
        return Err(ErrorKind::Unsupported.into());
    }
    if query_file(file.as_raw_handle(), sys::FILE_ACCESS_INFORMATION)? & sys::FILE_WRITE_DATA == 0 {
        return Err(ErrorKind::PermissionDenied.into());
    }
    // Only for ordinary streams is the allocation a prefix starting at
    // zero. A total allocation size says nothing about a hole's location.
    let attributes = file.metadata()?.file_attributes();
    if attributes & NON_DENSE != 0 || info.allocation_size < info.end_of_file {
        return Err(io::Error::new(
            ErrorKind::Unsupported,
            "file does not report dense storage",
        ));
    }
    if end <= info.end_of_file {
        return Ok(());
    }
    if end > info.allocation_size {
        reserve(file, end)?;
        // A provider can acknowledge the setter without reserving space.
        // Do not expose the tail unless the reservation actually appeared.
        let reserved = standard_info(file)?;
        if reserved.end_of_file != info.end_of_file || reserved.allocation_size < end {
            return Err(io::Error::new(
                ErrorKind::Unsupported,
                "filesystem did not reserve the requested space",
            ));
        }
    }
    // File::set_len sets FileEndOfFileInfo without moving the file pointer.
    file.set_len(end as u64)?;
    let after = standard_info(file)?;
    if after.end_of_file != end || after.allocation_size < end.max(info.allocation_size) {
        return Err(io::Error::new(
            ErrorKind::Unsupported,
            "filesystem did not report the requested allocation",
        ));
    }
    Ok(())
}

fn require_local_disk(file: &File) -> io::Result<()> {
    // GetFileType also reports FILE_TYPE_DISK for network shares. A
    // redirector's total allocated bytes need not describe a dense prefix.
    let mut info = sys::FsDeviceInfo::default();
    let mut status = sys::IoStatusBlock {
        status: 0,
        information: 0,
    };
    // SAFETY: FileFsDeviceInformation is a synchronous volume query. The
    // handle, status block and fixed-size output live through the call.
    let rc = unsafe {
        sys::NtQueryVolumeInformationFile(
            file.as_raw_handle(),
            &mut status,
            ptr::from_mut(&mut info).cast(),
            size_of::<sys::FsDeviceInfo>() as u32,
            sys::FILE_FS_DEVICE_INFORMATION,
        )
    };
    if rc != sys::STATUS_SUCCESS {
        return Err(unsupported_info(io::Error::from_raw_os_error(
            sys::RtlNtStatusToDosError(rc) as i32,
        )));
    }
    if !matches!(
        info.device_type,
        sys::FILE_DEVICE_DISK | sys::FILE_DEVICE_DISK_FILE_SYSTEM
    ) || info.characteristics & sys::FILE_REMOTE_DEVICE != 0
    {
        return Err(ErrorKind::Unsupported.into());
    }
    Ok(())
}

fn standard_info(file: &File) -> io::Result<sys::FileStandardInfo> {
    let mut info = sys::FileStandardInfo::default();
    // SAFETY: the handle is live and the output has the FILE_STANDARD_INFO
    // layout. This Win32 call fills it before returning on success.
    let ok = unsafe {
        sys::GetFileInformationByHandleEx(
            file.as_raw_handle(),
            sys::FILE_STANDARD_INFO,
            ptr::from_mut(&mut info).cast(),
            size_of_val(&info) as u32,
        )
    };
    if ok == 0 {
        return Err(unsupported_info(io::Error::last_os_error()));
    }
    if info.end_of_file < 0 || info.allocation_size < 0 {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(info)
}

fn reserve(file: &File, end: i64) -> io::Result<()> {
    // SAFETY: FILE_ALLOCATION_INFO is a single signed LARGE_INTEGER;
    // Windows reads it during the call. The caller never supplies a
    // smaller size than the current allocation or EOF.
    let ok = unsafe {
        sys::SetFileInformationByHandle(
            file.as_raw_handle(),
            sys::FILE_ALLOCATION_INFO,
            ptr::from_ref(&end).cast(),
            size_of_val(&end) as u32,
        )
    };
    if ok == 0 {
        return Err(unsupported_info(io::Error::last_os_error()));
    }
    Ok(())
}

fn unsupported_info(err: io::Error) -> io::Error {
    match err.raw_os_error() {
        // ERROR_INVALID_FUNCTION, ERROR_NOT_SUPPORTED, ERROR_CALL_NOT_IMPLEMENTED.
        // Do not hide access, quota, space or file-size errors.
        Some(1 | 50 | 120) => io::Error::new(ErrorKind::Unsupported, err),
        _ => err,
    }
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::os::windows::fs::OpenOptionsExt;

    use super::*;

    fn temporary(test: &str) -> io::Result<File> {
        let path = std::env::temp_dir().join(format!("ruio-reserve-{}-{test}", std::process::id()));
        OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .custom_flags(0x0400_0000) // FILE_FLAG_DELETE_ON_CLOSE
            .open(path)
    }

    #[test]
    fn growth_requires_a_real_reservation_and_preserves_the_cursor() -> io::Result<()> {
        const CHUNK: i64 = 128 * 1024;
        let mut file = temporary("growth")?;
        let contents = vec![0xa5; CHUNK as usize];
        file.write_all(&contents)?;
        file.sync_all()?;
        file.seek(SeekFrom::Start(7))?;

        // Probe the allocation setter on a different file on this volume.
        // When the provider lacks it, growing EOF alone must not pass.
        let probe = temporary("probe")?;
        let supported = match reserve(&probe, 3 * CHUNK) {
            Ok(()) => {
                let info = standard_info(&probe)?;
                assert!(info.allocation_size >= 3 * CHUNK);
                assert_eq!(info.end_of_file, 0);
                // Raising EOF into a larger existing reservation must not
                // send a smaller allocation size to the filesystem.
                allocate(&probe, 0, CHUNK as u64)?;
                let grown = standard_info(&probe)?;
                assert_eq!(grown.end_of_file, CHUNK);
                assert!(grown.allocation_size >= info.allocation_size);
                true
            }
            Err(err) if err.kind() == ErrorKind::Unsupported => {
                eprintln!("testing unavailable allocation setter: {err}");
                false
            }
            Err(err) => return Err(err),
        };

        let before = standard_info(&file)?;
        allocate(&file, 2, 3)?;
        assert_eq!(
            standard_info(&file)?.allocation_size,
            before.allocation_size
        );
        let grown = allocate(&file, 2 * CHUNK as u64, CHUNK as u64);
        assert_eq!(file.stream_position()?, 7);
        let after = standard_info(&file)?;
        if supported {
            grown?;
            assert_eq!(after.end_of_file, 3 * CHUNK);
            assert!(after.allocation_size >= after.end_of_file);
        } else {
            assert_eq!(grown.unwrap_err().kind(), ErrorKind::Unsupported);
            assert_eq!(after.end_of_file, CHUNK);
            assert_eq!(after.allocation_size, before.allocation_size);
        }
        file.rewind()?;
        let mut back = Vec::new();
        file.read_to_end(&mut back)?;
        assert_eq!(&back[..contents.len()], contents);
        assert!(back[contents.len()..].iter().all(|&byte| byte == 0));
        Ok(())
    }

    fn check_marked(test: &str, code: u32, input: &[u8], attribute: u32) -> io::Result<()> {
        let file = temporary(test)?;
        let mut returned = 0;
        let data = if input.is_empty() {
            ptr::null()
        } else {
            input.as_ptr().cast()
        };
        // SAFETY: on this synchronous handle the control reads only the
        // supplied input, with no output except the returned byte count.
        let marked = unsafe {
            sys::DeviceIoControl(
                file.as_raw_handle(),
                code,
                data,
                input.len() as u32,
                ptr::null_mut(),
                0,
                &mut returned,
                ptr::null_mut(),
            )
        };
        if marked == 0 {
            let err = unsupported_info(io::Error::last_os_error());
            if err.kind() == ErrorKind::Unsupported {
                eprintln!("{test} files unavailable on the test volume: {err}");
                return Ok(());
            }
            return Err(err);
        }
        if file.metadata()?.file_attributes() & attribute == 0 {
            eprintln!("filesystem did not set the {test} attribute");
            return Ok(());
        }
        // Even when there is not yet a hole (the file is empty), the
        // allocation model is ineligible. Do not change EOF on rejection.
        assert_eq!(
            allocate(&file, 0, 4096).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(file.metadata()?.len(), 0);
        (&file).write_all(b"keep")?;
        file.set_len(256 * 1024)?;
        for end in [128 * 1024, 512 * 1024] {
            assert_eq!(
                allocate(&file, 4, end - 4).unwrap_err().kind(),
                ErrorKind::Unsupported
            );
        }
        assert_eq!(file.metadata()?.len(), 256 * 1024);
        (&file).rewind()?;
        let mut bytes = [0; 4];
        (&file).read_exact(&mut bytes)?;
        assert_eq!(&bytes, b"keep");
        Ok(())
    }

    #[test]
    fn sparse_files_cannot_be_reserved_as_dense_files() -> io::Result<()> {
        // FSCTL_SET_SPARSE with no input marks a stream sparse.
        check_marked("sparse", 0x0009_00c4, &[], sys::FILE_ATTRIBUTE_SPARSE_FILE)
    }

    #[test]
    fn compressed_files_cannot_be_reserved_as_dense_files() -> io::Result<()> {
        // FSCTL_SET_COMPRESSION, with COMPRESSION_FORMAT_DEFAULT.
        check_marked(
            "compressed",
            0x0009_c040,
            &1_u16.to_ne_bytes(),
            sys::FILE_ATTRIBUTE_COMPRESSED,
        )
    }
}
