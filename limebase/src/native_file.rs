//! Clone or copy encrypted database files into private destinations.
use std::{fs::File, io, path::Path};

#[cfg(feature = "cluster")]
pub(crate) fn create_private(path: &Path) -> io::Result<File> {
    let mut options = File::options();
    options.read(true).write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)
}

/// Copy when cloning is unavailable. Return a writable file positioned at the start.
#[cfg(feature = "cluster")]
pub(crate) fn clone_or_copy(mut source: File, destination: &Path) -> io::Result<File> {
    use std::io::Seek;

    if clone_open(&source, destination)? {
        return File::options().read(true).write(true).open(destination);
    }
    let mut output = create_private(destination)?;
    io::copy(&mut source, &mut output)?;
    output.rewind()?;
    Ok(output)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn unsupported(error: &io::Error) -> bool {
    #[cfg(target_os = "macos")]
    if error.raw_os_error() == Some(libc::ENOTSUP) {
        // Darwin gives ENOTSUP and EOPNOTSUPP different numeric values.
        return true;
    }
    matches!(
        error.raw_os_error(),
        Some(libc::EOPNOTSUPP | libc::ENOTTY | libc::EXDEV | libc::ENOSYS | libc::EINVAL)
    )
}

/// An unsupported filesystem leaves the destination absent. Never copy file
/// contents as a fallback and never overwrite an existing destination.
#[cfg(target_os = "macos")]
pub(crate) fn clone_open(source: &File, destination: &Path) -> io::Result<bool> {
    use std::{
        ffi::CString,
        os::fd::AsRawFd,
        os::unix::{ffi::OsStrExt, fs::PermissionsExt},
    };
    let name = CString::new(destination.as_os_str().as_bytes())?;
    // SAFETY: the source descriptor and terminated destination outlive the syscall.
    if unsafe { libc::fclonefileat(source.as_raw_fd(), libc::AT_FDCWD, name.as_ptr(), 0) } == 0 {
        // APFS copies the old mode too. The private clone must remain writable
        // when the verified checkpoint came from a read-only backup.
        if let Err(err) =
            std::fs::set_permissions(destination, std::fs::Permissions::from_mode(0o600))
        {
            std::fs::remove_file(destination)?;
            return Err(err);
        }
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    if unsupported(&error) {
        Ok(false)
    } else {
        Err(error)
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn clone_open(source: &File, destination: &Path) -> io::Result<bool> {
    use std::os::{fd::AsRawFd, unix::fs::OpenOptionsExt};
    let target = File::options()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(destination)?;
    // SAFETY: FICLONE takes an open source descriptor and a writable destination.
    if unsafe { libc::ioctl(target.as_raw_fd(), libc::FICLONE, source.as_raw_fd()) } == 0 {
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    drop(target);
    std::fs::remove_file(destination)?;
    if unsupported(&error) {
        Ok(false)
    } else {
        Err(error)
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(crate) fn clone_open(_source: &File, _destination: &Path) -> io::Result<bool> {
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn unsupported_clone_falls_back_but_storage_errors_propagate() {
        for code in [libc::ENOTSUP, libc::EOPNOTSUPP, libc::EXDEV] {
            assert!(unsupported(&io::Error::from_raw_os_error(code)));
        }
        for code in [libc::ENOSPC, libc::EIO, libc::EEXIST] {
            assert!(!unsupported(&io::Error::from_raw_os_error(code)));
        }
    }

    #[test]
    fn clone_is_independent_and_never_clobbers() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let original = dir.path().join("checkpoint");
        let working = dir.path().join("working");
        std::fs::write(&original, b"encrypted image")?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&original, std::fs::Permissions::from_mode(0o400))?;
        }
        let file = File::open(&original)?;
        if !clone_open(&file, &working)? {
            assert!(!working.exists());
            return Ok(());
        }
        assert_eq!(std::fs::read(&working)?, b"encrypted image");
        let mut private = File::options().write(true).open(&working)?;
        private.set_len(0)?;
        private.write_all(b"changed")?;
        assert_eq!(
            clone_open(&file, &working).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(std::fs::read(working)?, b"changed");
        assert_eq!(std::fs::read(original)?, b"encrypted image");
        Ok(())
    }
}
