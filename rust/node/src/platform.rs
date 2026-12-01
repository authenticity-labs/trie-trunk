//! OS-specific file identity, disk allocation, and local socket operations.
use std::{
    fs::{File, Metadata, OpenOptions},
    io,
    path::Path,
};

#[cfg(unix)]
pub use std::os::unix::net::{UnixListener, UnixStream};
#[cfg(windows)]
pub use uds_windows::{UnixListener, UnixStream};

pub(crate) fn private_options() -> OpenOptions {
    #[allow(unused_mut)]
    let mut options = OpenOptions::new();
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options
}

#[cfg(unix)]
pub(crate) fn identity_at(_path: &Path, meta: &Metadata) -> io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    Ok((meta.dev() as u64, meta.ino()))
}
#[cfg(windows)]
pub(crate) fn identity_at(path: &Path, _meta: &Metadata) -> io::Result<(u64, u64)> {
    use windows_sys::Win32::Storage::FileSystem::FILE_READ_ATTRIBUTES;
    identity(&open_entry(path, FILE_READ_ATTRIBUTES)?)
}

pub(crate) fn identity(file: &File) -> io::Result<(u64, u64)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let meta = file.metadata()?;
        Ok((meta.dev() as u64, meta.ino()))
    }
    #[cfg(windows)]
    {
        let info = winapi_util::file::information(file)?;
        Ok((info.volume_serial_number(), info.file_index()))
    }
}

pub(crate) fn allocated(_path: &Path, _meta: &Metadata) -> io::Result<u64> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(_meta.blocks() * 512)
    }
    #[cfg(windows)]
    {
        fs4::fs_std::FileExt::allocated_size(&File::open(_path)?)
    }
}

#[cfg(unix)]
pub(crate) fn protect_socket(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
}
#[cfg(windows)]
pub(crate) fn protect_socket(path: &Path) -> io::Result<()> {
    protect_entry(path, "D:P(A;;GA;;;OW)(A;;GA;;;SY)")
}

#[cfg(windows)]
pub(crate) fn protect_directory(path: &Path) -> io::Result<()> {
    // Object and container inheritance makes the database private to its owner.
    protect_entry(path, "D:P(A;OICI;GA;;;OW)(A;OICI;GA;;;SY)")
}

#[cfg(windows)]
fn protect_entry(path: &Path, descriptor_text: &str) -> io::Result<()> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::WRITE_DAC;
    use windows_sys::Win32::{
        Foundation::LocalFree,
        Security::{
            Authorization::ConvertStringSecurityDescriptorToSecurityDescriptorW,
            DACL_SECURITY_INFORMATION, PROTECTED_DACL_SECURITY_INFORMATION,
            SetKernelObjectSecurity,
        },
    };
    let file = open_entry(path, WRITE_DAC)?;
    // A protected DACL grants access to the file owner and SYSTEM only.
    let sddl: Vec<u16> = descriptor_text.encode_utf16().chain(Some(0)).collect();
    let mut descriptor = std::ptr::null_mut();
    unsafe {
        if ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            1,
            &mut descriptor,
            std::ptr::null_mut(),
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        let ok = SetKernelObjectSecurity(
            file.as_raw_handle(),
            DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
            descriptor,
        );
        let result = if ok == 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        };
        LocalFree(descriptor);
        result
    }
}

#[cfg(windows)]
fn open_entry(path: &Path, access: u32) -> io::Result<File> {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
    };
    OpenOptions::new()
        .access_mode(access)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)
}

#[cfg(windows)]
pub(crate) struct HttpSocket(pub uds_compat::UnixListener);

#[cfg(windows)]
impl axum::serve::Listener for HttpSocket {
    type Io = uds_compat::UnixStream;
    type Addr = uds_compat::SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            match self.0.accept().await {
                Ok(connection) => return connection,
                Err(error) => {
                    eprintln!("Local socket accept failed: {error}");
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                }
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.0.local_addr()
    }
}

/// Serialize leaf publication and label edits. Windows locks byte ranges in
/// regular files, so writers there share a lock file beside the leaf table.
pub(crate) fn lock_leaf_directory(path: &Path) -> io::Result<File> {
    #[cfg(unix)]
    let file = File::open(path)?;
    #[cfg(windows)]
    let file = private_options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.join(".leaf.lock"))?;
    file.lock()?;
    Ok(file)
}

/// OS randomness as a byte stream so importers can buffer ID suffixes across rows.
pub(crate) struct Entropy;
impl io::Read for Entropy {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        getrandom::fill(bytes).map_err(io::Error::other)?;
        Ok(bytes.len())
    }
}
