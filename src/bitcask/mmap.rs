use std::fs::File;
use std::io::{Error, Result};
use std::os::fd::AsRawFd;
use std::ptr::{self, NonNull};

/// A read-only `MAP_SHARED` mapping of the flushed prefix of `data.log`.
pub(crate) struct ReadMap {
    ptr: NonNull<u8>,
    len: usize,
}

// SAFETY: `ReadMap` only exposes immutable byte slices from a read-only mapping owned by `Bitcask`.
unsafe impl Send for ReadMap {}
unsafe impl Sync for ReadMap {}

impl ReadMap {
    pub(crate) fn map(file: &File, len: u64) -> Result<Option<Self>> {
        if len == 0 {
            return Ok(None);
        }
        let Ok(len) = usize::try_from(len) else {
            return Ok(None);
        };
        // SAFETY: `file` is a valid open descriptor, `len > 0`, and we request a read-only mapping.
        let addr = unsafe {
            libc::mmap(
                ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        if addr == libc::MAP_FAILED {
            return Err(Error::last_os_error());
        }
        let Some(ptr) = NonNull::new(addr.cast::<u8>()) else {
            // SAFETY: `addr` was returned by `mmap` with length `len`.
            unsafe {
                libc::munmap(addr, len);
            }
            return Ok(None);
        };
        Ok(Some(Self { ptr, len }))
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn len(&self) -> u64 {
        self.len as u64
    }

    #[inline]
    pub(crate) fn as_slice(&self) -> &[u8] {
        // SAFETY: `self.ptr` is valid for `self.len` bytes for the lifetime of `self`.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }
}

impl Drop for ReadMap {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` and `self.len` came from a successful `libc::mmap` call.
        unsafe {
            libc::munmap(self.ptr.as_ptr().cast(), self.len);
        }
    }
}
