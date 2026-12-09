//! Working-filesystem usage.
//!
//! Ports spark's `DiskUsage` (`monitor/disk/DiskUsage.java`). The JVM asks a
//! `FileStore`; here `statvfs` reports the same total and usable figures for
//! the host's working directory.

use std::io;
use std::path::Path;

/// Filesystem usage in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DiskUsage {
    /// Bytes that are not available to unprivileged users.
    pub used: u64,
    /// Filesystem capacity.
    pub total: u64,
}

impl DiskUsage {
    /// Bytes still usable.
    pub fn available(&self) -> u64 {
        self.total.saturating_sub(self.used)
    }
}

/// Reads usage for one path with `statvfs`.
#[cfg(unix)]
pub fn statvfs(path: &Path) -> io::Result<DiskUsage> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let path = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains a nul byte"))?;
    // SAFETY: `stat` is zeroed and only written by a successful statvfs call.
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `path` is a valid nul-terminated string and `stat` is writable.
    if unsafe { libc::statvfs(path.as_ptr(), &mut stat) } != 0 {
        return Err(io::Error::last_os_error());
    }

    let fragment = stat.f_frsize as u64;
    let total = stat.f_blocks as u64 * fragment;
    let available = stat.f_bavail as u64 * fragment;
    Ok(DiskUsage {
        used: total.saturating_sub(available),
        total,
    })
}

/// `statvfs` is the Unix path; other platforms report the feature unsupported.
#[cfg(not(unix))]
pub fn statvfs(_path: &Path) -> io::Result<DiskUsage> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "statvfs is not available on this platform",
    ))
}

/// Usage for the current working directory, as spark reports it.
pub fn current() -> io::Result<DiskUsage> {
    statvfs(Path::new("."))
}

/// Caches the latest reading for the health report.
#[derive(Debug, Clone, Default)]
pub struct DiskMonitor {
    latest: Option<DiskUsage>,
}

impl DiskMonitor {
    pub fn new() -> Self {
        Self::default()
    }

    /// The most recent reading.
    pub fn latest(&self) -> Option<DiskUsage> {
        self.latest
    }

    /// Polls the working directory and stores the result.
    pub fn poll(&mut self) -> io::Result<DiskUsage> {
        let usage = current()?;
        self.latest = Some(usage);
        Ok(usage)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn used_not_greater_than_total() {
        let usage = statvfs(Path::new(".")).expect("working directory is readable");
        assert!(usage.total > 0);
        assert!(usage.used <= usage.total);
        assert_eq!(usage.used + usage.available(), usage.total);
    }

    #[test]
    fn errors_are_reported() {
        let error = statvfs(Path::new("/definitely/not/a/real/path/for/spark"))
            .expect_err("missing path must fail");
        assert_ne!(error.kind(), io::ErrorKind::Unsupported);
    }
}
