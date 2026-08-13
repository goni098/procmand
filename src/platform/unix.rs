use std::io;
use std::path::Path;

use nix::errno::Errno;
use nix::sys::signal::{Signal, killpg};
use nix::unistd::Pid;
use tokio::process::Command;

pub(crate) fn configure(command: &mut Command) {
    command.process_group(0);
}

/// Create `path` (and any missing parents) readable by the owner only:
/// whoever can reach the socket can spawn arbitrary executables, and the log
/// files next to it carry process output. Directories that already exist keep
/// their permissions, so a shared parent like `/tmp` is never touched.
pub(crate) fn create_private_dir(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)
}

pub(crate) fn signal_group(pid: u32) -> io::Result<()> {
    send(pid, Signal::SIGTERM)
}

pub(crate) fn kill_group(pid: u32) -> io::Result<()> {
    send(pid, Signal::SIGKILL)
}

/// Whether any member of the process group is still alive. POSIX keeps a pid
/// reserved while it names a live process group, so a `true` result cannot be
/// a recycled pid.
pub(crate) fn group_alive(pid: u32) -> bool {
    let Ok(pid) = i32::try_from(pid).map(Pid::from_raw) else {
        return false;
    };
    !matches!(killpg(pid, None), Err(Errno::ESRCH))
}

fn send(pid: u32, signal: Signal) -> io::Result<()> {
    let pid = i32::try_from(pid)
        .map(Pid::from_raw)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "pid exceeds i32"))?;
    match killpg(pid, signal) {
        Ok(()) | Err(Errno::ESRCH) => Ok(()),
        Err(err) => Err(io::Error::from_raw_os_error(err as i32)),
    }
}
