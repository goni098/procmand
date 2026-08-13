#[cfg(unix)]
mod unix;

#[cfg(unix)]
pub(crate) use unix::{configure, create_private_dir, group_alive, kill_group, signal_group};

#[cfg(not(unix))]
compile_error!("procmand currently supports Unix platforms only");
