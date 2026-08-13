//! A client for the isolated `procmand` process manager daemon.
//!
//! Applications connect to an already-running daemon; only the separate
//! `procmand d` CLI command launches it. Every workload is an OS process,
//! optionally tagged with free-form labels and optionally launched through an
//! interpreter (`python3`, `node`, ...) so scripts run without an exec bit.
//! There is no automatic restart mechanism.

mod args;
mod client;
mod daemon;
mod error;
mod event;
mod logs;
mod manager;
mod output;
mod platform;
mod process;
mod protocol;
mod spec;
mod state;

pub use args::{options, options_map};
pub use client::{ClientOptions, ProcessManager};
pub use daemon::{DaemonOptions, run_daemon};
pub use error::{Error, Result};
pub use event::{OutputStream, ProcessEvent};
pub use process::ProcessFilter;
pub use spec::ProcessSpec;
pub use state::{ExitInfo, PROCESS_ID_ENV, ProcessId, ProcessInfo, ProcessStatus};
