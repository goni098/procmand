use std::io;

use crate::ProcessId;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),

    #[error("protocol error: {0}")]
    Protocol(#[from] serde_json::Error),

    #[error(
        "cannot decode the daemon's reply ({0}); the daemon listening at this \
         socket is an older procmand build than this client. Both are the same \
         binary, so upgrading the binary does not upgrade the running daemon — \
         stop it with `procmand shutdown`, then start the new one with \
         `procmand d`. That stops every managed process."
    )]
    Incompatible(serde_json::Error),

    #[error("protocol frame exceeds {0} bytes")]
    FrameTooLarge(u64),

    #[error("procmand daemon error ({code}): {message}")]
    Daemon { code: String, message: String },

    #[error("failed to start procmand daemon '{program}': {source}")]
    DaemonStart {
        program: String,
        #[source]
        source: io::Error,
    },

    #[error("a procmand daemon is already listening at {0}")]
    DaemonAlreadyRunning(String),

    #[error(
        "a daemon is listening at {0} but did not answer a ping; it may be \
         wedged — kill that process manually and retry"
    )]
    DaemonUnresponsive(String),

    #[error("unknown process: {0}")]
    NotFound(ProcessId),

    #[error("process has been removed: {0}")]
    Removed(ProcessId),

    #[error("process name must not be empty")]
    EmptyName,

    #[error("program path must not be empty")]
    EmptyProgram,

    #[error("interpreter path must not be empty")]
    EmptyInterpreter,

    #[error("label key must not be empty")]
    EmptyLabelKey,

    #[error("process {0} is active")]
    Active(ProcessId),

    #[error("failed to spawn process '{program}': {source}")]
    Spawn {
        program: String,
        #[source]
        source: io::Error,
    },

    #[error("failed to signal process {id}: {source}")]
    Signal {
        id: ProcessId,
        #[source]
        source: io::Error,
    },

    #[error("process {0} is still alive after SIGKILL; it remains in the stopping state")]
    Unkillable(ProcessId),

    #[error("process manager is shut down")]
    Shutdown,

    #[error("unexpected daemon response: {0}")]
    UnexpectedResponse(String),
}

impl Error {
    pub(crate) fn code(&self) -> &'static str {
        match self {
            Self::Io(_) => "io",
            Self::Protocol(_) => "protocol",
            Self::Incompatible(_) => "incompatible",
            Self::FrameTooLarge(_) => "frame_too_large",
            Self::Daemon { .. } => "daemon",
            Self::DaemonStart { .. } => "daemon_start",
            Self::DaemonAlreadyRunning(_) => "daemon_already_running",
            Self::DaemonUnresponsive(_) => "daemon_unresponsive",
            Self::NotFound(_) => "not_found",
            Self::Removed(_) => "removed",
            Self::EmptyName => "empty_name",
            Self::EmptyProgram => "empty_program",
            Self::EmptyInterpreter => "empty_interpreter",
            Self::EmptyLabelKey => "empty_label_key",
            Self::Active(_) => "active",
            Self::Spawn { .. } => "spawn",
            Self::Signal { .. } => "signal",
            Self::Unkillable(_) => "unkillable",
            Self::Shutdown => "shutdown",
            Self::UnexpectedResponse(_) => "unexpected_response",
        }
    }
}
