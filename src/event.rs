use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::{BotKind, ExitInfo, OwnerId, ProcessId, ProcessInfo};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OutputStream {
    Stdout,
    Stderr,
}

impl AsRef<str> for OutputStream {
    fn as_ref(&self) -> &str {
        match self {
            Self::Stdout => "stdout",
            Self::Stderr => "stderr",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProcessEvent {
    StatusChanged {
        process: ProcessInfo,
    },
    Output {
        id: ProcessId,
        owner_id: OwnerId,
        bot_kind: BotKind,
        stream: OutputStream,
        line: String,
        at: DateTime<Utc>,
    },
    Exited {
        process: ProcessInfo,
        exit: ExitInfo,
    },
    /// The subscriber fell behind and `missed` events were dropped. Emitted
    /// on daemon subscriptions instead of silently skipping the gap.
    Lagged {
        missed: u64,
    },
}

impl ProcessEvent {
    pub fn process_id(&self) -> Option<ProcessId> {
        match self {
            Self::StatusChanged { process } | Self::Exited { process, .. } => Some(process.id),
            Self::Output { id, .. } => Some(*id),
            Self::Lagged { .. } => None,
        }
    }
}
