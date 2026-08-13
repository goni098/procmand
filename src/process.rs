use std::path::PathBuf;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, RwLock, watch};

use crate::logs::DiskLog;
use crate::{BotKind, OwnerId, ProcessId, ProcessInfo, ProcessSpec, ProcessStatus};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ProcessFilter {
    pub owner_id: Option<OwnerId>,
    pub bot_kind: Option<BotKind>,
    pub status: Option<ProcessStatus>,
}

impl ProcessFilter {
    pub(crate) fn matches(&self, process: &ProcessInfo) -> bool {
        self.owner_id.is_none_or(|owner| owner == process.owner_id)
            && self
                .bot_kind
                .as_ref()
                .is_none_or(|kind| kind == &process.bot_kind)
            && self.status.is_none_or(|status| status == process.status)
    }
}

pub(crate) struct ProcessRecord {
    /// Mutable: `set_args` rewrites the args an inactive process starts with,
    /// so a definition can be edited between a stop and the next start without
    /// losing the id, the log file, or the exit history. Every write is taken
    /// under `operation`, which a start already holds, so a launch never reads
    /// a half-edited spec.
    pub spec: RwLock<ProcessSpec>,
    pub operation: Mutex<()>,
    pub runtime: RwLock<Runtime>,
    pub logs: Arc<Mutex<DiskLog>>,
    pub log_path: PathBuf,
    pub state_tx: watch::Sender<ProcessInfo>,
}

pub(crate) struct Runtime {
    pub info: ProcessInfo,
    pub generation: u64,
    pub removed: bool,
}

impl ProcessRecord {
    pub fn new(id: ProcessId, spec: ProcessSpec, log_path: PathBuf) -> Arc<Self> {
        let info = ProcessInfo {
            id,
            name: spec.name.clone(),
            owner_id: spec.owner_id,
            bot_kind: spec.bot_kind.clone(),
            chain_id: spec.chain_id,
            pid: None,
            status: ProcessStatus::Stopped,
            started_at: None,
            exited_at: None,
            last_exit: None,
            spawn_at: spec.spawn_at,
        };
        let (state_tx, _) = watch::channel(info.clone());
        Arc::new(Self {
            spec: RwLock::new(spec),
            operation: Mutex::new(()),
            runtime: RwLock::new(Runtime {
                info,
                generation: 0,
                removed: false,
            }),
            logs: Arc::new(Mutex::new(DiskLog::new(log_path.clone()))),
            log_path,
            state_tx,
        })
    }

    pub async fn snapshot(&self) -> ProcessInfo {
        self.runtime.read().await.info.clone()
    }

    pub fn publish_state(&self, info: ProcessInfo) {
        self.state_tx.send_replace(info);
    }
}
