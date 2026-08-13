use std::collections::HashMap;
use std::ffi::OsString;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use chrono::Utc;
use tokio::process::{Child, Command};
use tokio::sync::{RwLock, broadcast};
use tokio::task::JoinHandle;

use crate::output::OutputMeta;
use crate::process::ProcessRecord;
use crate::{
    Error, ExitInfo, OutputStream, PROCESS_ID_ENV, ProcessEvent, ProcessFilter, ProcessId,
    ProcessInfo, ProcessSpec, ProcessStatus, Result, output, platform,
};

/// How long after the child exits to keep waiting for its stdout/stderr to
/// reach EOF before the exit is published anyway. The pipes only stay open
/// past the exit while a descendant inherits them; once the grace runs out
/// that output is cut off rather than misattributed to a later generation.
const OUTPUT_DRAIN_GRACE: Duration = Duration::from_secs(2);

/// Upper bound on one log-tail request; keeps a `Logs` reply from growing
/// into hundreds of megabytes.
const MAX_LOG_TAIL_LINES: u32 = 1_000;

/// How long a stop waits for the kernel to reap the process group after the
/// SIGKILL escalation. SIGKILL cannot be caught, so this only expires when a
/// member is stuck in uninterruptible sleep; giving up with an error then
/// releases the per-process operation lock (and with it `stop_all` and daemon
/// shutdown) instead of wedging the daemon forever. The process stays
/// `Stopping` and a later stop retries.
const KILL_REAP_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Debug)]
pub(crate) struct LocalManagerOptions {
    pub event_capacity: usize,
    pub max_line_bytes: usize,
    pub log_dir: PathBuf,
}

impl Default for LocalManagerOptions {
    fn default() -> Self {
        Self {
            event_capacity: 1_024,
            max_line_bytes: 64 * 1_024,
            log_dir: PathBuf::from(".procmand/logs"),
        }
    }
}

struct Inner {
    processes: RwLock<HashMap<ProcessId, Arc<ProcessRecord>>>,
    events: broadcast::Sender<ProcessEvent>,
    max_line_bytes: usize,
    log_dir: PathBuf,
    shutdown: AtomicBool,
}

#[derive(Clone)]
pub(crate) struct LocalProcessManager {
    inner: Arc<Inner>,
}

impl LocalProcessManager {
    pub fn new(options: LocalManagerOptions) -> Self {
        let (events, _) = broadcast::channel(options.event_capacity.max(1));
        Self {
            inner: Arc::new(Inner {
                processes: RwLock::new(HashMap::new()),
                events,
                max_line_bytes: options.max_line_bytes,
                log_dir: options.log_dir,
                shutdown: AtomicBool::new(false),
            }),
        }
    }

    pub async fn spawn(&self, spec: ProcessSpec) -> Result<ProcessInfo> {
        self.ensure_running()?;
        spec.validate()?;

        let id = ProcessId::new();
        let log_path = self.inner.log_dir.join(format!("{id}.log"));
        let record = ProcessRecord::new(id, spec, log_path);
        self.inner
            .processes
            .write()
            .await
            .insert(id, record.clone());

        let started = self.start_record(record).await;
        if started.is_err() {
            // The caller never learned the id, so a failed spawn must not
            // leave a record behind. Best-effort: a concurrent start that won
            // the race keeps the record alive, and `remove` refuses it.
            let _ = self.remove(id).await;
        }
        started
    }

    pub async fn start(&self, id: ProcessId) -> Result<ProcessInfo> {
        self.ensure_running()?;
        let record = self.record(id).await?;
        self.start_record(record).await
    }

    pub async fn stop(&self, id: ProcessId) -> Result<ProcessInfo> {
        let record = self.record(id).await?;
        self.stop_record(record).await
    }

    pub async fn remove(&self, id: ProcessId) -> Result<()> {
        let record = self.record(id).await?;
        let _operation = record.operation.lock().await;
        {
            let mut runtime = record.runtime.write().await;
            if runtime.info.status.is_active() {
                return Err(Error::Active(id));
            }
            runtime.removed = true;
        }

        let mut processes = self.inner.processes.write().await;
        if processes
            .get(&id)
            .is_some_and(|current| Arc::ptr_eq(current, &record))
        {
            processes.remove(&id);
        }
        Ok(())
    }

    pub async fn get(&self, id: ProcessId) -> Option<ProcessInfo> {
        let record = self.inner.processes.read().await.get(&id).cloned()?;
        Some(record.snapshot().await)
    }

    /// The definition a process would start with right now, including any args
    /// a later `set_args` replaced.
    pub async fn spec(&self, id: ProcessId) -> Option<ProcessSpec> {
        let record = self.inner.processes.read().await.get(&id).cloned()?;
        let spec = record.spec.read().await.clone();
        Some(spec)
    }

    /// Replace the args of an inactive process; the next `start` uses them.
    ///
    /// Editing a running process is refused rather than deferred: its args
    /// would then disagree with the child that is actually running, and the
    /// change would take effect at an unpredictable later time.
    pub async fn set_args(&self, id: ProcessId, args: Vec<OsString>) -> Result<ProcessSpec> {
        let record = self.record(id).await?;
        // Held across the check and the write, so args cannot be swapped out
        // between a start's status check and its read of the spec.
        let _operation = record.operation.lock().await;
        {
            let runtime = record.runtime.read().await;
            if runtime.removed {
                return Err(Error::Removed(id));
            }
            if runtime.info.status.is_active() {
                return Err(Error::Active(id));
            }
        }
        let mut spec = record.spec.write().await;
        spec.args = args;
        Ok(spec.clone())
    }

    pub async fn list(&self, filter: ProcessFilter) -> Vec<ProcessInfo> {
        let records: Vec<_> = self
            .inner
            .processes
            .read()
            .await
            .values()
            .cloned()
            .collect();
        let mut result = Vec::with_capacity(records.len());
        for record in records {
            let info = record.snapshot().await;
            if filter.matches(&info) {
                result.push(info);
            }
        }
        result.sort_by(|a, b| (&a.name, a.id).cmp(&(&b.name, b.id)));
        result
    }

    pub async fn logs(&self, id: ProcessId, lines: u32) -> Result<Vec<(OutputStream, String)>> {
        let record = self.record(id).await?;
        crate::logs::tail(record.log_path.clone(), lines.min(MAX_LOG_TAIL_LINES)).await
    }

    pub fn subscribe(&self) -> broadcast::Receiver<ProcessEvent> {
        self.inner.events.subscribe()
    }

    pub async fn stop_all(&self) -> Result<Vec<ProcessInfo>> {
        let records: Vec<_> = self
            .inner
            .processes
            .read()
            .await
            .values()
            .cloned()
            .collect();
        let mut stops = tokio::task::JoinSet::new();
        for record in records {
            let manager = self.clone();
            stops.spawn(async move { manager.stop_record(record).await });
        }
        let mut infos = Vec::new();
        let mut first_error = None;
        while let Some(stopped) = stops.join_next().await {
            let result = stopped
                .map_err(|join_error| Error::Io(std::io::Error::other(join_error.to_string())))
                .and_then(|result| result);
            match result {
                Ok(info) => infos.push(info),
                Err(err) if first_error.is_none() => first_error = Some(err),
                Err(_) => {}
            }
        }
        if let Some(err) = first_error {
            return Err(err);
        }
        infos.sort_by(|a, b| (&a.name, a.id).cmp(&(&b.name, b.id)));
        Ok(infos)
    }

    /// Truncate the persisted log file of one process, or of every managed
    /// process when `id` is `None`.
    pub async fn flush(&self, id: Option<ProcessId>) -> Result<()> {
        let records = match id {
            Some(id) => vec![self.record(id).await?],
            None => self
                .inner
                .processes
                .read()
                .await
                .values()
                .cloned()
                .collect(),
        };
        for record in records {
            record.logs.lock().await.truncate().await?;
        }
        Ok(())
    }

    pub async fn shutdown(&self) -> Result<()> {
        self.inner.shutdown.store(true, Ordering::Release);
        self.stop_all().await.map(|_| ())
    }

    async fn record(&self, id: ProcessId) -> Result<Arc<ProcessRecord>> {
        self.inner
            .processes
            .read()
            .await
            .get(&id)
            .cloned()
            .ok_or(Error::NotFound(id))
    }

    fn ensure_running(&self) -> Result<()> {
        if self.inner.shutdown.load(Ordering::Acquire) {
            Err(Error::Shutdown)
        } else {
            Ok(())
        }
    }

    async fn start_record(&self, record: Arc<ProcessRecord>) -> Result<ProcessInfo> {
        let _operation = record.operation.lock().await;
        self.ensure_running()?;

        let (generation, id) = {
            let mut runtime = record.runtime.write().await;
            if runtime.removed {
                return Err(Error::Removed(runtime.info.id));
            }
            if runtime.info.status.is_active() {
                return Ok(runtime.info.clone());
            }
            runtime.generation += 1;
            runtime.info.status = ProcessStatus::Starting;
            runtime.info.pid = None;
            runtime.info.started_at = None;
            runtime.info.exited_at = None;
            runtime.info.last_exit = None;
            let info = runtime.info.clone();
            let generation = runtime.generation;
            let id = info.id;
            drop(runtime);
            self.publish_status(&record, info);
            (generation, id)
        };

        // One read of the spec for the whole launch: the args this child ran
        // with are then the ones its output events are tagged with, even if a
        // later edit changes what the next start uses.
        let spec = record.spec.read().await.clone();

        let mut command = match &spec.interpreter {
            Some(interpreter) => {
                let mut command = Command::new(interpreter);
                command.arg(&spec.program);
                command
            }
            None => Command::new(&spec.program),
        };
        command
            .args(&spec.args)
            .envs(&spec.env)
            .env(PROCESS_ID_ENV, id.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(cwd) = &spec.cwd {
            command.current_dir(cwd);
        }
        platform::configure(&mut command);

        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(source) => {
                let mut runtime = record.runtime.write().await;
                runtime.info.status = ProcessStatus::Failed;
                runtime.info.exited_at = Some(Utc::now());
                let info = runtime.info.clone();
                drop(runtime);
                self.publish_status(&record, info);
                let program = match &spec.interpreter {
                    Some(interpreter) => {
                        format!("{} {}", interpreter.display(), spec.program.display())
                    }
                    None => spec.program.display().to_string(),
                };
                return Err(Error::Spawn { program, source });
            }
        };

        let pid = child.id().expect("a newly spawned child has a pid");
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let info = {
            let mut runtime = record.runtime.write().await;
            runtime.info.pid = Some(pid);
            runtime.info.status = ProcessStatus::Running;
            runtime.info.started_at = Some(Utc::now());
            runtime.info.clone()
        };
        self.publish_status(&record, info.clone());

        let mut drains = Vec::with_capacity(2);
        if let Some(stdout) = stdout {
            drains.push(self.spawn_output(record.clone(), &spec, stdout, OutputStream::Stdout));
        }
        if let Some(stderr) = stderr {
            drains.push(self.spawn_output(record.clone(), &spec, stderr, OutputStream::Stderr));
        }
        self.spawn_monitor(record.clone(), child, generation, drains);
        Ok(info)
    }

    fn spawn_output<R>(
        &self,
        record: Arc<ProcessRecord>,
        spec: &ProcessSpec,
        reader: R,
        stream: OutputStream,
    ) -> JoinHandle<()>
    where
        R: tokio::io::AsyncRead + Unpin + Send + 'static,
    {
        let meta = OutputMeta {
            id: record.state_tx.borrow().id,
            name: spec.name.clone(),
            stream,
        };
        let events = self.inner.events.clone();
        let max_line_bytes = self.inner.max_line_bytes;
        let logs = record.logs.clone();
        tokio::spawn(async move {
            let _ = output::drain(reader, meta, events, max_line_bytes, logs).await;
        })
    }

    fn spawn_monitor(
        &self,
        record: Arc<ProcessRecord>,
        mut child: Child,
        generation: u64,
        mut drains: Vec<JoinHandle<()>>,
    ) {
        let events = self.inner.events.clone();
        tokio::spawn(async move {
            let waited = child.wait().await;
            let now = Utc::now();
            // Drain stdout/stderr to EOF before going inactive, so `Exited`
            // means "all output has been published and logged" and a stop or
            // daemon shutdown returning implies the log file is complete.
            let drained = tokio::time::timeout(OUTPUT_DRAIN_GRACE, async {
                for drain in &mut drains {
                    let _ = drain.await;
                }
            })
            .await;
            if drained.is_err() {
                for drain in &drains {
                    drain.abort();
                }
            }
            let mut runtime = record.runtime.write().await;
            if runtime.generation != generation {
                return;
            }

            let was_stopping = runtime.info.status == ProcessStatus::Stopping;
            let exit = waited.ok().map(|status| ExitInfo {
                code: status.code(),
                signal: exit_signal(&status),
                success: status.success(),
                at: now,
            });
            runtime.info.pid = None;
            runtime.info.exited_at = Some(now);
            runtime.info.last_exit = exit.clone();
            runtime.info.status = if was_stopping {
                ProcessStatus::Stopped
            } else if exit.as_ref().is_some_and(|exit| exit.success) {
                ProcessStatus::Exited
            } else {
                ProcessStatus::Failed
            };
            let info = runtime.info.clone();
            drop(runtime);

            record.publish_state(info.clone());
            let _ = events.send(ProcessEvent::StatusChanged {
                process: info.clone(),
            });
            if let Some(exit) = exit {
                let _ = events.send(ProcessEvent::Exited {
                    process: info,
                    exit,
                });
            }
        });
    }

    async fn stop_record(&self, record: Arc<ProcessRecord>) -> Result<ProcessInfo> {
        let _operation = record.operation.lock().await;
        let timeout = record.spec.read().await.stop_timeout;
        let (id, pid) = {
            let mut runtime = record.runtime.write().await;
            if runtime.removed {
                return Err(Error::Removed(runtime.info.id));
            }
            match runtime.info.status {
                ProcessStatus::Starting | ProcessStatus::Running => {
                    let Some(pid) = runtime.info.pid else {
                        return Ok(runtime.info.clone());
                    };
                    runtime.info.status = ProcessStatus::Stopping;
                    let info = runtime.info.clone();
                    let id = info.id;
                    drop(runtime);
                    self.publish_status(&record, info);
                    (id, pid)
                }
                ProcessStatus::Stopping => {
                    let Some(pid) = runtime.info.pid else {
                        return Ok(runtime.info.clone());
                    };
                    (runtime.info.id, pid)
                }
                _ => return Ok(runtime.info.clone()),
            }
        };

        let mut state = record.state_tx.subscribe();
        // Probe for group members immediately before every group signal. The
        // pid may be stale (a stop racing a self-exit reads it up to a drain
        // grace after the leader was reaped), but a pgid with members cannot
        // be recycled, so signalling a foreign group would require the whole
        // pid space to wrap between the probe and the signal.
        if platform::group_alive(pid) {
            platform::signal_group(pid).map_err(|source| Error::Signal { id, source })?;
        }

        // The leader exiting is not enough: SIGTERM went to the whole group,
        // and a descendant that ignores it would otherwise survive the stop
        // (and outlive a later restart) unsupervised.
        let graceful = tokio::time::timeout(timeout, async {
            wait_inactive(&mut state).await;
            wait_group_exit(pid).await;
        })
        .await;
        if graceful.is_err() {
            if platform::group_alive(pid) {
                platform::kill_group(pid).map_err(|source| Error::Signal { id, source })?;
            }
            let reaped = tokio::time::timeout(KILL_REAP_TIMEOUT, async {
                wait_inactive(&mut state).await;
                wait_group_exit(pid).await;
            })
            .await;
            if reaped.is_err() {
                return Err(Error::Unkillable(id));
            }
        }
        Ok(record.snapshot().await)
    }

    fn publish_status(&self, record: &ProcessRecord, info: ProcessInfo) {
        record.publish_state(info.clone());
        let _ = self
            .inner
            .events
            .send(ProcessEvent::StatusChanged { process: info });
    }
}

impl Default for LocalProcessManager {
    fn default() -> Self {
        Self::new(LocalManagerOptions::default())
    }
}

async fn wait_inactive(state: &mut tokio::sync::watch::Receiver<ProcessInfo>) {
    loop {
        if !state.borrow().status.is_active() {
            return;
        }
        if state.changed().await.is_err() {
            return;
        }
    }
}

/// Wait until no member of the process group is left. There is no signal for
/// non-child deaths, so this polls; SIGKILL cannot be ignored, so after an
/// escalation the group disappears as soon as the kernel reaps it.
async fn wait_group_exit(pid: u32) {
    while platform::group_alive(pid) {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[cfg(unix)]
fn exit_signal(status: &std::process::ExitStatus) -> Option<i32> {
    use std::os::unix::process::ExitStatusExt;
    status.signal()
}
