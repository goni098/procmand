use std::ffi::OsString;
use std::path::PathBuf;

use tokio::io::BufReader;
use tokio::net::UnixStream;
use tokio::sync::mpsc;

use crate::protocol::{
    EventFrame, MAX_REPLY_BYTES, Reply, Request, Response, read_frame, write_frame,
};
use crate::{
    Error, OutputStream, ProcessEvent, ProcessFilter, ProcessId, ProcessInfo, ProcessSpec, Result,
};

#[derive(Clone, Debug)]
pub struct ClientOptions {
    pub socket_path: PathBuf,
}

impl Default for ClientOptions {
    fn default() -> Self {
        let socket_path = std::env::var_os("PROCMAND_SOCKET")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                let home = std::env::var_os("HOME")
                    .map(PathBuf::from)
                    .unwrap_or_else(std::env::temp_dir);
                home.join(".procmand/procmand.sock")
            });
        Self { socket_path }
    }
}

#[derive(Clone, Debug)]
pub struct ProcessManager {
    socket_path: PathBuf,
}

impl ProcessManager {
    pub async fn connect(options: ClientOptions) -> Result<Self> {
        let client = Self {
            socket_path: options.socket_path.clone(),
        };
        client.ping().await?;
        Ok(client)
    }

    pub async fn spawn(&self, spec: ProcessSpec) -> Result<ProcessInfo> {
        expect_process(self.request(Request::Spawn(spec)).await?)
    }

    pub async fn start(&self, id: ProcessId) -> Result<ProcessInfo> {
        expect_process(self.request(Request::Start(id)).await?)
    }

    pub async fn stop(&self, id: ProcessId) -> Result<ProcessInfo> {
        expect_process(self.request(Request::Stop(id)).await?)
    }

    /// Stop every managed process; returns them sorted by owner and name.
    pub async fn stop_all(&self) -> Result<Vec<ProcessInfo>> {
        match self.request(Request::StopAll).await? {
            Response::Processes(processes) => Ok(processes),
            other => Err(unexpected(other)),
        }
    }

    pub async fn remove(&self, id: ProcessId) -> Result<()> {
        expect_ack(self.request(Request::Remove(id)).await?)
    }

    pub async fn get(&self, id: ProcessId) -> Result<Option<ProcessInfo>> {
        match self.request(Request::Get(id)).await? {
            Response::OptionalProcess(process) => Ok(process),
            other => Err(unexpected(other)),
        }
    }

    /// The definition a process would start with right now — the spec it was
    /// spawned from, with any args a later `set_args` replaced.
    pub async fn spec(&self, id: ProcessId) -> Result<Option<ProcessSpec>> {
        match self.request(Request::Spec(id)).await? {
            Response::OptionalSpec(spec) => Ok(spec),
            other => Err(unexpected(other)),
        }
    }

    /// Replace the args of an inactive process and return its new spec; the
    /// next `start` runs with them. Editing an active process is refused
    /// (`active`), so a reconfigure is `stop`, `set_args`, `start` — which
    /// keeps the process id, its log file, and its exit history.
    pub async fn set_args(
        &self,
        id: ProcessId,
        args: impl IntoIterator<Item = impl Into<OsString>>,
    ) -> Result<ProcessSpec> {
        let args = args.into_iter().map(Into::into).collect();
        match self.request(Request::SetArgs { id, args }).await? {
            Response::Spec(spec) => Ok(spec),
            other => Err(unexpected(other)),
        }
    }

    pub async fn list(&self, filter: ProcessFilter) -> Result<Vec<ProcessInfo>> {
        match self.request(Request::List(filter)).await? {
            Response::Processes(processes) => Ok(processes),
            other => Err(unexpected(other)),
        }
    }

    /// The last `lines` lines of process output, oldest first, each paired
    /// with the stream that printed it. Both streams are interleaved in the
    /// order the process wrote them.
    pub async fn logs(&self, id: ProcessId, lines: u32) -> Result<Vec<(OutputStream, String)>> {
        match self.request(Request::Logs { id, lines }).await? {
            Response::Logs(logs) => Ok(logs),
            other => Err(unexpected(other)),
        }
    }

    /// Truncate the persisted log file of one process.
    pub async fn flush(&self, id: ProcessId) -> Result<()> {
        expect_ack(self.request(Request::Flush { id: Some(id) }).await?)
    }

    /// Truncate the persisted log files of every managed process.
    pub async fn flush_all(&self) -> Result<()> {
        expect_ack(self.request(Request::Flush { id: None }).await?)
    }

    /// Subscribe to the lifecycle and output events of one process.
    pub async fn subscribe(&self, id: ProcessId) -> Result<mpsc::Receiver<ProcessEvent>> {
        self.subscribe_inner(Some(id)).await
    }

    /// Subscribe to the events of every process the daemon manages.
    pub async fn subscribe_all(&self) -> Result<mpsc::Receiver<ProcessEvent>> {
        self.subscribe_inner(None).await
    }

    async fn subscribe_inner(&self, id: Option<ProcessId>) -> Result<mpsc::Receiver<ProcessEvent>> {
        let mut stream = UnixStream::connect(&self.socket_path).await?;
        write_frame(&mut stream, &Request::Subscribe { id }).await?;
        let mut reader = BufReader::new(stream);
        let reply: Reply = read_frame(&mut reader, MAX_REPLY_BYTES)
            .await
            .map_err(incompatible)?
            .ok_or_else(no_reply)?;
        let response = reply.result.map_err(|error| Error::Daemon {
            code: error.code,
            message: error.message,
        })?;
        expect_ack(response)?;

        let (tx, rx) = mpsc::channel(256);
        tokio::spawn(async move {
            loop {
                let frame: Option<EventFrame> = tokio::select! {
                    frame = read_frame(&mut reader, MAX_REPLY_BYTES) => frame.ok().flatten(),
                    // The subscriber dropped its receiver. Without this the task
                    // would stay parked in `read_frame` until the next event —
                    // which, for a process that has gone quiet, may never come —
                    // holding its socket open for a subscription nobody reads.
                    _ = tx.closed() => return,
                };
                let Some(frame) = frame else { return };
                if tx.send(frame.event).await.is_err() {
                    return;
                }
            }
        });
        Ok(rx)
    }

    pub async fn shutdown_daemon(&self) -> Result<()> {
        expect_ack(self.request(Request::Shutdown).await?)
    }

    async fn ping(&self) -> Result<()> {
        match self.request(Request::Ping).await? {
            Response::Pong => Ok(()),
            other => Err(unexpected(other)),
        }
    }

    async fn request(&self, request: Request) -> Result<Response> {
        let mut stream = UnixStream::connect(&self.socket_path).await?;
        write_frame(&mut stream, &request).await?;
        let mut reader = BufReader::new(stream);
        let reply: Reply = read_frame(&mut reader, MAX_REPLY_BYTES)
            .await
            .map_err(incompatible)?
            .ok_or_else(no_reply)?;
        reply.result.map_err(|error| Error::Daemon {
            code: error.code,
            message: error.message,
        })
    }
}

/// A reply this client cannot decode is a version mismatch, not a corrupt
/// frame: both ends are the same binary and speak the same JSON, so the only
/// way a field goes missing is a daemon still running an older build. The
/// daemon already answers requests *it* cannot decode with an explicit error;
/// this is the same courtesy in the other direction.
fn incompatible(error: Error) -> Error {
    match error {
        Error::Protocol(source) => Error::Incompatible(source),
        other => other,
    }
}

fn no_reply() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::UnexpectedEof,
        "the daemon closed the connection without replying; it may be an older \
         procmand build that does not understand this request — restart it with \
         `procmand shutdown` and `procmand d`",
    )
}

fn expect_process(response: Response) -> Result<ProcessInfo> {
    match response {
        Response::Process(process) => Ok(process),
        other => Err(unexpected(other)),
    }
}

fn expect_ack(response: Response) -> Result<()> {
    match response {
        Response::Ack => Ok(()),
        other => Err(unexpected(other)),
    }
}

fn unexpected(response: Response) -> Error {
    Error::UnexpectedResponse(format!("{response:?}"))
}
