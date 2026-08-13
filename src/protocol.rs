use std::ffi::OsString;

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::{OutputStream, ProcessEvent, ProcessFilter, ProcessId, ProcessInfo, ProcessSpec};

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Request {
    Ping,
    Spawn(ProcessSpec),
    Start(ProcessId),
    Stop(ProcessId),
    StopAll,
    Remove(ProcessId),
    Get(ProcessId),
    Spec(ProcessId),
    SetArgs { id: ProcessId, args: Vec<OsString> },
    List(ProcessFilter),
    Logs { id: ProcessId, lines: u32 },
    Flush { id: Option<ProcessId> },
    Subscribe { id: Option<ProcessId> },
    Shutdown,
}

/// A spec carries the args a bot runs with, which include its private key, so
/// it is only ever sent in reply to an explicit `Spec`/`SetArgs` request — never
/// in a `ProcessInfo`, which rides in every event frame and the `ls` table.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Response {
    Pong,
    Process(ProcessInfo),
    OptionalProcess(Option<ProcessInfo>),
    Processes(Vec<ProcessInfo>),
    Spec(ProcessSpec),
    OptionalSpec(Option<ProcessSpec>),
    Logs(Vec<(OutputStream, String)>),
    Ack,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct RemoteError {
    pub code: String,
    pub message: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Reply {
    pub result: std::result::Result<Response, RemoteError>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct EventFrame {
    pub event: ProcessEvent,
}

/// Request cap enforced by the daemon. Anyone who can reach the socket can
/// already spawn processes, so this is a guard against runaway memory, not a
/// security boundary.
pub(crate) const MAX_REQUEST_BYTES: u64 = 1024 * 1024;

/// Reply cap used by the client. The largest legitimate frame is a `Logs`
/// reply: at most 1000 tail lines of 64 KiB each, well under this bound even
/// with JSON escaping.
pub(crate) const MAX_REPLY_BYTES: u64 = 256 * 1024 * 1024;

pub(crate) async fn read_frame<R, T>(reader: &mut R, max_bytes: u64) -> crate::Result<Option<T>>
where
    R: AsyncBufRead + Unpin,
    T: DeserializeOwned,
{
    let mut line = String::new();
    let mut limited = (&mut *reader).take(max_bytes);
    if limited.read_line(&mut line).await? == 0 {
        return Ok(None);
    }
    if !line.ends_with('\n') && line.len() as u64 >= max_bytes {
        return Err(crate::Error::FrameTooLarge(max_bytes));
    }
    Ok(Some(serde_json::from_str(&line)?))
}

pub(crate) async fn write_frame<W, T>(writer: &mut W, value: &T) -> crate::Result<()>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let mut encoded = serde_json::to_vec(value)?;
    encoded.push(b'\n');
    writer.write_all(&encoded).await?;
    writer.flush().await?;
    Ok(())
}
