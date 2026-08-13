use std::io;
use std::sync::Arc;

use chrono::Utc;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::{Mutex, broadcast};

use crate::logs::DiskLog;
use crate::{BotKind, OutputStream, OwnerId, ProcessEvent, ProcessId};

pub(crate) struct OutputMeta {
    pub id: ProcessId,
    pub owner_id: OwnerId,
    pub bot_kind: BotKind,
    pub stream: OutputStream,
}

pub(crate) async fn drain<R>(
    mut reader: R,
    meta: OutputMeta,
    events: broadcast::Sender<ProcessEvent>,
    max_line_bytes: usize,
    logs: Arc<Mutex<DiskLog>>,
) -> io::Result<()>
where
    R: AsyncRead + Unpin,
{
    let mut chunk = [0_u8; 4096];
    let mut line = Vec::with_capacity(max_line_bytes.min(chunk.len()));
    let mut truncated = false;

    loop {
        let read = reader.read(&mut chunk).await?;
        if read == 0 {
            if !line.is_empty() || truncated {
                emit(&events, &meta, &line, truncated, &logs).await;
            }
            return Ok(());
        }

        for &byte in &chunk[..read] {
            if byte == b'\n' {
                emit(&events, &meta, &line, truncated, &logs).await;
                line.clear();
                truncated = false;
            } else if line.len() < max_line_bytes {
                line.push(byte);
            } else {
                truncated = true;
            }
        }
    }
}

async fn emit(
    events: &broadcast::Sender<ProcessEvent>,
    meta: &OutputMeta,
    bytes: &[u8],
    truncated: bool,
    logs: &Mutex<DiskLog>,
) {
    let mut line = String::from_utf8_lossy(bytes).into_owned();
    if line.ends_with('\r') {
        line.pop();
    }
    if truncated {
        line.push_str("… [truncated]");
    }
    // A failed disk append must not stop draining: an unread pipe eventually
    // blocks the child, so the live event still goes out and reading continues.
    let _ = logs.lock().await.append(meta.stream, &line).await;
    let _ = events.send(ProcessEvent::Output {
        id: meta.id,
        owner_id: meta.owner_id,
        bot_kind: meta.bot_kind.clone(),
        stream: meta.stream,
        line,
        at: Utc::now(),
    });
}
