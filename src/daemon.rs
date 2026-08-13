use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::manager::{LocalManagerOptions, LocalProcessManager};
use crate::protocol::{
    EventFrame, MAX_REPLY_BYTES, MAX_REQUEST_BYTES, RemoteError, Reply, Request, Response,
    read_frame, write_frame,
};
use crate::{Error, ProcessEvent, ProcessId, Result, platform};

/// How long to pause accepting after a failed `accept`. Accept errors are
/// transient (`EMFILE` when the fd table is full, `ECONNABORTED`, ...), and
/// exiting on one would tear down every managed child, so the daemon backs
/// off and keeps supervising instead.
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);

/// How long a shutting-down daemon waits for in-flight connections to finish
/// — most importantly the reply to the shutdown request itself — before
/// abandoning whatever is left (a subscriber that stopped reading mid-write).
const SHUTDOWN_DRAIN_GRACE: Duration = Duration::from_secs(5);

/// How long an existing socket gets to answer a ping before it is judged
/// wedged. The ping handler touches no locks, so a live daemon answers well
/// inside this even under load.
const LIVENESS_PING_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Clone, Debug)]
pub struct DaemonOptions {
    pub socket_path: PathBuf,
}

pub async fn run_daemon(options: DaemonOptions) -> Result<()> {
    prepare_socket(&options.socket_path).await?;
    let log_dir = options
        .socket_path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("logs");
    platform::create_private_dir(&log_dir)?;
    let listener = UnixListener::bind(&options.socket_path)?;
    let _socket_guard = SocketGuard(options.socket_path.clone());
    let manager = LocalProcessManager::new(LocalManagerOptions {
        log_dir,
        ..LocalManagerOptions::default()
    });
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let mut connections = JoinSet::new();
    let mut sigterm = signal(SignalKind::terminate())?;
    let mut sigint = signal(SignalKind::interrupt())?;

    loop {
        tokio::select! {
            // A killed daemon must not orphan its children: with no persisted
            // registry they would keep running unmanageable. Treat SIGTERM
            // and SIGINT exactly like a shutdown request, best-effort — the
            // daemon is going down either way.
            _ = sigterm.recv() => {
                let _ = manager.shutdown().await;
                shutdown_tx.send_replace(true);
                break;
            }
            _ = sigint.recv() => {
                let _ = manager.shutdown().await;
                shutdown_tx.send_replace(true);
                break;
            }
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    let manager = manager.clone();
                    let shutdown = shutdown_tx.clone();
                    connections.spawn(async move {
                        let _ = handle(stream, manager, shutdown).await;
                    });
                }
                Err(_) => tokio::time::sleep(ACCEPT_RETRY_DELAY).await,
            },
            // Reap finished connection tasks so the set does not accumulate
            // one result per connection ever handled.
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
        }
    }

    // Stop accepting, then let in-flight connections finish so the shutdown
    // reply reaches its client before the process (and with it the reply
    // task) disappears. Subscriptions end on the same shutdown signal.
    drop(listener);
    let drain = async { while connections.join_next().await.is_some() {} };
    if tokio::time::timeout(SHUTDOWN_DRAIN_GRACE, drain)
        .await
        .is_err()
    {
        connections.abort_all();
    }
    Ok(())
}

async fn handle(
    stream: UnixStream,
    manager: LocalProcessManager,
    shutdown: watch::Sender<bool>,
) -> Result<()> {
    let (read, mut write) = stream.into_split();
    let mut read = BufReader::new(read);
    let request: Option<Request> = match read_frame(&mut read, MAX_REQUEST_BYTES).await {
        Ok(request) => request,
        // A request this daemon cannot decode — typically a newer client
        // talking to an older daemon — gets an explicit error reply instead
        // of a dropped connection.
        Err(error @ (Error::Protocol(_) | Error::FrameTooLarge(_))) => {
            let reply = Reply {
                result: Err(RemoteError {
                    code: error.code().to_owned(),
                    message: error.to_string(),
                }),
            };
            write_frame(&mut write, &reply).await?;
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    let Some(request) = request else {
        return Ok(());
    };

    if let Request::Subscribe { id } = request {
        return subscribe(read, write, manager, shutdown.subscribe(), id).await;
    }

    let should_shutdown = matches!(request, Request::Shutdown);
    let result = dispatch(&manager, request).await;
    let reply = Reply {
        result: result.map_err(|error| RemoteError {
            code: error.code().to_owned(),
            message: error.to_string(),
        }),
    };
    // Signal shutdown before replying: a failed reply write must not leave a
    // daemon whose manager is already shut down still accepting connections.
    if should_shutdown && reply.result.is_ok() {
        shutdown.send_replace(true);
    }
    write_frame(&mut write, &reply).await?;
    Ok(())
}

async fn subscribe(
    mut read: BufReader<tokio::net::unix::OwnedReadHalf>,
    mut write: tokio::net::unix::OwnedWriteHalf,
    manager: LocalProcessManager,
    mut shutdown: watch::Receiver<bool>,
    id: Option<ProcessId>,
) -> Result<()> {
    // Subscribe before validating so no event published in between is missed.
    let mut events = manager.subscribe();
    let result = match id {
        Some(id) if manager.get(id).await.is_none() => {
            let error = Error::NotFound(id);
            Err(RemoteError {
                code: error.code().to_owned(),
                message: error.to_string(),
            })
        }
        _ => Ok(Response::Ack),
    };
    let accepted = result.is_ok();
    write_frame(&mut write, &Reply { result }).await?;
    if !accepted {
        return Ok(());
    }

    loop {
        let received = tokio::select! {
            received = events.recv() => received,
            // Daemon shutdown ends the stream, so the connection drain in
            // `run_daemon` is never held open by a live subscription.
            _ = shutdown.wait_for(|stop| *stop) => return Ok(()),
            // The subscriber hung up. A subscription is write-only once
            // acknowledged, so the only thing this side ever becomes readable
            // for is EOF — and without noticing it, this task would hold its
            // broadcast receiver until the next event forced a failing write,
            // which for an idle process may never happen.
            _ = read.fill_buf() => return Ok(()),
        };
        let event = match received {
            Ok(event) => event,
            // Tell the subscriber how much it missed instead of hiding the
            // gap; the marker carries no process id, so it passes every
            // filter — the dropped events may have matched it.
            Err(tokio::sync::broadcast::error::RecvError::Lagged(missed)) => {
                ProcessEvent::Lagged { missed }
            }
            Err(tokio::sync::broadcast::error::RecvError::Closed) => return Ok(()),
        };
        if id.is_none_or(|id| event.process_id().is_none_or(|event_id| event_id == id)) {
            write_frame(&mut write, &EventFrame { event }).await?;
        }
    }
}

async fn dispatch(manager: &LocalProcessManager, request: Request) -> Result<Response> {
    Ok(match request {
        Request::Ping => Response::Pong,
        Request::Spawn(spec) => Response::Process(manager.spawn(spec).await?),
        Request::Start(id) => Response::Process(manager.start(id).await?),
        Request::Stop(id) => Response::Process(manager.stop(id).await?),
        Request::StopAll => Response::Processes(manager.stop_all().await?),
        Request::Remove(id) => {
            manager.remove(id).await?;
            Response::Ack
        }
        Request::Get(id) => Response::OptionalProcess(manager.get(id).await),
        Request::Spec(id) => Response::OptionalSpec(manager.spec(id).await),
        Request::SetArgs { id, args } => Response::Spec(manager.set_args(id, args).await?),
        Request::List(filter) => Response::Processes(manager.list(filter).await),
        Request::Logs { id, lines } => Response::Logs(manager.logs(id, lines).await?),
        Request::Flush { id } => {
            manager.flush(id).await?;
            Response::Ack
        }
        Request::Shutdown => {
            manager.shutdown().await?;
            Response::Ack
        }
        Request::Subscribe { .. } => unreachable!("subscriptions are handled before dispatch"),
    })
}

async fn prepare_socket(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        platform::create_private_dir(parent)?;
    }
    if tokio::fs::metadata(path).await.is_err() {
        return Ok(());
    }
    let Ok(stream) = UnixStream::connect(path).await else {
        // Nothing is listening: a leftover file from a daemon that died
        // without cleaning up.
        tokio::fs::remove_file(path).await?;
        return Ok(());
    };
    if answers_ping(stream).await {
        return Err(Error::DaemonAlreadyRunning(path.display().to_string()));
    }
    // Accepting but not answering. A wedged daemon still owns its processes,
    // so refuse to replace it instead of silently orphaning them.
    Err(Error::DaemonUnresponsive(path.display().to_string()))
}

/// Whether the daemon behind `stream` actually answers a ping. A wedged
/// daemon's listen backlog still accepts connections, so a successful
/// `connect` alone is not proof of life.
async fn answers_ping(mut stream: UnixStream) -> bool {
    let exchange = async move {
        write_frame(&mut stream, &Request::Ping).await?;
        let mut reader = BufReader::new(stream);
        read_frame::<_, Reply>(&mut reader, MAX_REPLY_BYTES).await
    };
    matches!(
        tokio::time::timeout(LIVENESS_PING_TIMEOUT, exchange).await,
        Ok(Ok(Some(Reply { result: Ok(_) })))
    )
}

struct SocketGuard(PathBuf);

impl Drop for SocketGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}
