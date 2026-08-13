#![cfg(unix)]

//! Upgrading procmand replaces one binary that is both the client and the
//! daemon, but the daemon already running keeps the old code until someone
//! shuts it down. A new client therefore meets an old daemon on every upgrade,
//! and what it gets back is a `ProcessInfo` missing the fields the new build
//! added.
//!
//! The daemon end of this is already covered: it answers a request it cannot
//! decode with an explicit error. These tests cover the reply direction, where
//! the client is the one holding a frame it cannot read, and assert it says so
//! in terms an operator can act on rather than surfacing a bare serde message.

use std::path::PathBuf;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use uuid::Uuid;

use procmand::{ClientOptions, ProcessFilter, ProcessManager};

/// A `ProcessInfo` as the pre-extraction procman serialized it — `owner_id`
/// and `bot_kind` instead of `labels` — which is what an old daemon still
/// sends. One line: frames are newline delimited, so a pretty-printed constant
/// would test a truncated frame rather than a missing field.
const LEGACY_PROCESS_INFO: &str = concat!(
    r#"{"id":"6dd9b05f-fbfe-4ab5-b5d1-09080912a84b","name":"WIF/SOL","owner_id":42,"#,
    r#""bot_kind":"sol-vol","chain_id":-1,"pid":1234,"status":"Running","#,
    r#""started_at":"2026-07-22T14:42:55Z","exited_at":null,"last_exit":null,"#,
    r#""spawn_at":"2026-07-22T14:42:55Z"}"#
);

/// Answers a ping like any daemon, then replies to everything else with
/// `reply`. Each client request opens its own connection, so the listener just
/// serves them in order.
fn serve(socket_path: PathBuf, reply: String) {
    tokio::spawn(async move {
        let listener = UnixListener::bind(&socket_path).unwrap();
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let reply = reply.clone();
            tokio::spawn(async move {
                let mut reader = BufReader::new(stream);
                let mut request = String::new();
                if reader.read_line(&mut request).await.unwrap_or(0) == 0 {
                    return;
                }
                let body = if request.contains("Ping") {
                    r#"{"result":{"Ok":"Pong"}}"#.to_owned()
                } else {
                    reply
                };
                let stream = reader.get_mut();
                let _ = stream.write_all(format!("{body}\n").as_bytes()).await;
                let _ = stream.flush().await;
            });
        }
    });
}

async fn client_of(reply: String) -> ProcessManager {
    // Unix-domain socket paths are short on macOS (104 bytes), while TMPDIR is
    // commonly much longer than that.
    let socket_path = PathBuf::from("/tmp").join(format!("pm-skew-{}.sock", Uuid::new_v4()));
    serve(socket_path.clone(), reply);
    // The listener binds inside its task; retry until it is accepting.
    for _ in 0..100 {
        if UnixStream::connect(&socket_path).await.is_ok() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    ProcessManager::connect(ClientOptions { socket_path })
        .await
        .expect("ping is unchanged, so connecting to an old daemon still works")
}

#[tokio::test]
async fn an_older_daemons_reply_names_the_upgrade_step() {
    let client = client_of(format!(
        r#"{{"result":{{"Ok":{{"Processes":[{LEGACY_PROCESS_INFO}]}}}}}}"#
    ))
    .await;

    let error = client.list(ProcessFilter::default()).await.unwrap_err();

    let procmand::Error::Incompatible(source) = &error else {
        panic!("expected an incompatibility error, got: {error:?}");
    };
    // The frame itself is well formed; it is the new fields that are absent.
    // Asserting that keeps this test honest about which failure it reproduces.
    assert!(
        source.to_string().contains("missing field `labels`"),
        "{source}"
    );

    // An operator reading this in a terminal has to learn two things: which
    // field is missing is not one of them.
    let message = error.to_string();
    assert!(message.contains("older procmand build"), "{message}");
    assert!(message.contains("procmand shutdown"), "{message}");
    assert!(message.contains("stops every managed process"), "{message}");
}

/// The event stream opens with a `Reply` of its own, so it fails the same way.
#[tokio::test]
async fn an_older_daemons_subscribe_reply_fails_the_same_way() {
    let client = client_of(r#"{"result":{"Ok":{"Processes":"not-a-list"}}}"#.to_owned()).await;

    let error = client.subscribe_all().await.unwrap_err();

    assert!(
        matches!(error, procmand::Error::Incompatible(_)),
        "expected an incompatibility error, got: {error:?}"
    );
}
