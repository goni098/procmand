#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use procmand::{
    BotKind, ClientOptions, OutputStream, ProcessEvent, ProcessFilter, ProcessManager, ProcessSpec,
    ProcessStatus,
};
use tokio::sync::mpsc;
use uuid::Uuid;

async fn manager() -> (ProcessManager, ClientOptions) {
    let options = ClientOptions {
        socket_path: PathBuf::from("/tmp").join(format!("pm-{}.sock", Uuid::new_v4())),
    };
    start_daemon(&options);
    let manager = connect_when_ready(&options).await;
    (manager, options)
}

fn cargo_binary(name: &str) -> PathBuf {
    PathBuf::from(
        std::env::var_os(format!("CARGO_BIN_EXE_{name}"))
            .unwrap_or_else(|| panic!("Cargo did not provide the {name} binary path")),
    )
}

/// Portable executable fixtures are tracked with the integration tests.
fn mock_binary(name: &str) -> PathBuf {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name);
    assert!(path.exists(), "missing mock binary: {}", path.display());
    path
}

fn start_daemon(options: &ClientOptions) {
    let mut daemon = Command::new(cargo_binary("procmand"))
        .env("PROCMAND_INTERNAL_DAEMON", "1")
        .env("PROCMAND_SOCKET", &options.socket_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    std::thread::spawn(move || {
        let _ = daemon.wait();
    });
}

async fn connect_when_ready(options: &ClientOptions) -> ProcessManager {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Ok(manager) = ProcessManager::connect(options.clone()).await {
                return manager;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("daemon did not start")
}

fn binary(name: &str, kind: &str, path: impl AsRef<Path>) -> ProcessSpec {
    ProcessSpec::new(name, 101, BotKind::new(kind).unwrap(), -1, path.as_ref())
        .stop_timeout(Duration::from_millis(500))
}

async fn wait_for_status(
    manager: &ProcessManager,
    id: procmand::ProcessId,
    expected: ProcessStatus,
    timeout: Duration,
) -> procmand::ProcessInfo {
    tokio::time::timeout(timeout, async {
        loop {
            let info = manager.get(id).await.unwrap().unwrap();
            if info.status == expected {
                return info;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("process did not reach expected status")
}

async fn wait_for_output(
    events: &mut mpsc::Receiver<ProcessEvent>,
    stream: OutputStream,
    expected: &str,
) {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if matches!(
                events.recv().await,
                Some(ProcessEvent::Output { stream: actual, line, .. })
                    if actual == stream && line.contains(expected)
            ) {
                return;
            }
        }
    })
    .await
    .expect("expected output was not received");
}

#[tokio::test]
async fn loop_forever_streams_stdout_and_stderr_until_stopped() {
    let (manager, options) = manager().await;
    let mut events = manager.subscribe_all().await.unwrap();
    let process = manager
        .spawn(binary("loop-forever", "loop", mock_binary("loop_forever")))
        .await
        .unwrap();

    wait_for_output(&mut events, OutputStream::Stdout, "stdout tick").await;
    wait_for_output(&mut events, OutputStream::Stderr, "stderr tick").await;

    tokio::time::timeout(Duration::from_secs(2), async {
        while manager.logs(process.id, 3).await.unwrap().len() < 3 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("process did not write enough disk log lines");

    let stopped = manager.stop(process.id).await.unwrap();
    assert_eq!(stopped.status, ProcessStatus::Stopped);
    assert!(stopped.pid.is_none());

    let last_three = manager.logs(process.id, 3).await.unwrap();
    assert_eq!(last_three.len(), 3);
    // The tail may also carry the shell's job-kill notice ("Terminated: 15"):
    // the stop signal kills the fixture's foreground `sleep`, and that notice
    // is real stderr output the daemon is expected to capture.
    assert!(
        last_three.iter().any(|(_, line)| line.contains("tick")),
        "unexpected log lines: {last_three:?}"
    );

    // Both streams land in the one tail, each tagged with the stream that
    // printed it — the disk log is not just the bytes, it keeps the origin.
    let tail = manager.logs(process.id, 50).await.unwrap();
    assert!(
        tail.contains(&(OutputStream::Stdout, "stdout tick".to_owned())),
        "stdout was not attributed in the tail: {tail:?}"
    );
    assert!(
        tail.contains(&(OutputStream::Stderr, "stderr tick".to_owned())),
        "stderr was not attributed in the tail: {tail:?}"
    );
    let last_one = manager.logs(process.id, 1).await.unwrap();
    assert_eq!(last_one, last_three[2..]);
    assert!(manager.logs(process.id, 0).await.unwrap().is_empty());

    let log_path = options
        .socket_path
        .parent()
        .unwrap()
        .join("logs")
        .join(format!("{}.log", process.id));
    assert!(tokio::fs::metadata(log_path).await.is_ok());

    drop(manager);
    let reconnected = ProcessManager::connect(options).await.unwrap();
    assert_eq!(reconnected.logs(process.id, 3).await.unwrap(), last_three);
    reconnected.shutdown_daemon().await.unwrap();
}

#[tokio::test]
async fn ten_second_binary_exits_successfully_without_restart() {
    let (manager, _) = manager().await;
    let mut events = manager.subscribe_all().await.unwrap();
    let started_at = Instant::now();
    let process = manager
        .spawn(binary("run-10s", "finite", mock_binary("run_10s")))
        .await
        .unwrap();

    wait_for_output(&mut events, OutputStream::Stdout, "started 10-second").await;
    let exited = wait_for_status(
        &manager,
        process.id,
        ProcessStatus::Exited,
        Duration::from_secs(12),
    )
    .await;
    assert!(started_at.elapsed() >= Duration::from_secs(10));
    assert_eq!(exited.last_exit.as_ref().unwrap().code, Some(0));
    wait_for_output(&mut events, OutputStream::Stdout, "completed 10-second").await;

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        manager.get(process.id).await.unwrap().unwrap().status,
        ProcessStatus::Exited
    );
    manager.shutdown_daemon().await.unwrap();
}

#[tokio::test]
async fn panic_is_failed_and_does_not_crash_the_daemon() {
    let (manager, _) = manager().await;
    let mut stdout_events = manager.subscribe_all().await.unwrap();
    let mut stderr_events = manager.subscribe_all().await.unwrap();
    let process = manager
        .spawn(binary("panic", "panic", mock_binary("panic_bot")))
        .await
        .unwrap();

    wait_for_output(
        &mut stdout_events,
        OutputStream::Stdout,
        "panic process started",
    )
    .await;
    wait_for_output(
        &mut stderr_events,
        OutputStream::Stderr,
        "intentional procmand test panic",
    )
    .await;
    let failed = wait_for_status(
        &manager,
        process.id,
        ProcessStatus::Failed,
        Duration::from_secs(3),
    )
    .await;
    assert!(!failed.last_exit.unwrap().success);

    // A successful request after the panic proves that only the bot process
    // failed; the daemon remains alive and responsive.
    assert_eq!(
        manager.list(ProcessFilter::default()).await.unwrap().len(),
        1
    );
    manager.shutdown_daemon().await.unwrap();
}
