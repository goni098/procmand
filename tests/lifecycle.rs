#![cfg(unix)]

use std::ffi::OsString;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

use std::collections::BTreeMap;

use procmand::{
    ClientOptions, OutputStream, ProcessEvent, ProcessFilter, ProcessManager, ProcessSpec,
    ProcessStatus,
};
use uuid::Uuid;

fn shell(name: &str, app: &str, script: &str) -> ProcessSpec {
    ProcessSpec::new(name, "/bin/sh")
        .label("app", app)
        .args(["-c", script])
        .stop_timeout(Duration::from_millis(500))
}

fn labels(
    entries: impl IntoIterator<Item = (&'static str, &'static str)>,
) -> BTreeMap<String, String> {
    entries
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect()
}

async fn manager() -> (ProcessManager, ClientOptions) {
    // Unix-domain socket paths are short on macOS (104 bytes), while TMPDIR is
    // commonly much longer than that.
    let socket_path = PathBuf::from("/tmp").join(format!("pm-{}.sock", Uuid::new_v4()));
    let options = ClientOptions { socket_path };
    start_daemon(&options);
    let manager = connect_when_ready(&options).await;
    (manager, options)
}

fn start_daemon(options: &ClientOptions) {
    let program = std::env::var_os("CARGO_BIN_EXE_procmand")
        .expect("Cargo did not provide the procmand binary path");
    let mut daemon = Command::new(program)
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

async fn wait_for_status(
    manager: &ProcessManager,
    id: procmand::ProcessId,
    expected: ProcessStatus,
) -> procmand::ProcessInfo {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let info = manager.get(id).await.unwrap().unwrap();
            if info.status == expected {
                return info;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("process did not reach expected state")
}

async fn wait_for_log_lines(manager: &ProcessManager, id: procmand::ProcessId, count: usize) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while manager.logs(id, 50).await.unwrap().len() < count {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("process did not write the expected log lines");
}

async fn wait_for_daemon_exit(options: &ClientOptions) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while options.socket_path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("daemon did not remove its socket");
}

#[tokio::test]
async fn client_is_isolated_from_daemon_and_processes() {
    let (first_client, options) = manager().await;
    let process = first_client
        .spawn(shell("isolated", "printer", "sleep 30"))
        .await
        .unwrap();

    drop(first_client);

    let second_client = ProcessManager::connect(options).await.unwrap();
    let processes = second_client.list(ProcessFilter::default()).await.unwrap();
    assert_eq!(processes.len(), 1);
    assert_eq!(processes[0].id, process.id);
    assert_eq!(processes[0].status, ProcessStatus::Running);

    second_client.shutdown_daemon().await.unwrap();
}

#[tokio::test]
async fn fresh_daemon_is_empty_after_the_previous_daemon_stops() {
    let (client, options) = manager().await;
    client
        .spawn(shell("temporary", "printer", "sleep 30"))
        .await
        .unwrap();
    client.shutdown_daemon().await.unwrap();
    wait_for_daemon_exit(&options).await;

    assert!(ProcessManager::connect(options.clone()).await.is_err());
    start_daemon(&options);
    let fresh = connect_when_ready(&options).await;
    assert!(
        fresh
            .list(ProcessFilter::default())
            .await
            .unwrap()
            .is_empty()
    );
    fresh.shutdown_daemon().await.unwrap();
}

#[tokio::test]
async fn spawn_at_dates_the_process_and_survives_a_restart() {
    let (manager, _) = manager().await;
    let before = chrono::Utc::now();
    let process = manager
        .spawn(shell("timestamped", "worker", "sleep 30"))
        .await
        .unwrap();

    assert!(process.spawn_at >= before);
    assert_eq!(
        manager.spec(process.id).await.unwrap().unwrap().spawn_at,
        process.spawn_at
    );

    manager.stop(process.id).await.unwrap();
    manager.start(process.id).await.unwrap();
    let running = wait_for_status(&manager, process.id, ProcessStatus::Running).await;

    // A start resets the child's own run timestamps; `spawn_at` dates the
    // process itself, so it stays put across as many restarts as it takes.
    assert_eq!(running.spawn_at, process.spawn_at);
    assert!(running.started_at.is_some_and(|at| at >= process.spawn_at));
    assert_eq!(running.exited_at, None);

    manager.shutdown_daemon().await.unwrap();
}

#[tokio::test]
async fn captures_output_and_does_not_restart_failed_process() {
    let (manager, _) = manager().await;
    let mut events = manager.subscribe_all().await.unwrap();
    let info = manager
        .spawn(shell(
            "failure",
            "printer",
            "printf 'hello\\n'; printf 'oops\\n' >&2; exit 7",
        ))
        .await
        .unwrap();

    let mut stdout = false;
    let mut stderr = false;
    tokio::time::timeout(Duration::from_secs(3), async {
        while !(stdout && stderr) {
            if let ProcessEvent::Output { stream, line, .. } = events.recv().await.unwrap() {
                stdout |= stream == OutputStream::Stdout && line == "hello";
                stderr |= stream == OutputStream::Stderr && line == "oops";
            }
        }
    })
    .await
    .unwrap();

    let failed = wait_for_status(&manager, info.id, ProcessStatus::Failed).await;
    assert_eq!(failed.labels, labels([("app", "printer")]));
    assert_eq!(failed.last_exit.unwrap().code, Some(7));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        manager.get(info.id).await.unwrap().unwrap().status,
        ProcessStatus::Failed
    );
    manager.shutdown_daemon().await.unwrap();
}

#[tokio::test]
async fn supports_explicit_lifecycle_and_metadata_filters() {
    let (manager, _) = manager().await;
    let one = manager
        .spawn(shell("shared-name", "printer", "sleep 30").label("env", "prod"))
        .await
        .unwrap();
    let two = manager
        .spawn(shell("shared-name", "worker", "sleep 30").label("env", "dev"))
        .await
        .unwrap();

    // Subset match: `one` carries two labels, filtering by either alone hits it.
    let by_env = manager
        .list(ProcessFilter {
            labels: labels([("env", "prod")]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(by_env.len(), 1);
    assert_eq!(by_env[0].id, one.id);

    let by_app = manager
        .list(ProcessFilter {
            labels: labels([("app", "worker")]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(by_app.len(), 1);
    assert_eq!(by_app[0].id, two.id);

    // Every filter entry must match: a combination present on no process
    // returns nothing, even though each half matches something.
    let mismatched = manager
        .list(ProcessFilter {
            labels: labels([("app", "printer"), ("env", "dev")]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(mismatched.is_empty());

    assert_eq!(
        manager.list(ProcessFilter::default()).await.unwrap().len(),
        2
    );

    let stopped = manager.stop(one.id).await.unwrap();
    assert_eq!(stopped.status, ProcessStatus::Stopped);

    let stopped_prod = manager
        .list(ProcessFilter {
            labels: labels([("env", "prod")]),
            status: Some(ProcessStatus::Stopped),
        })
        .await
        .unwrap();
    assert_eq!(stopped_prod.len(), 1);
    assert_eq!(stopped_prod[0].id, one.id);
    let running_prod = manager
        .list(ProcessFilter {
            labels: labels([("env", "prod")]),
            status: Some(ProcessStatus::Running),
        })
        .await
        .unwrap();
    assert!(running_prod.is_empty());

    let started = manager.start(one.id).await.unwrap();
    assert_eq!(started.status, ProcessStatus::Running);

    manager.shutdown_daemon().await.unwrap();
}

#[tokio::test]
async fn reconfigures_args_between_a_stop_and_the_next_start() {
    let (manager, _) = manager().await;
    let process = manager
        .spawn(shell("configurable", "worker", "echo run-1; sleep 30"))
        .await
        .unwrap();
    wait_for_log_lines(&manager, process.id, 1).await;

    let spec = manager.spec(process.id).await.unwrap().unwrap();
    assert_eq!(
        spec.args,
        ["-c", "echo run-1; sleep 30"].map(OsString::from)
    );

    // The running child already carries the old args, so an edit that would
    // silently disagree with it is refused rather than deferred.
    let refused = manager
        .set_args(process.id, ["-c", "echo run-2; sleep 30"])
        .await
        .unwrap_err();
    assert!(
        matches!(&refused, procmand::Error::Daemon { code, .. } if code == "active"),
        "{refused}"
    );

    manager.stop(process.id).await.unwrap();
    let spec = manager
        .set_args(process.id, ["-c", "echo run-2; sleep 30"])
        .await
        .unwrap();
    assert_eq!(
        spec.args,
        ["-c", "echo run-2; sleep 30"].map(OsString::from)
    );

    let restarted = manager.start(process.id).await.unwrap();
    assert_eq!(restarted.id, process.id);
    wait_for_log_lines(&manager, process.id, 2).await;
    // Same id, same log file: the edit reconfigures the process instead of
    // replacing it, so the previous run stays in its history.
    assert_eq!(
        manager.logs(process.id, 50).await.unwrap(),
        [
            (OutputStream::Stdout, "run-1".to_owned()),
            (OutputStream::Stdout, "run-2".to_owned()),
        ]
    );

    manager.shutdown_daemon().await.unwrap();
}

#[tokio::test]
async fn allows_duplicate_names_and_labels() {
    let (manager, _) = manager().await;
    let first = manager
        .spawn(shell("twin", "twin-app", "sleep 30"))
        .await
        .unwrap();
    let second = manager
        .spawn(shell("twin", "twin-app", "sleep 30"))
        .await
        .unwrap();
    assert_ne!(first.id, second.id);

    let twins = manager
        .list(ProcessFilter {
            labels: labels([("app", "twin-app")]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(twins.len(), 2);
    manager.shutdown_daemon().await.unwrap();
}

#[tokio::test]
async fn subscribe_streams_only_the_given_process() {
    let (manager, _) = manager().await;
    let noisy = manager
        .spawn(shell(
            "noisy",
            "printer",
            "while :; do echo noise; sleep 0.05; done",
        ))
        .await
        .unwrap();
    let target = manager
        .spawn(shell(
            "target",
            "printer",
            "while :; do echo target-line; sleep 0.05; done",
        ))
        .await
        .unwrap();

    let mut events = manager.subscribe(target.id).await.unwrap();
    // Stopping the noisy process broadcasts its status and exit events, all of
    // which the daemon must filter out of this subscription.
    manager.stop(noisy.id).await.unwrap();

    let mut received = 0;
    tokio::time::timeout(Duration::from_secs(3), async {
        while received < 5 {
            let event = events.recv().await.unwrap();
            assert_eq!(event.process_id(), Some(target.id));
            received += 1;
        }
    })
    .await
    .expect("did not receive events for the subscribed process");

    let unknown = manager.subscribe(procmand::ProcessId::new()).await;
    assert!(
        matches!(unknown, Err(procmand::Error::Daemon { ref code, .. }) if code == "not_found"),
        "expected a not_found daemon error, got: {unknown:?}"
    );

    manager.shutdown_daemon().await.unwrap();
}

#[tokio::test]
async fn replies_with_an_error_to_an_undecodable_request() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let (manager, options) = manager().await;
    let mut stream = tokio::net::UnixStream::connect(&options.socket_path)
        .await
        .unwrap();
    // Simulates a newer client whose request this daemon does not know.
    stream
        .write_all(b"{\"RequestFromTheFuture\":1}\n")
        .await
        .unwrap();
    let mut reply = String::new();
    BufReader::new(stream).read_line(&mut reply).await.unwrap();
    let reply: serde_json::Value = serde_json::from_str(&reply).unwrap();
    assert_eq!(reply["result"]["Err"]["code"], "protocol", "{reply}");

    manager.shutdown_daemon().await.unwrap();
}

#[tokio::test]
async fn stops_all_processes_at_once() {
    let (manager, _) = manager().await;
    let one = manager
        .spawn(shell("all-one", "printer", "sleep 30"))
        .await
        .unwrap();
    let two = manager
        .spawn(shell("all-two", "printer", "sleep 30"))
        .await
        .unwrap();

    let stopped = manager.stop_all().await.unwrap();
    assert_eq!(stopped.len(), 2);
    assert!(
        stopped
            .iter()
            .all(|process| process.status == ProcessStatus::Stopped)
    );
    for id in [one.id, two.id] {
        assert_eq!(
            manager.get(id).await.unwrap().unwrap().status,
            ProcessStatus::Stopped
        );
    }
    manager.shutdown_daemon().await.unwrap();
}

#[tokio::test]
async fn flushes_logs_per_process_and_for_everything() {
    let (manager, _) = manager().await;
    let one = manager
        .spawn(shell("flush-one", "printer", "printf 'a\\nb\\n'; sleep 30"))
        .await
        .unwrap();
    let two = manager
        .spawn(shell("flush-two", "printer", "printf 'c\\n'; sleep 30"))
        .await
        .unwrap();
    wait_for_log_lines(&manager, one.id, 2).await;
    wait_for_log_lines(&manager, two.id, 1).await;

    manager.flush(one.id).await.unwrap();
    assert!(manager.logs(one.id, 50).await.unwrap().is_empty());
    assert_eq!(manager.logs(two.id, 50).await.unwrap().len(), 1);

    // Appends keep landing in the truncated file, e.g. across a restart.
    manager.stop(one.id).await.unwrap();
    manager.start(one.id).await.unwrap();
    wait_for_log_lines(&manager, one.id, 2).await;

    manager.flush_all().await.unwrap();
    assert!(manager.logs(one.id, 50).await.unwrap().is_empty());
    assert!(manager.logs(two.id, 50).await.unwrap().is_empty());
    manager.shutdown_daemon().await.unwrap();
}

#[tokio::test]
async fn failed_spawn_does_not_leave_a_ghost_record() {
    let (manager, _) = manager().await;
    let result = manager
        .spawn(ProcessSpec::new("ghost", "/nonexistent/program"))
        .await;
    assert!(
        matches!(result, Err(procmand::Error::Daemon { ref code, .. }) if code == "spawn"),
        "expected a spawn daemon error, got: {result:?}"
    );
    assert!(
        manager
            .list(ProcessFilter::default())
            .await
            .unwrap()
            .is_empty(),
        "failed spawn left a record registered"
    );
    manager.shutdown_daemon().await.unwrap();
}

#[tokio::test]
async fn stop_kills_descendants_that_outlive_the_leader() {
    let (manager, _) = manager().await;
    let mut events = manager.subscribe_all().await.unwrap();
    // The leader execs into a plain sleep that dies on SIGTERM, while a
    // descendant in the same group ignores it.
    let process = manager
        .spawn(shell(
            "leaves-descendant",
            "printer",
            "( trap '' TERM; echo ready; while :; do sleep 0.2; done ) & exec sleep 30",
        ))
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if matches!(
                events.recv().await.unwrap(),
                ProcessEvent::Output { line, .. } if line == "ready"
            ) {
                return;
            }
        }
    })
    .await
    .expect("descendant did not become ready");

    let pid = manager.get(process.id).await.unwrap().unwrap().pid.unwrap();
    let stopped = manager.stop(process.id).await.unwrap();
    assert_eq!(stopped.status, ProcessStatus::Stopped);

    let survivors = Command::new("pgrep")
        .args(["-g", &pid.to_string()])
        .output()
        .unwrap();
    assert!(
        !survivors.status.success(),
        "process group {pid} still has members:\n{}",
        String::from_utf8_lossy(&survivors.stdout)
    );
    manager.shutdown_daemon().await.unwrap();
}

#[tokio::test]
async fn publishes_all_output_before_the_exit_event() {
    let (manager, _) = manager().await;
    let mut events = manager.subscribe_all().await.unwrap();
    manager
        .spawn(shell(
            "chatty",
            "printer",
            "i=0; while [ $i -lt 100 ]; do i=$((i+1)); echo line-$i; done",
        ))
        .await
        .unwrap();

    let mut lines = 0;
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match events.recv().await.unwrap() {
                ProcessEvent::Output { .. } => lines += 1,
                ProcessEvent::Exited { .. } => return,
                _ => {}
            }
        }
    })
    .await
    .expect("process did not exit");
    assert_eq!(lines, 100, "output events arrived after the exit event");
    manager.shutdown_daemon().await.unwrap();
}

#[tokio::test]
async fn sigterm_stops_the_daemon_and_its_processes() {
    let socket_path = PathBuf::from("/tmp").join(format!("pm-{}.sock", Uuid::new_v4()));
    let options = ClientOptions { socket_path };
    let program = std::env::var_os("CARGO_BIN_EXE_procmand")
        .expect("Cargo did not provide the procmand binary path");
    let mut daemon = Command::new(program)
        .env("PROCMAND_INTERNAL_DAEMON", "1")
        .env("PROCMAND_SOCKET", &options.socket_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let manager = connect_when_ready(&options).await;
    let process = manager
        .spawn(shell("term-victim", "printer", "sleep 30"))
        .await
        .unwrap();
    let bot_pid = process.pid.unwrap();

    let killed = Command::new("kill")
        .args(["-TERM", &daemon.id().to_string()])
        .status()
        .unwrap();
    assert!(killed.success());
    wait_for_daemon_exit(&options).await;
    let _ = daemon.wait();

    let survivors = Command::new("pgrep")
        .args(["-g", &bot_pid.to_string()])
        .output()
        .unwrap();
    assert!(
        !survivors.status.success(),
        "bot group {bot_pid} survived the daemon's SIGTERM:\n{}",
        String::from_utf8_lossy(&survivors.stdout)
    );
}

#[tokio::test]
async fn refuses_to_replace_a_listening_but_unresponsive_daemon() {
    let socket_path = PathBuf::from("/tmp").join(format!("pm-{}.sock", Uuid::new_v4()));
    // A listener that accepts (via its backlog) but never replies simulates a
    // wedged daemon that still owns its processes.
    let _wedged = tokio::net::UnixListener::bind(&socket_path).unwrap();

    let error = procmand::run_daemon(procmand::DaemonOptions {
        socket_path: socket_path.clone(),
    })
    .await
    .unwrap_err();

    assert!(
        matches!(error, procmand::Error::DaemonUnresponsive(_)),
        "expected DaemonUnresponsive, got: {error:?}"
    );
    // The wedged daemon's socket must be left in place, not stolen.
    assert!(socket_path.exists());
    let _ = std::fs::remove_file(&socket_path);
}

#[tokio::test]
async fn daemon_creates_owner_only_socket_and_log_directories() {
    use std::os::unix::fs::PermissionsExt;

    let dir = PathBuf::from("/tmp").join(format!("pm-dir-{}", Uuid::new_v4()));
    let options = ClientOptions {
        socket_path: dir.join("procmand.sock"),
    };
    start_daemon(&options);
    let manager = connect_when_ready(&options).await;

    let mode = |path: &std::path::Path| std::fs::metadata(path).unwrap().permissions().mode();
    assert_eq!(mode(&dir) & 0o777, 0o700, "socket dir is not owner-only");
    assert_eq!(
        mode(&dir.join("logs")) & 0o777,
        0o700,
        "log dir is not owner-only"
    );

    manager.shutdown_daemon().await.unwrap();
    wait_for_daemon_exit(&options).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn stop_escalates_to_sigkill_after_the_timeout() {
    let (manager, _) = manager().await;
    let mut events = manager.subscribe_all().await.unwrap();
    let process = manager
        .spawn(
            shell(
                "ignores-term",
                "printer",
                "trap '' TERM; echo ready; while :; do sleep 1; done",
            )
            .stop_timeout(Duration::from_millis(50)),
        )
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if matches!(
                events.recv().await.unwrap(),
                ProcessEvent::Output { line, .. } if line == "ready"
            ) {
                return;
            }
        }
    })
    .await
    .expect("child did not become ready");

    let stopped = manager.stop(process.id).await.unwrap();
    assert_eq!(stopped.status, ProcessStatus::Stopped);
    assert_eq!(stopped.last_exit.unwrap().signal, Some(9));
    manager.shutdown_daemon().await.unwrap();
}
