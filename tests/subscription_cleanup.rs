#![cfg(unix)]

//! Subscriptions must release their socket the moment the subscriber drops its
//! receiver, even while the process is silent.
//!
//! This lives in its own test binary on purpose. It measures the open file
//! descriptors of the whole process, so any test running beside it in the same
//! binary would allocate sockets into the same fd table and make the
//! measurement meaningless. Cargo gives each integration test file its own
//! process, which keeps the count quiet.

use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

use procmand::{BotKind, ClientOptions, ProcessManager, ProcessSpec, ProcessStatus};
use uuid::Uuid;

async fn manager() -> ProcessManager {
    // Unix-domain socket paths are short on macOS (104 bytes), while TMPDIR is
    // commonly much longer than that.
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
    std::thread::spawn(move || {
        let _ = daemon.wait();
    });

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

/// Open file descriptors of this process — each live subscription holds one
/// unix socket, so this counts subscriptions that were never cleaned up.
fn open_fds() -> usize {
    let dir = if PathBuf::from("/proc/self/fd").exists() {
        "/proc/self/fd"
    } else {
        "/dev/fd"
    };
    std::fs::read_dir(dir).unwrap().count()
}

#[tokio::test]
async fn dropping_a_subscriber_releases_its_socket() {
    let manager = manager().await;

    // A silent process. It emits no events, so a forwarding task parked on the
    // socket has nothing to wake it up — the case where a subscription that
    // ignores the dropped receiver would be held open forever.
    let spec = ProcessSpec::new("quiet", 7, BotKind::new("sol-vol").unwrap(), -1, "/bin/sh")
        .args(["-c", "sleep 30"])
        .stop_timeout(Duration::from_millis(500));
    let process = manager.spawn(spec).await.unwrap();

    tokio::time::timeout(Duration::from_secs(3), async {
        while manager.get(process.id).await.unwrap().unwrap().status != ProcessStatus::Running {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("process did not start");

    // Warm up, so any fd the first subscription allocates is already accounted
    // for and gets reused by the ones that follow.
    drop(manager.subscribe(process.id).await.unwrap());
    tokio::time::sleep(Duration::from_millis(200)).await;

    let before = open_fds();

    for _ in 0..20 {
        drop(manager.subscribe(process.id).await.unwrap());
    }
    tokio::time::sleep(Duration::from_millis(500)).await;

    let after = open_fds();
    manager.stop(process.id).await.unwrap();
    manager.shutdown_daemon().await.unwrap();

    assert!(
        after <= before + 2,
        "dropped subscriptions leaked sockets: {before} fds before, {after} after"
    );
}
