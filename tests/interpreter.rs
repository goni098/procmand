#![cfg(unix)]

//! The `interpreter` field runs scripts that are not executable themselves:
//! the daemon launches `interpreter program args...` instead of `program
//! args...`, so a plain `.py` or `.sh` file (no shebang, no exec bit) works
//! as long as its interpreter is on the machine.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use procmand::{ClientOptions, OutputStream, ProcessManager, ProcessSpec, ProcessStatus};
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

/// A script fixture that is deliberately not executable — running it requires
/// the interpreter field, which is exactly what these tests exercise.
fn script(name: &str) -> PathBuf {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name);
    assert!(path.exists(), "missing script fixture: {}", path.display());
    path
}

async fn wait_for_exit(manager: &ProcessManager, id: procmand::ProcessId) -> procmand::ProcessInfo {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let info = manager.get(id).await.unwrap().unwrap();
            if !info.status.is_active() {
                return info;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("process did not exit")
}

#[tokio::test]
async fn runs_a_plain_script_through_its_interpreter() {
    let manager = manager().await;
    let process = manager
        .spawn(
            ProcessSpec::new("sh-script", script("echo_args.sh"))
                .interpreter("/bin/sh")
                .args(["--flag", "value"]),
        )
        .await
        .unwrap();

    let exited = wait_for_exit(&manager, process.id).await;
    assert_eq!(exited.status, ProcessStatus::Exited);
    assert!(exited.last_exit.unwrap().success);

    let logs = manager.logs(process.id, 10).await.unwrap();
    let expected = format!("sh-args: --flag value pid-env: {}", process.id);
    assert_eq!(logs, [(OutputStream::Stdout, expected)]);

    manager.shutdown_daemon().await.unwrap();
}

#[tokio::test]
async fn runs_a_python_script_when_python3_is_available() {
    let python3 = Command::new("python3")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success());
    if !python3 {
        eprintln!("skipping: python3 is not available");
        return;
    }

    let manager = manager().await;
    let process = manager
        .spawn(
            ProcessSpec::new("py-script", script("echo_args.py"))
                .interpreter("python3")
                .args(["--flag", "value"]),
        )
        .await
        .unwrap();

    let exited = wait_for_exit(&manager, process.id).await;
    assert_eq!(exited.status, ProcessStatus::Exited);
    assert!(exited.last_exit.unwrap().success);

    let logs = manager.logs(process.id, 10).await.unwrap();
    let expected = format!("py-args: --flag value pid-env: {}", process.id);
    assert_eq!(logs, [(OutputStream::Stdout, expected)]);

    manager.shutdown_daemon().await.unwrap();
}

#[tokio::test]
async fn rejects_an_empty_interpreter() {
    let manager = manager().await;
    let refused = manager
        .spawn(ProcessSpec::new("empty", script("echo_args.sh")).interpreter(""))
        .await
        .unwrap_err();
    assert!(
        matches!(&refused, procmand::Error::Daemon { code, .. } if code == "empty_interpreter"),
        "{refused}"
    );
    manager.shutdown_daemon().await.unwrap();
}
