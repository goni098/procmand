#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::Duration;

use procmand::{BotKind, ClientOptions, ProcessManager, ProcessSpec};
use uuid::Uuid;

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

fn cli(socket_path: &Path, args: &[&str]) -> Output {
    Command::new(cargo_binary("procmand"))
        .args(args)
        .env("PROCMAND_SOCKET", socket_path)
        .output()
        .unwrap()
}

fn stdout_of(output: &Output) -> String {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

#[tokio::test]
async fn cli_starts_lists_and_shuts_down_daemon() {
    let socket_path = PathBuf::from("/tmp").join(format!("pm-{}.sock", Uuid::new_v4()));
    let output = Command::new(cargo_binary("procmand"))
        .arg("status")
        .env("PROCMAND_SOCKET", &socket_path)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stdout).contains("not running"));

    let output = Command::new(cargo_binary("procmand"))
        .arg("d")
        .env("PROCMAND_SOCKET", &socket_path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("procmand daemon started"));

    let output = Command::new(cargo_binary("procmand"))
        .arg("status")
        .env("PROCMAND_SOCKET", &socket_path)
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("daemon is running"));

    let manager = ProcessManager::connect(ClientOptions {
        socket_path: socket_path.clone(),
    })
    .await
    .unwrap();
    let process = manager
        .spawn(ProcessSpec::new(
            "cli-visible-bot",
            987,
            BotKind::new("cli-kind").unwrap(),
            8453,
            mock_binary("loop_forever"),
        ))
        .await
        .unwrap();

    let output = Command::new(cargo_binary("procmand"))
        .arg("ls")
        .env("PROCMAND_SOCKET", &socket_path)
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("cli-visible-bot"));

    let mut list = Command::new(cargo_binary("procmand"))
        .args(["ls", "--watch"])
        .env("PROCMAND_SOCKET", &socket_path)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(150));
    list.kill().unwrap();
    let output = list.wait_with_output().unwrap();
    let table = String::from_utf8(output.stdout).unwrap();
    assert!(table.contains("cli-visible-bot"));
    assert!(table.contains("cli-kind"));
    assert!(table.contains("987"));
    assert!(table.contains("online"));
    assert!(table.contains(&process.id.to_string()[..8]));
    assert!(table.contains("8453"), "{table}");
    // A live process shows when it was spawned and when its child started, and
    // leaves the exit column empty.
    let spawned = process.spawn_at.format("%m-%d %H:%M:%S").to_string();
    assert!(table.contains(&spawned), "{table}");
    let started = process.started_at.unwrap().format("%m-%d %H:%M:%S");
    assert!(table.contains(&started.to_string()), "{table}");
    let row = table
        .lines()
        .rev()
        .find(|line| line.contains("cli-visible-bot"))
        .unwrap();
    assert!(row.trim_end().ends_with('-'), "{row}");

    let output = Command::new(cargo_binary("procmand"))
        .arg("shutdown")
        .env("PROCMAND_SOCKET", &socket_path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("procmand daemon stopped"));
    let output = Command::new(cargo_binary("procmand"))
        .arg("status")
        .env("PROCMAND_SOCKET", &socket_path)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stdout).contains("not running"));
    assert!(
        ProcessManager::connect(ClientOptions { socket_path })
            .await
            .is_err()
    );
}

#[tokio::test]
async fn cli_stops_all_and_flushes_logs() {
    let socket_path = PathBuf::from("/tmp").join(format!("pm-{}.sock", Uuid::new_v4()));
    stdout_of(&cli(&socket_path, &["d"]));

    let manager = ProcessManager::connect(ClientOptions {
        socket_path: socket_path.clone(),
    })
    .await
    .unwrap();
    let spawn = |name: &str| {
        ProcessSpec::new(
            name,
            1,
            BotKind::new("cli-kind").unwrap(),
            -1,
            mock_binary("loop_forever"),
        )
        .stop_timeout(Duration::from_millis(500))
    };
    let one = manager.spawn(spawn("all-one")).await.unwrap();
    let two = manager.spawn(spawn("all-two")).await.unwrap();
    for id in [one.id, two.id] {
        tokio::time::timeout(Duration::from_secs(3), async {
            while manager.logs(id, 1).await.unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("process did not write log lines");
    }

    let stopped = stdout_of(&cli(&socket_path, &["stop", "--all"]));
    assert!(
        stopped.contains("all-one") && stopped.contains("all-two"),
        "{stopped}"
    );
    assert!(stopped.contains("is stopped"), "{stopped}");

    let one_id = one.id.to_string();
    stdout_of(&cli(&socket_path, &["flush", &one_id[..8]]));
    assert!(manager.logs(one.id, 10).await.unwrap().is_empty());
    assert!(!manager.logs(two.id, 10).await.unwrap().is_empty());

    stdout_of(&cli(&socket_path, &["flush", "--all"]));
    assert!(manager.logs(two.id, 10).await.unwrap().is_empty());

    stdout_of(&cli(&socket_path, &["shutdown"]));
}

#[tokio::test]
async fn cli_shows_and_overrides_process_args() {
    let socket_path = PathBuf::from("/tmp").join(format!("pm-{}.sock", Uuid::new_v4()));
    stdout_of(&cli(&socket_path, &["d"]));

    let manager = ProcessManager::connect(ClientOptions {
        socket_path: socket_path.clone(),
    })
    .await
    .unwrap();
    let process = manager
        .spawn(
            ProcessSpec::new(
                "arg-bot",
                42,
                BotKind::new("cli-kind").unwrap(),
                -1,
                mock_binary("loop_forever"),
            )
            .args(["--rpc-url", "https://rpc.example", "--slippage", "1"])
            .stop_timeout(Duration::from_millis(500)),
        )
        .await
        .unwrap();
    let id = process.id.to_string();
    let prefix = &id[..8];

    let detail = stdout_of(&cli(&socket_path, &["get", prefix]));
    let args: Vec<&str> = detail
        .lines()
        .skip_while(|line| !line.starts_with("args:"))
        .map(|line| line.trim_start_matches("args:").trim())
        .collect();
    assert_eq!(args, ["rpc_url: https://rpc.example", "slippage: 1"]);

    let refused = cli(&socket_path, &["set", prefix, "--", "--slippage", "2"]);
    assert_eq!(refused.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&refused.stderr).contains("is active"));

    stdout_of(&cli(&socket_path, &["stop", prefix]));
    let updated = stdout_of(&cli(
        &socket_path,
        &[
            "set",
            prefix,
            "--",
            "--rpc-url",
            "https://rpc.other",
            "--slippage",
            "2",
        ],
    ));
    assert!(updated.contains("rpc_url: https://rpc.other"), "{updated}");

    let detail = stdout_of(&cli(&socket_path, &["get", prefix]));
    assert!(detail.contains("slippage: 2"), "{detail}");
    assert!(!detail.contains("rpc.example"), "{detail}");

    stdout_of(&cli(&socket_path, &["shutdown"]));
}

#[tokio::test]
async fn cli_drives_the_full_process_lifecycle() {
    let socket_path = PathBuf::from("/tmp").join(format!("pm-{}.sock", Uuid::new_v4()));
    stdout_of(&cli(&socket_path, &["d"]));

    let manager = ProcessManager::connect(ClientOptions {
        socket_path: socket_path.clone(),
    })
    .await
    .unwrap();
    let process = manager
        .spawn(
            ProcessSpec::new(
                "cli-bot",
                42,
                BotKind::new("cli-kind").unwrap(),
                -1,
                mock_binary("loop_forever"),
            )
            .stop_timeout(Duration::from_millis(500)),
        )
        .await
        .unwrap();
    let id = process.id.to_string();
    let prefix = &id[..8];

    tokio::time::timeout(Duration::from_secs(3), async {
        while manager.logs(process.id, 3).await.unwrap().len() < 3 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("process did not write log lines");

    let logs = stdout_of(&cli(&socket_path, &["logs", prefix, "-n", "2"]));
    assert_eq!(logs.lines().count(), 2);
    assert!(logs.contains("stdout tick") || logs.contains("stderr tick"));

    let mut follow = Command::new(cargo_binary("procmand"))
        .args(["logs", prefix, "--follow", "-n", "0"])
        .env("PROCMAND_SOCKET", &socket_path)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(400));
    follow.kill().unwrap();
    let streamed = String::from_utf8(follow.wait_with_output().unwrap().stdout).unwrap();
    assert!(streamed.contains("stdout tick"), "{streamed}");

    let detail = stdout_of(&cli(&socket_path, &["get", prefix]));
    assert!(detail.contains(&id));
    assert!(detail.contains("cli-bot"));
    assert!(detail.contains("online"));

    let stopped = stdout_of(&cli(&socket_path, &["stop", prefix]));
    assert!(stopped.contains("is stopped"));
    let by_status = stdout_of(&cli(&socket_path, &["ls", "--status", "stopped"]));
    assert!(by_status.contains("cli-bot"));
    let other_owner = stdout_of(&cli(&socket_path, &["ls", "--owner", "999"]));
    assert!(!other_owner.contains("cli-bot"));

    let started = stdout_of(&cli(&socket_path, &["start", prefix]));
    assert!(started.contains("is online"));

    let unknown = cli(&socket_path, &["get", "ffffffff"]);
    assert_eq!(unknown.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&unknown.stderr).contains("no process id matches"));

    stdout_of(&cli(&socket_path, &["stop", prefix]));
    let removed = stdout_of(&cli(&socket_path, &["rm", prefix]));
    assert!(removed.contains("removed"));
    let table = stdout_of(&cli(&socket_path, &["ls"]));
    assert!(!table.contains("cli-bot"));

    stdout_of(&cli(&socket_path, &["shutdown"]));
}
