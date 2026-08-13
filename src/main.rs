use std::ffi::OsString;
use std::io::{self, IsTerminal, Write};
use std::process::{Command, Stdio};
use std::time::Duration;

use chrono::{DateTime, Utc};
use clap::{Parser, Subcommand};
use procmand::{
    ClientOptions, DaemonOptions, ProcessEvent, ProcessFilter, ProcessId, ProcessInfo,
    ProcessManager, ProcessStatus, run_daemon,
};

#[derive(Parser)]
#[command(name = "procmand", about = "Manage isolated child processes")]
struct Cli {
    #[command(subcommand)]
    command: CommandName,
}

#[derive(Subcommand)]
enum CommandName {
    /// Start the process-manager daemon.
    D,
    /// List managed processes.
    Ls {
        /// Continuously refresh until Ctrl-C.
        #[arg(short, long)]
        watch: bool,
        /// Only processes carrying this label; repeatable, e.g.
        /// `--label app=indexer --label env=prod`.
        #[arg(long = "label", value_name = "KEY=VALUE", value_parser = parse_label)]
        labels: Vec<(String, String)>,
        /// Only processes in this status (starting|running|stopping|stopped|exited|failed).
        #[arg(long)]
        status: Option<ProcessStatus>,
    },
    /// Start a stopped, exited, or failed process again.
    Start {
        /// Process id (full UUID or unique prefix).
        id: String,
    },
    /// Stop a running process and its descendants.
    Stop {
        /// Process id (full UUID or unique prefix).
        #[arg(required_unless_present = "all", conflicts_with = "all")]
        id: Option<String>,
        /// Stop every managed process.
        #[arg(long)]
        all: bool,
    },
    /// Remove an inactive process from the registry.
    Rm {
        /// Process id (full UUID or unique prefix).
        id: String,
    },
    /// Show the details of one process, including the args it starts with.
    Get {
        /// Process id (full UUID or unique prefix).
        id: String,
    },
    /// Replace the args an inactive process starts with.
    ///
    /// Reconfiguring a process is `stop`, `set`, `start`: the id, the log file,
    /// and the exit history survive the edit. Pass the new args after `--`:
    /// `procmand set 1a2b -- --rpc-url https://rpc --slippage 1`.
    Set {
        /// Process id (full UUID or unique prefix).
        id: String,
        /// The complete new argument list; empty clears the args.
        #[arg(last = true)]
        args: Vec<String>,
    },
    /// Print the persisted log tail of a process.
    Logs {
        /// Process id (full UUID or unique prefix).
        id: String,
        /// Number of lines to print (the daemon caps this at 1000).
        #[arg(short = 'n', long, default_value_t = 50)]
        lines: u32,
        /// Keep streaming new output until Ctrl-C.
        #[arg(short, long)]
        follow: bool,
    },
    /// Empty the persisted logs of a process.
    Flush {
        /// Process id (full UUID or unique prefix).
        #[arg(required_unless_present = "all", conflicts_with = "all")]
        id: Option<String>,
        /// Flush the logs of every managed process.
        #[arg(long)]
        all: bool,
    },
    /// Check whether the daemon is running.
    Status,
    /// Stop all processes and shut down the daemon.
    Shutdown,
}

#[tokio::main]
async fn main() {
    if std::env::var_os("PROCMAND_INTERNAL_DAEMON").is_some() {
        finish(daemon().await);
        return;
    }

    let result = match Cli::parse().command {
        CommandName::D => start_daemon().await,
        CommandName::Ls {
            watch,
            labels,
            status,
        } => list(watch, labels, status).await,
        CommandName::Start { id } => start(&id).await,
        CommandName::Stop { id, all } => stop(id.as_deref(), all).await,
        CommandName::Rm { id } => remove(&id).await,
        CommandName::Get { id } => get(&id).await,
        CommandName::Set { id, args } => set(&id, args).await,
        CommandName::Logs { id, lines, follow } => logs(&id, lines, follow).await,
        CommandName::Flush { id, all } => flush(id.as_deref(), all).await,
        CommandName::Status => status_daemon().await,
        CommandName::Shutdown => shutdown().await,
    };

    finish(result);
}

fn finish(result: procmand::Result<()>) {
    if let Err(error) = result {
        eprintln!("procmand: {error}");
        std::process::exit(1);
    }
}

async fn connect() -> procmand::Result<ProcessManager> {
    ProcessManager::connect(ClientOptions::default()).await
}

async fn start_daemon() -> procmand::Result<()> {
    let options = ClientOptions::default();
    if ProcessManager::connect(options.clone()).await.is_ok() {
        print_line("procmand daemon is already running")?;
        return Ok(());
    }

    let program = std::env::current_exe()?;
    let mut daemon = Command::new(&program)
        .env("PROCMAND_INTERNAL_DAEMON", "1")
        .env("PROCMAND_SOCKET", &options.socket_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|source| procmand::Error::DaemonStart {
            program: program.display().to_string(),
            source,
        })?;
    std::thread::spawn(move || {
        let _ = daemon.wait();
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        match ProcessManager::connect(options.clone()).await {
            Ok(_) => {
                print_line("procmand daemon started")?;
                return Ok(());
            }
            Err(error) if tokio::time::Instant::now() >= deadline => return Err(error),
            Err(_) => tokio::time::sleep(Duration::from_millis(25)).await,
        }
    }
}

async fn daemon() -> procmand::Result<()> {
    #[cfg(unix)]
    let _ = nix::unistd::setsid();
    run_daemon(DaemonOptions {
        socket_path: ClientOptions::default().socket_path,
    })
    .await
}

fn parse_label(value: &str) -> Result<(String, String), String> {
    value
        .split_once('=')
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .ok_or_else(|| format!("expected KEY=VALUE, got '{value}'"))
}

async fn list(
    watch: bool,
    labels: Vec<(String, String)>,
    status: Option<ProcessStatus>,
) -> procmand::Result<()> {
    let filter = ProcessFilter {
        labels: labels.into_iter().collect(),
        status,
    };
    let manager = connect().await?;
    if !watch {
        let processes = manager.list(filter).await?;
        print_processes(&processes, false)?;
        return Ok(());
    }

    let mut refresh = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            _ = refresh.tick() => {
                let processes = manager.list(filter.clone()).await?;
                print_processes(&processes, true)?;
            }
            signal = tokio::signal::ctrl_c() => {
                signal?;
                return Ok(());
            }
        }
    }
}

async fn start(id: &str) -> procmand::Result<()> {
    let manager = connect().await?;
    let id = resolve_id(&manager, id).await?;
    let info = manager.start(id).await?;
    print_line(&format!(
        "{} ({}) is {}",
        info.name,
        id,
        status(info.status)
    ))?;
    Ok(())
}

async fn stop(id: Option<&str>, all: bool) -> procmand::Result<()> {
    let manager = connect().await?;
    if all {
        let stopped = manager.stop_all().await?;
        if stopped.is_empty() {
            print_line("no processes to stop")?;
        }
        for info in stopped {
            print_line(&format!(
                "{} ({}) is {}",
                info.name,
                info.id,
                status(info.status)
            ))?;
        }
        return Ok(());
    }
    let id = id.expect("clap requires an id unless --all is present");
    let id = resolve_id(&manager, id).await?;
    let info = manager.stop(id).await?;
    print_line(&format!(
        "{} ({}) is {}",
        info.name,
        id,
        status(info.status)
    ))?;
    Ok(())
}

async fn flush(id: Option<&str>, all: bool) -> procmand::Result<()> {
    let manager = connect().await?;
    if all {
        manager.flush_all().await?;
        print_line("flushed all logs")?;
        return Ok(());
    }
    let id = id.expect("clap requires an id unless --all is present");
    let id = resolve_id(&manager, id).await?;
    manager.flush(id).await?;
    print_line(&format!("flushed logs of {id}"))?;
    Ok(())
}

async fn remove(id: &str) -> procmand::Result<()> {
    let manager = connect().await?;
    let id = resolve_id(&manager, id).await?;
    manager.remove(id).await?;
    print_line(&format!("removed {id}"))?;
    Ok(())
}

async fn get(id: &str) -> procmand::Result<()> {
    let manager = connect().await?;
    let id = resolve_id(&manager, id).await?;
    let info = manager
        .get(id)
        .await?
        .ok_or_else(|| invalid_input(format!("unknown process: {id}")))?;
    let spec = manager
        .spec(id)
        .await?
        .ok_or_else(|| invalid_input(format!("unknown process: {id}")))?;

    let stdout = io::stdout();
    let mut stdout = stdout.lock();
    let opt = |value: Option<String>| value.unwrap_or_else(|| "-".to_owned());
    writeln!(stdout, "{:<12} {}", "id:", info.id)?;
    writeln!(stdout, "{:<12} {}", "name:", info.name)?;
    print_labels(&mut stdout, &info.labels)?;
    writeln!(stdout, "{:<12} {}", "status:", status(info.status))?;
    writeln!(
        stdout,
        "{:<12} {}",
        "pid:",
        opt(info.pid.map(|pid| pid.to_string()))
    )?;
    writeln!(stdout, "{:<12} {}", "spawn at:", info.spawn_at.to_rfc3339())?;
    writeln!(
        stdout,
        "{:<12} {}",
        "started at:",
        opt(info.started_at.map(|at| at.to_rfc3339()))
    )?;
    writeln!(
        stdout,
        "{:<12} {}",
        "exited at:",
        opt(info.exited_at.map(|at| at.to_rfc3339()))
    )?;
    let last_exit = info.last_exit.map(|exit| {
        format!(
            "code={} signal={} success={}",
            opt(exit.code.map(|code| code.to_string())),
            opt(exit.signal.map(|signal| signal.to_string())),
            exit.success,
        )
    });
    writeln!(stdout, "{:<12} {}", "last exit:", opt(last_exit))?;
    writeln!(stdout, "{:<12} {}", "program:", spec.program.display())?;
    writeln!(
        stdout,
        "{:<12} {}",
        "interpreter:",
        opt(spec
            .interpreter
            .map(|interpreter| interpreter.display().to_string()))
    )?;
    print_args(&mut stdout, &spec.args)?;
    stdout.flush()?;
    Ok(())
}

async fn set(id: &str, args: Vec<String>) -> procmand::Result<()> {
    let manager = connect().await?;
    let id = resolve_id(&manager, id).await?;
    let spec = manager.set_args(id, args).await?;

    let stdout = io::stdout();
    let mut stdout = stdout.lock();
    writeln!(stdout, "{} ({}) now starts with:", spec.name, id)?;
    print_args(&mut stdout, &spec.args)?;
    stdout.flush()?;
    Ok(())
}

/// Render the labels one per line:
///
/// ```text
/// labels:      app: indexer
///              env: prod
/// ```
fn print_labels(
    stdout: &mut impl Write,
    labels: &std::collections::BTreeMap<String, String>,
) -> io::Result<()> {
    if labels.is_empty() {
        return writeln!(stdout, "{:<12} -", "labels:");
    }
    for (index, (key, value)) in labels.iter().enumerate() {
        let label = if index == 0 { "labels:" } else { "" };
        writeln!(stdout, "{label:<12} {key}: {value}")?;
    }
    Ok(())
}

/// Render the args as the options they set, one per line:
///
/// ```text
/// args:        rpc_url: https://rpc
///              slippage: 1
/// ```
fn print_args(stdout: &mut impl Write, args: &[OsString]) -> io::Result<()> {
    let options = procmand::options(args);
    if options.is_empty() {
        return writeln!(stdout, "{:<12} -", "args:");
    }
    for (index, (option, value)) in options.iter().enumerate() {
        let label = if index == 0 { "args:" } else { "" };
        writeln!(stdout, "{label:<12} {option}: {value}")?;
    }
    Ok(())
}

async fn logs(id: &str, lines: u32, follow: bool) -> procmand::Result<()> {
    let manager = connect().await?;
    let id = resolve_id(&manager, id).await?;
    if !follow {
        for (_stream, line) in manager.logs(id, lines).await? {
            print_line(&line)?;
        }
        return Ok(());
    }

    // Subscribe before fetching the tail so no line emitted in between is
    // lost; a line in that window may instead print twice (once from the
    // tail, once live) — for logs, duplication beats loss.
    let mut events = manager.subscribe(id).await?;
    for (_stream, line) in manager.logs(id, lines).await? {
        print_line(&line)?;
    }

    loop {
        tokio::select! {
            event = events.recv() => {
                let Some(event) = event else { return Ok(()) };
                match event {
                    ProcessEvent::Output { line, .. } => print_line(&line)?,
                    ProcessEvent::StatusChanged { process } => {
                        print_line(&format!(
                            "{} --  status: {}",
                            Utc::now().format(TIME_FORMAT),
                            status(process.status)
                        ))?;
                    }
                    ProcessEvent::Exited { exit, .. } => {
                        print_line(&format!(
                            "{} --  exited: code={} signal={} success={}",
                            exit.at.format(TIME_FORMAT),
                            exit.code.map_or_else(|| "-".to_owned(), |code| code.to_string()),
                            exit.signal.map_or_else(|| "-".to_owned(), |signal| signal.to_string()),
                            exit.success,
                        ))?;
                    }
                    ProcessEvent::Lagged { missed } => {
                        print_line(&format!(
                            "{} --  lagged: {missed} events missed",
                            Utc::now().format(TIME_FORMAT),
                        ))?;
                    }
                }
            }
            signal = tokio::signal::ctrl_c() => {
                signal?;
                return Ok(());
            }
        }
    }
}

async fn status_daemon() -> procmand::Result<()> {
    match connect().await {
        Ok(_) => print_line("procmand daemon is running")?,
        Err(_) => {
            print_line("procmand daemon is not running")?;
            std::process::exit(1);
        }
    }
    Ok(())
}

async fn shutdown() -> procmand::Result<()> {
    let options = ClientOptions::default();
    let manager = ProcessManager::connect(options.clone()).await?;
    manager.shutdown_daemon().await?;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while options.socket_path.exists() {
        if tokio::time::Instant::now() >= deadline {
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "daemon acknowledged shutdown but its socket still exists",
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    print_line("procmand daemon stopped")?;
    Ok(())
}

/// Resolve a CLI-supplied id: a full UUID, or a unique prefix of one as shown
/// in the `ls` table.
async fn resolve_id(manager: &ProcessManager, needle: &str) -> procmand::Result<ProcessId> {
    if let Ok(id) = needle.parse::<ProcessId>() {
        return Ok(id);
    }
    if needle.is_empty() {
        return Err(invalid_input("process id must not be empty".to_owned()));
    }
    let processes = manager.list(ProcessFilter::default()).await?;
    let mut matches = processes
        .iter()
        .filter(|process| process.id.to_string().starts_with(needle));
    match (matches.next(), matches.next()) {
        (Some(process), None) => Ok(process.id),
        (None, _) => Err(invalid_input(format!("no process id matches '{needle}'"))),
        (Some(_), Some(_)) => Err(invalid_input(format!(
            "process id prefix '{needle}' is ambiguous"
        ))),
    }
}

fn invalid_input(message: String) -> procmand::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidInput, message).into()
}

const TIME_FORMAT: &str = "%Y-%m-%d %H:%M:%S";

fn print_processes(processes: &[ProcessInfo], clear: bool) -> io::Result<()> {
    let stdout = io::stdout();
    let clear = clear && stdout.is_terminal();
    let mut stdout = stdout.lock();
    if clear {
        write!(stdout, "\x1b[2J\x1b[H")?;
    }
    // Timestamps are UTC, like every other time procmand prints.
    writeln!(
        stdout,
        "{:<8} {:<18} {:<24} {:>7} {:<8} {:>6} {:<14} {:<14} EXITED",
        "ID", "NAME", "LABELS", "PID", "STATUS", "UPTIME", "SPAWNED", "STARTED",
    )?;
    for process in processes {
        let id = process.id.to_string();
        writeln!(
            stdout,
            "{:<8} {:<18} {:<24} {:>7} {:<8} {:>6} {:<14} {:<14} {}",
            &id[..8],
            truncate(&process.name, 18),
            truncate(&render_labels(&process.labels), 24),
            process
                .pid
                .map(|pid| pid.to_string())
                .unwrap_or_else(|| "-".to_owned()),
            status(process.status),
            uptime(process),
            stamp(process.spawn_at),
            optional_stamp(process.started_at),
            optional_stamp(process.exited_at),
        )?;
    }
    stdout.flush()
}

fn render_labels(labels: &std::collections::BTreeMap<String, String>) -> String {
    if labels.is_empty() {
        return "-".to_owned();
    }
    labels
        .iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join(",")
}

fn print_line(line: &str) -> io::Result<()> {
    let stdout = io::stdout();
    let mut stdout = stdout.lock();
    writeln!(stdout, "{line}")?;
    stdout.flush()
}

fn status(status: ProcessStatus) -> &'static str {
    match status {
        ProcessStatus::Starting => "starting",
        ProcessStatus::Running => "online",
        ProcessStatus::Stopping => "stopping",
        ProcessStatus::Stopped => "stopped",
        ProcessStatus::Exited => "exited",
        ProcessStatus::Failed => "failed",
    }
}

fn uptime(process: &ProcessInfo) -> String {
    if process.status != ProcessStatus::Running {
        return "-".to_owned();
    }
    let seconds = process
        .started_at
        .map(|started| (Utc::now() - started).num_seconds().max(0))
        .unwrap_or(0);
    if seconds >= 3_600 {
        format!("{}h", seconds / 3_600)
    } else if seconds >= 60 {
        format!("{}m", seconds / 60)
    } else {
        format!("{seconds}s")
    }
}

/// A timestamp as the `ls` table shows it: UTC, seconds, no year — enough to
/// tell two runs apart without spending 25 columns on an RFC 3339 string.
fn stamp(at: DateTime<Utc>) -> String {
    at.format("%m-%d %H:%M:%S").to_string()
}

fn optional_stamp(at: Option<DateTime<Utc>>) -> String {
    at.map(stamp).unwrap_or_else(|| "-".to_owned())
}

fn truncate(value: &str, width: usize) -> String {
    let mut chars = value.chars();
    let truncated: String = chars.by_ref().take(width).collect();
    if chars.next().is_some() && width > 1 {
        format!("{}…", truncated.chars().take(width - 1).collect::<String>())
    } else {
        truncated
    }
}
