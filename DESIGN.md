# procmand design

## Goal

`procmand` is a PM2-style process manager for Unix. An application uses the
`procmand` crate only as a client, while a separately started `procmand`
daemon process owns and monitors the managed OS processes. Applications never
launch the daemon implicitly.

Every managed process carries free-form metadata:

- `labels`: a `key -> value` map the application chooses (e.g. `app=indexer`,
  `env=prod`), used for listing and filtering.

The application, daemon, and children are isolated OS processes:

```text
application using procmand
          |
          | JSON over Unix socket
          v
      procmand daemon
        |-- child process A
        |-- child process B
        `-- child process C
```

Dropping or crashing the application does not destroy the daemon registry or
the children. A different application process can connect to the same daemon
and see the same list. Process definitions and runtime state are not
persisted, so a machine restart or daemon shutdown destroys the registry and a
newly started daemon returns an empty list. Process stdout/stderr logs are
persisted to disk.

### Upgrades

The client and the daemon are the same binary, but installing a new one does
not upgrade the daemon already running — it keeps the old code until someone
stops it. Any release that adds a field to `ProcessSpec`/`ProcessInfo`
therefore puts a new client in front of an old daemon, and the frames no longer
decode. Each side says so rather than failing obscurely: the daemon answers a
request it cannot read with an explicit error, and the client reports a reply it
cannot read as `incompatible`, naming the fix.

There is no negotiation and no compatibility shim, because there is nothing to
preserve: the registry is in memory, so the upgrade is `procmand shutdown` then
`procmand d`. That stops every managed process, which makes a field added here
a release that costs downtime — worth batching such changes rather than
shipping them one at a time.

### Required capabilities

- Connect to an already-running daemon and fail clearly when it is unavailable.
- Provide a `procmand d` CLI command that starts the daemon.
- Provide `procmand ls` with an optional `--watch` (`-w`) live view and
  label/status filters.
- Provide CLI commands for every client API except `spawn`.
- Start an arbitrary trusted executable, or a script through an explicitly
  given interpreter.
- Stop a process and its descendants.
- Explicitly start a previously stopped or exited process again.
- Read back the spec a process starts with, and replace the args of an inactive
  one so it can be reconfigured in place between a stop and the next start.
- Inspect, list, filter, and remove managed processes.
- Capture stdout and stderr independently.
- Return the last requested number of persisted log lines, each tagged with the
  stream that printed it.
- Stream the lifecycle and output events of a given process to a client, plus a
  fleet-wide subscription for tooling.
- Record PID, status, start time, exit time, and exit result.
- Shut down the daemon and all managed processes explicitly.

### Non-goals

- No automatic process restart, restart policy, backoff, or crash-loop logic.
- No database, process state file, or resurrection after daemon/machine restart.
- No authorization. Labels are metadata; the application authorizes callers.
- No registry of known workloads or config validation. Labels are not
  interpreted by the daemon.
- No interpreter auto-detection: the daemon never infers `node` or `python3`
  from a file extension or shebang — the spec says so explicitly or the
  program runs as-is.
- No hostile-code sandbox. Children have separate address spaces, but resource
  and security isolation with cgroups, containers, namespaces, or seccomp is
  later work.

## Design

### Components

The crate exposes a client named `ProcessManager`. It contains only connection
information and does not hold the process registry. Clones and completely
separate application processes see the same state when they use the same socket.

The daemon-mode `procmand` process owns the in-memory registry, child handles,
output readers, lifecycle monitors, and process-group signaling. It remains
alive after the client that started it exits.

The default socket is `$HOME/.procmand/procmand.sock`. `ClientOptions` can
select a different socket. `PROCMAND_SOCKET` changes the default for both the
library and CLI, supporting isolated daemon instances in tests or deployments.

```rust
pub struct ClientOptions {
    pub socket_path: PathBuf,
}
```

`ProcessManager::connect` connects and pings the socket. It never starts a
daemon. If the daemon is unavailable, it returns a connection error.

The CLI mirrors every client API except `spawn` (specs come from trusted
applications, not the command line):

```text
procmand d                  # start a detached daemon, or report that it is already running
procmand ls                 # print one live process-state snapshot
procmand ls -w              # continuously refresh the live table until Ctrl-C
procmand ls --label app=indexer --label env=prod --status stopped   # filtered list
procmand start <id>         # start a stopped/exited/failed process again
procmand stop <id>          # stop a process and its descendants
procmand rm <id>            # remove an inactive process from the registry
procmand get <id>           # print one process's details, args as option: value
procmand set <id> -- <args> # replace the args an inactive process starts with
procmand logs <id> [-n 50]  # print the persisted log tail
procmand logs <id> -f       # print the tail, then follow live output until Ctrl-C
procmand status             # check daemon health (exit 0 running, exit 1 stopped)
procmand shutdown           # stop all processes and shut down the daemon
```

`<id>` is a full process UUID or a unique prefix of one, as shown in the `ls`
table. Ambiguous or unknown prefixes are reported as errors.

The `ls` table is `ID NAME LABELS PID STATUS UPTIME SPAWNED STARTED EXITED`.
`LABELS` renders as `key=value` pairs joined with commas, in key order, and is
truncated to fit; `get` prints them in full, one per line. The three
timestamps are UTC and abbreviated to `%m-%d %H:%M:%S`, since a full RFC 3339
string would cost 25 columns each; `get` prints them in full. `SPAWNED` dates
the process and `STARTED`/`EXITED` date its current child, so a restarted
process shows an old `SPAWNED` next to a fresh `STARTED`, and a live one shows
no `EXITED` at all.

`procmand d` launches the same executable with a private environment marker,
detaches it from the terminal/session, waits for readiness, and exits. Daemon
mode is not a CLI command. Users install and deploy only one binary.

An existing socket is probed with a ping before takeover: a leftover file
nobody listens on is removed, a daemon that answers reports "already
running", and a listener that accepts but does not answer is judged wedged —
starting is refused rather than orphaning that daemon's processes.

Command output is flushed immediately and represents confirmed daemon state:
`d` prints success after the daemon answers a ping, `ls` returns one current
snapshot, `ls --watch` (`-w`) renders immediately and refreshes every second
until Ctrl-C, `status` performs a live ping, and `shutdown` prints success after
the socket has been removed. Clap provides parsing, help, and usage output.

### Identity and process specification

`ProcessId` is a generated UUID stable for one registered definition. A process
can receive a different PID each time it is explicitly started.

```rust
pub struct ProcessId(Uuid);

pub struct ProcessSpec {
    pub name: String,
    pub labels: BTreeMap<String, String>,
    pub program: PathBuf,
    pub interpreter: Option<PathBuf>,
    pub args: Vec<OsString>,
    pub cwd: Option<PathBuf>,
    pub env: HashMap<String, String>,
    pub stop_timeout: Duration,
    pub spawn_at: DateTime<Utc>,
}
```

Only `ProcessId` identifies a process. `name` and `labels` are metadata and
may repeat freely across processes. Label keys must be non-empty; values are
unconstrained.

`interpreter`, when set, makes the daemon launch `interpreter program args...`
instead of `program args...` — this is how Node.js and Python scripts run
without an exec bit or shebang of their own. The interpreter is part of the
definition, like `program`: `set_args` replaces only `args`, never either of
them. A script belongs in `program`, never as the first arg, both so the
definition reads honestly and because `options()` drops positionals.

`spawn_at` is stamped when the spec is created for the spawn and is mirrored
onto `ProcessInfo`, so readers get it without asking for the spec — a spec
crosses the socket only on an explicit request, while `ProcessInfo` rides in
every event and in the `ls` table. It dates the process rather than the run: the
child's own timestamps, `started_at`/`exited_at`, describe the current
generation only and are reset by every start, whereas `spawn_at` never changes.

The trusted application supplies the executable, arguments, environment, and
metadata.

The daemon owns the spec after a spawn: `spec(id)` reads it back and
`set_args(id, args)` replaces the args an *inactive* process will start with.
Editing an active process is refused (`active`) rather than deferred — its
child already runs the old args, so a deferred edit would take effect at an
unpredictable later time. Reconfiguring is therefore `stop`, `set_args`,
`start`, which keeps the process id, its log file, and its exit history. A
launch reads the spec once, under the same per-process lock that guards the
edit, so no child ever starts from a half-applied spec.

Args may carry secrets, so a spec crosses the socket only in reply to an
explicit `spec`/`set_args` request. It is never part of `ProcessInfo`, which
rides in every event frame and in the `ls` table.

An arg list is a flat `Vec<OsString>` because that is what a process is
started with. `options(&[OsString]) -> Vec<(String, String)>` and
`options_map(&[OsString]) -> HashMap<String, String>` read it back as the
options it sets, keyed by the snake_case name of the flag — the name of the
matching field on the child's clap `Cli`, so `--rpc-url https://rpc` is
`rpc_url = "https://rpc"`. A valueless flag reads as `"true"`. What the arg
list alone cannot say without the child's clap definition is not guessed at: a
value starting with `-` reads as the next flag, and a positional argument,
having no flag to name it, is dropped.

### Client API

```rust
impl ProcessManager {
    pub async fn connect(options: ClientOptions) -> Result<Self>;

    pub async fn spawn(&self, spec: ProcessSpec) -> Result<ProcessInfo>;
    pub async fn start(&self, id: ProcessId) -> Result<ProcessInfo>;
    pub async fn stop(&self, id: ProcessId) -> Result<ProcessInfo>;
    pub async fn remove(&self, id: ProcessId) -> Result<()>;

    pub async fn get(&self, id: ProcessId) -> Result<Option<ProcessInfo>>;
    pub async fn spec(&self, id: ProcessId) -> Result<Option<ProcessSpec>>;
    pub async fn set_args(&self, id: ProcessId, args: impl IntoIterator<...>)
        -> Result<ProcessSpec>;
    pub async fn list(&self, filter: ProcessFilter)
        -> Result<Vec<ProcessInfo>>;
    pub async fn logs(&self, id: ProcessId, lines: u32)
        -> Result<Vec<(OutputStream, String)>>;
    pub async fn subscribe(&self, id: ProcessId)
        -> Result<Receiver<ProcessEvent>>;
    pub async fn subscribe_all(&self) -> Result<Receiver<ProcessEvent>>;

    pub async fn shutdown_daemon(&self) -> Result<()>;
}

pub fn options(args: &[OsString]) -> Vec<(String, String)>;
pub fn options_map(args: &[OsString]) -> HashMap<String, String>;
```

`ProcessFilter` holds a label map and an optional status. Label filtering is
subset matching: every entry in the filter must be present with the same value
on the process; an empty map matches everything.

There is intentionally no `restart` method. An application that wants a manual
restart explicitly calls `stop` followed by `start`.

Dropping `ProcessManager` only closes that client. It does not stop children or
the daemon. `shutdown_daemon` stops and reaps every child, replies to the
caller, removes the socket, and exits the daemon.

### Runtime state

```rust
pub enum ProcessStatus {
    Starting,
    Running,
    Stopping,
    Stopped,
    Exited,
    Failed,
}
```

State transitions are:

```text
spawn:           Starting -> Running -> Exited | Failed
explicit stop:   Running -> Stopping -> Stopped
explicit start:  Stopped | Exited | Failed -> Starting -> Running
spawn failure:   Starting -> Failed
remove:          Stopped | Exited | Failed -> removed
```

A child exit never transitions back to `Starting`. A list response is a runtime
snapshot: a process can naturally exit immediately after the daemon creates the
snapshot, and a later query/event will expose the new status.

### Unix protocol

Clients and the daemon exchange newline-delimited JSON over a Unix-domain
socket. A normal connection carries one request and one response, making
concurrent client use simple and preventing response multiplexing bugs.

Requests include ping, spawn, start, stop, remove, get, spec, set_args, list,
subscribe, and shutdown. Responses carry either typed data or a stable error
code plus message.

A subscription uses a dedicated long-lived socket. `subscribe(id)` targets one
process: the daemon validates the id (replying `not_found` otherwise),
acknowledges the subscription, and then forwards only that process's events.
`subscribe_all` streams every event, which fleet-wide tooling and tests that
must subscribe before a spawn rely on. Events flow through a bounded channel;
slow clients can lose events but cannot block child supervision. Disconnecting
a subscriber does not affect managed processes.

### Process isolation and stopping

The daemon creates children with `tokio::process::Command`, null stdin, and
piped stdout/stderr. On Unix, every child starts in its own process group.

Stopping performs:

1. Mark the process `Stopping`.
2. Send `SIGTERM` to the process group.
3. Wait for `stop_timeout`.
4. Send `SIGKILL` to the process group if the timeout expires.
5. Wait until the monitor reaps the main child.
6. Mark it `Stopped` and return the final snapshot.

This separates child memory and failures from both the application and daemon.
It is not a resource sandbox: a child can still consume shared host resources.

The post-SIGKILL wait is bounded: if the group still has members after the
reap window (a member stuck in uninterruptible sleep), `stop` returns an
`unkillable` error and the process stays `Stopping`; a later stop retries.

### Monitoring and output

One task owns and waits on each live `Child`. Stop operations signal its process
group; they never steal the child handle from the monitor. Per-process operation
locks serialize concurrent start/stop/remove calls, and manager locks are not
held across process I/O or awaits.

Stdout and stderr are drained concurrently. Live events are tagged with
process id, process name, stream, and timestamp. Output is decoded lossily and
capped at a configured maximum line length. Before a live event is published,
the daemon appends the line to `<socket-dir>/logs/<process-id>.log`, prefixed
with a two-character stream marker — `O|` for stdout, `E|` for stderr — and
nothing else. Both streams share one file, so the file preserves the order the
process actually printed in, and the marker is what lets a later read tell the
streams apart; a line with no marker (an older file, or one written by hand)
reads back as stdout. The format stays greppable — `grep '^E|' <id>.log` is
the stderr log — at the cost of `cat` showing the marker.

`logs(id, lines)` reads the tail of that file without loading the entire file,
returns at most the requested number of lines as `(stream, line)` pairs, and
preserves chronological order. `lines = 0` returns an empty vector. Logs remain
on disk after a process stops, is removed, or the daemon exits; process removal
does not implicitly erase historical logs.

The live file is rotated at 10 MiB to `<process-id>.log.1`; up to three
rotated files are kept, shifting `.1 -> .2 -> .3` and deleting the oldest.
The logs API reads the live file only. `flush` truncates the live file and
deletes the rotated chain.

### Failure and restart semantics

- A non-zero exit is recorded as `Failed`, not returned as a client API error.
- A successful natural exit is recorded as `Exited`.
- A stopped process remains registered until removed.
- No process is restarted automatically.
- If an application exits, the daemon and children continue.
- If the daemon shuts down, it stops all children. SIGTERM or SIGINT to the
  daemon triggers the same graceful shutdown as `procmand shutdown`.
- If the machine restarts, daemon memory and all child processes disappear.
- Connecting afterward starts a fresh daemon whose list is empty.

### Module layout

```text
procmand/
|-- src/
|   |-- main.rs          # the procmand CLI
|   |-- client.rs
|   |-- daemon.rs
|   |-- protocol.rs
|   |-- manager.rs       # daemon-internal supervisor
|   |-- process.rs
|   |-- spec.rs
|   |-- state.rs
|   |-- event.rs
|   |-- logs.rs
|   |-- output.rs
|   |-- platform/unix.rs
|   `-- error.rs
`-- tests/{lifecycle,binaries,cli,interpreter,version_skew,subscription_cleanup}.rs
```

### Acceptance requirements

- Dropping the application client does not stop the daemon or its children.
- Connecting before `procmand d` returns an error and starts nothing.
- `procmand d` starts a detached daemon and `procmand ls` renders its live state.
- `procmand shutdown` waits for the daemon socket to disappear.
- A second client sees processes created by the first client.
- A fresh daemon has an empty list.
- A reply from an older daemon fails as `incompatible` and names the restart
  that fixes it, rather than surfacing a bare deserialization error.
- Labels survive protocol round trips, and filtering is subset matching over
  them, combinable with a status filter.
- A spec with an interpreter runs `interpreter program args...`, so a plain
  script file with no exec bit runs; an empty interpreter is rejected as
  `empty_interpreter`.
- Args survive a protocol round trip, `set_args` on an active process fails with
  `active`, and after a stop the edited args are what the next start runs with —
  under the same id and log file.
- Child exits are recorded and never trigger automatic restart.
- Stop escalates from `SIGTERM` to `SIGKILL` and reaps the process.
- Output events cross the daemon/client socket with correct metadata.
- A per-process subscription receives only that process's events, and
  subscribing to an unknown id fails with `not_found`.
- The logs API returns the requested disk-backed tail after client reconnect.
- Daemon shutdown stops every managed process and removes its socket.
