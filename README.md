# procmand

A PM2-style process-manager daemon and client for Unix. Spawn child processes,
tag them with labels, stream their logs, and stop them cleanly — over a JSON
protocol on a Unix socket. Usable as a Rust library (`ProcessManager`) or from
the bundled `procmand` CLI.

Two deliberate non-features define it:

- **No automatic restarts, ever.** A process that exits or crashes stays down
  until something explicitly starts it again. There is no crash-loop, no
  backoff, no `restart` command.
- **No persistence.** The registry lives in the daemon's memory; only log
  files survive on disk. A new daemon starts empty.

Unix only (Linux, macOS). Compilation fails on other platforms.

## Install

```sh
cargo install procmand
```

## Daemon lifecycle

The daemon is never started implicitly. One binary is both client and daemon:

```sh
procmand d          # start the daemon (detached)
procmand status     # is it running?
procmand shutdown   # stop every managed process, then the daemon
```

The socket defaults to `$HOME/.procmand/procmand.sock`, overridable with the
`PROCMAND_SOCKET` environment variable (also how tests isolate daemons).

Because client and daemon are the same binary, upgrading the binary does not
upgrade a running daemon. A version mismatch surfaces as an explicit
`incompatible` error naming the fix: `procmand shutdown`, then `procmand d` —
which stops every managed process, so batch your upgrades.

## Library

```rust
use procmand::{ClientOptions, ProcessManager, ProcessSpec};

let manager = ProcessManager::connect(ClientOptions::default()).await?;

let info = manager
    .spawn(
        ProcessSpec::new("worker", "/path/to/worker-binary")
            .label("app", "indexer")
            .label("env", "prod")
            .args(["--rpc-url", "https://rpc.example"]),
    )
    .await?;

manager.stop(info.id).await?;
```

Every spawned child gets its own `ProcessId` injected as the
`PROCMAND_PROCESS_ID` environment variable.

### Node.js / Python scripts

Set `interpreter` to run a script that is not executable itself; the daemon
launches `interpreter program args...`:

```rust
ProcessSpec::new("bot", "/path/to/bot.py")
    .interpreter("/usr/bin/python3")
    .label("app", "bot")
    .args(["--flag", "value"]);

ProcessSpec::new("api", "/path/to/server.js")
    .interpreter("node")
    .args(["--port", "3000"]);
```

There is no auto-detection from the file extension — the interpreter is
always explicit. Keep the script in `program`, never as the first arg: the
`options()` helper that reads args back drops positionals.

### Labels

Labels are free-form `key=value` metadata carried on every process and
filterable with subset matching — a filter matches when every entry it holds
is present with the same value on the process:

```rust
use procmand::ProcessFilter;

let prod = manager
    .list(ProcessFilter {
        labels: [("env".to_owned(), "prod".to_owned())].into(),
        ..Default::default()
    })
    .await?;
```

## CLI

| Command | What it does |
| --- | --- |
| `procmand d` | Start the daemon |
| `procmand ls [-w] [--label K=V ...] [--status S]` | List processes (`-w` live view) |
| `procmand start <id>` | Start a stopped/exited/failed process again |
| `procmand stop <id> \| --all` | SIGTERM the process group, SIGKILL after its stop timeout |
| `procmand rm <id>` | Remove an inactive process from the registry |
| `procmand get <id>` | Full details: labels, program, interpreter, args, exit history |
| `procmand set <id> -- <args...>` | Replace the args of an inactive process |
| `procmand logs <id> [-n N] [-f]` | Print or follow the persisted log tail |
| `procmand flush <id> \| --all` | Truncate persisted logs |
| `procmand status` | Daemon liveness check |
| `procmand shutdown` | Stop everything and the daemon |

Ids are UUIDs; any unique prefix works. The CLI cannot spawn — specs come
from applications through the library API.

## Design

The full protocol, state machine, and acceptance requirements live in
[DESIGN.md](DESIGN.md).

## License

MIT
