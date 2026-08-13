use std::collections::HashMap;
use std::ffi::OsString;

/// Read an argument list back as the options it sets, keyed by the snake_case
/// name of the flag: `--rpc-url https://rpc --slippage 1` becomes
/// `[("rpc_url", "https://rpc"), ("slippage", "1")]`, which is the name the
/// child's own clap `Cli` field carries.
///
/// `--flag=value` carries its own value, and a flag given without one
/// (`--dry-run`) reads as `"true"` — the value clap gives that field. Two
/// shapes are deliberately not reconstructed, because the arg list alone does
/// not say which is which without the child's clap definition: a value that
/// itself starts with `-` (a negative number) reads as the next flag rather
/// than as the previous flag's value, and a positional argument, having no
/// flag to be named by, is dropped. That is also why an interpreted script
/// belongs in `ProcessSpec::program` with `ProcessSpec::interpreter` set,
/// never as the first arg: as a positional it would vanish from this view.
///
/// Options keep the order they were given in. A flag repeated across the list
/// (clap's `Vec` fields) keeps one entry per occurrence here; [`options_map`]
/// collapses it to the last one.
pub fn options(args: &[OsString]) -> Vec<(String, String)> {
    let mut options = Vec::new();
    let mut args = args.iter().map(|arg| arg.to_string_lossy()).peekable();
    while let Some(arg) = args.next() {
        let Some(flag) = arg.strip_prefix('-') else {
            continue;
        };
        let flag = flag.strip_prefix('-').unwrap_or(flag);
        if let Some((flag, value)) = flag.split_once('=') {
            options.push((snake_case(flag), value.to_owned()));
            continue;
        }
        let value = match args.peek() {
            Some(next) if !next.starts_with('-') => args.next().expect("peeked above").into_owned(),
            _ => "true".to_owned(),
        };
        options.push((snake_case(flag), value));
    }
    options
}

/// [`options`] keyed by option name; a repeated flag keeps its last value.
pub fn options_map(args: &[OsString]) -> HashMap<String, String> {
    options(args).into_iter().collect()
}

fn snake_case(flag: &str) -> String {
    flag.replace('-', "_")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(args: &[&str]) -> Vec<OsString> {
        args.iter().map(OsString::from).collect()
    }

    #[test]
    fn reads_flags_values_and_switches() {
        let parsed = options(&args(&[
            "--rpc-url",
            "https://rpc.example",
            "--slippage=1.5",
            "--dry-run",
            "-n",
            "50",
            "positional",
        ]));
        assert_eq!(
            parsed,
            [
                ("rpc_url".to_owned(), "https://rpc.example".to_owned()),
                ("slippage".to_owned(), "1.5".to_owned()),
                ("dry_run".to_owned(), "true".to_owned()),
                ("n".to_owned(), "50".to_owned()),
            ]
        );
    }

    #[test]
    fn map_keeps_the_last_value_of_a_repeated_flag() {
        let parsed = options_map(&args(&["--wallet", "one", "--wallet", "two"]));
        assert_eq!(
            parsed,
            HashMap::from([("wallet".to_owned(), "two".to_owned())])
        );
    }
}
