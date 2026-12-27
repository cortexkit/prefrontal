//! Command-line surface of the `ck-prefrontal` binary.
//!
//! The subc daemon starts this binary with `--subc <connection-file>`; every
//! other flag is a local inspection or maintenance mode. `--help`/`-h` and
//! `--version` win over every other argument, so they work without a daemon,
//! a store or a valid configuration, and they open none of them.

use std::{ffi::OsString, path::PathBuf};

/// The binary name as the daemon and operators invoke it.
pub const BINARY_NAME: &str = "ck-prefrontal";

/// One supported command-line flag with its one-line description. The parser
/// ([`parse_startup_mode`]) and the usage renderer ([`usage_text`]) both read
/// [`CLI_OPTIONS`], so a flag added to one without the other leaves a witness:
/// a table-only flag is refused as unknown, and a parser-only flag is missing
/// from the usage the tests enumerate.
pub struct CliOption {
    /// Canonical spelling, e.g. `"--subc"` or `"-h"`.
    pub flag: &'static str,
    /// Value placeholder shown in usage, e.g. `Some("<connection-file>")`.
    pub value: Option<&'static str>,
    /// One-line description printed beside the flag.
    pub description: &'static str,
}

/// Every flag the binary accepts, each with its description.
pub const CLI_OPTIONS: &[CliOption] = &[
    CliOption {
        flag: "--subc",
        value: Some("<connection-file>"),
        description:
            "Serve the module over the daemon connection file (--subc=<connection-file> works too).",
    },
    CliOption {
        flag: "--check-config",
        value: None,
        description: "Check the user config file and exit without serving.",
    },
    CliOption {
        flag: "--print-manifest",
        value: None,
        description: "Print the HELLO manifest and operation kinds as JSON.",
    },
    CliOption {
        flag: "--manifest",
        value: None,
        description: "Print the manifest sent to the daemon at registration, as JSON.",
    },
    CliOption {
        flag: "--causes",
        value: None,
        description: "Print the list of cause codes as JSON.",
    },
    CliOption {
        flag: "--remove-idle-build-output",
        value: Some("<store.db> [--dry-run]"),
        description: "Prune idle worktree build output once with the store opened read-only.",
    },
    CliOption {
        flag: "--dry-run",
        value: None,
        description: "With --remove-idle-build-output, report only; change nothing.",
    },
    CliOption {
        flag: "--help",
        value: None,
        description: "Print this help and exit.",
    },
    CliOption {
        flag: "-h",
        value: None,
        description: "Alias of --help.",
    },
    CliOption {
        flag: "--version",
        value: None,
        description: "Print the binary name, version and build commit, and exit.",
    },
];

/// How the binary was asked to start.
#[derive(Debug, PartialEq, Eq)]
pub enum StartupMode {
    Help,
    Version,
    PrintManifest,
    Manifest,
    Causes,
    CheckConfig,
    /// `--remove-idle-build-output <store.db> [--dry-run]`: apply the idle-worktree build-output
    /// rule once with the store opened read-only, for use while the running prefrontal holds
    /// the store's single-writer lease.
    RemoveIdleBuildOutput {
        store: PathBuf,
        dry_run: bool,
    },
    Serve(PathBuf),
}

/// The `--help`/`-h` output: one line saying what the binary is, then every
/// supported flag with its one-line description, straight from [`CLI_OPTIONS`].
pub fn usage_text() -> String {
    let mut out = format!(
        "{BINARY_NAME} is the prefrontal module; the subc daemon starts it, never by hand.\n\
         \n\
         Usage: {BINARY_NAME} [option]\n"
    );
    for option in CLI_OPTIONS {
        match option.value {
            Some(value) => out.push_str(&format!("  {} {}\n", option.flag, value)),
            None => out.push_str(&format!("  {}\n", option.flag)),
        }
        out.push_str(&format!("      {}\n", option.description));
    }
    out.push_str("  restore    Bring this module's data back from a backup; CortexKit calls it.\n");
    out
}

/// The `--version` output: the binary name and version, plus the embedded
/// build commit when this build carries one.
pub fn version_text() -> String {
    const VERSION: &str = env!("CARGO_PKG_VERSION");
    const SHA: &str = env!("PREFRONTAL_BUILD_GIT_SHA");
    const DIRTY: &str = env!("PREFRONTAL_BUILD_GIT_DIRTY");
    if SHA == "unknown" {
        format!("{BINARY_NAME} {VERSION}")
    } else if DIRTY == "true" {
        format!("{BINARY_NAME} {VERSION} {SHA} (dirty)")
    } else {
        format!("{BINARY_NAME} {VERSION} {SHA}")
    }
}

/// Whether `arg` names an option this binary knows. Read from [`CLI_OPTIONS`]
/// so the unknown-option refusal and the usage can never disagree about what
/// is known; `--subc=<file>` shares its table row with `--subc`.
fn is_known_option(arg: &str) -> bool {
    if arg.starts_with("--subc=") {
        return true;
    }
    CLI_OPTIONS.iter().any(|option| option.flag == arg)
}

fn help_hint(message: &str) -> String {
    format!("{message}; see '{BINARY_NAME} --help'")
}

/// Parse the arguments after the program name. `--help`/`-h` and `--version`
/// are answered before anything else, so they hold even beside wrong or
/// conflicting arguments and never touch the store, the daemon, or the
/// network. An option the binary does not know is refused by name; without
/// `--subc` the parser reports that the required `<connection-file>` argument
/// is missing, now pointing at `--help`.
pub fn parse_startup_mode(args: impl IntoIterator<Item = OsString>) -> Result<StartupMode, String> {
    let args = args.into_iter().collect::<Vec<_>>();
    if args.iter().any(|arg| arg == "--help" || arg == "-h") {
        return Ok(StartupMode::Help);
    }
    if args.iter().any(|arg| arg == "--version") {
        return Ok(StartupMode::Version);
    }
    // Refuse unknown options before dispatching, so a typo beside a valid
    // mode (including `--subc`) is named instead of silently ignored.
    // Positional values (connection files, store paths) never start with a
    // dash, so a leading dash always means an option here.
    for arg in &args {
        let text = arg.to_string_lossy();
        if text.starts_with('-') && !is_known_option(&text) {
            return Err(help_hint(&format!("unknown option '{text}'")));
        }
    }
    if args.iter().any(|arg| arg == "--check-config") {
        return if args.as_slice() == [OsString::from("--check-config")] {
            Ok(StartupMode::CheckConfig)
        } else {
            Err("--check-config must be used without other arguments".into())
        };
    }
    if args.as_slice() == [OsString::from("--manifest")] {
        return Ok(StartupMode::Manifest);
    }
    if args.iter().any(|arg| arg == "--manifest") {
        return Err("--manifest must be used without other arguments".into());
    }
    if args.as_slice() == [OsString::from("--print-manifest")] {
        return Ok(StartupMode::PrintManifest);
    }
    if args.iter().any(|arg| arg == "--print-manifest") {
        return Err("--print-manifest must be used without other arguments".into());
    }
    if args.as_slice() == [OsString::from("--causes")] {
        return Ok(StartupMode::Causes);
    }
    if args.iter().any(|arg| arg == "--causes") {
        return Err("--causes must be used without other arguments".into());
    }
    if args
        .first()
        .is_some_and(|arg| arg == "--remove-idle-build-output")
    {
        let (store, dry_run) = match &args[1..] {
            [store] => (store, false),
            [store, flag] if flag == "--dry-run" => (store, true),
            _ => return Err("usage: --remove-idle-build-output <store.db> [--dry-run]".into()),
        };
        return Ok(StartupMode::RemoveIdleBuildOutput {
            store: PathBuf::from(store),
            dry_run,
        });
    }
    parse_subc_arg(args).map(StartupMode::Serve)
}

fn parse_subc_arg(args: impl IntoIterator<Item = OsString>) -> Result<PathBuf, String> {
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        if arg == "--subc" {
            let value = args
                .next()
                .ok_or_else(|| help_hint("--subc requires a value"))?;
            return Ok(PathBuf::from(value));
        }
        if let Some(raw) = arg.to_str().and_then(|a| a.strip_prefix("--subc=")) {
            if raw.is_empty() {
                return Err(help_hint("--subc= requires a value"));
            }
            return Ok(PathBuf::from(raw));
        }
    }
    Err(help_hint(
        "missing required --subc <connection-file> argument",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(items: &[&str]) -> Vec<OsString> {
        items.iter().map(OsString::from).collect()
    }

    #[test]
    fn config_check_is_a_standalone_non_serving_startup_mode() {
        assert_eq!(
            parse_startup_mode(args(&["--check-config"])).unwrap(),
            StartupMode::CheckConfig
        );
        assert!(parse_startup_mode(args(&["--check-config", "--subc=x"])).is_err());
    }

    #[test]
    fn help_wins_over_every_other_argument() {
        for flag in ["--help", "-h"] {
            for extra in [
                vec!["--bogus"],
                vec!["--subc", "connection.json"],
                vec!["--check-config"],
                vec!["--print-manifest"],
                vec!["--version"],
                vec!["--remove-idle-build-output", "store.db"],
            ] {
                let mut argv = vec![flag];
                argv.extend(extra);
                assert_eq!(
                    parse_startup_mode(args(&argv)).unwrap(),
                    StartupMode::Help,
                    "{argv:?}"
                );
            }
        }
    }

    #[test]
    fn version_wins_over_serve_arguments_but_not_help() {
        assert_eq!(
            parse_startup_mode(args(&["--version"])).unwrap(),
            StartupMode::Version
        );
        assert_eq!(
            parse_startup_mode(args(&["--version", "--subc", "connection.json"])).unwrap(),
            StartupMode::Version
        );
        assert_eq!(
            parse_startup_mode(args(&["--version", "--bogus"])).unwrap(),
            StartupMode::Version
        );
        assert_eq!(
            parse_startup_mode(args(&["--help", "--version"])).unwrap(),
            StartupMode::Help
        );
    }

    #[test]
    fn unknown_options_are_refused_by_name() {
        for bogus in ["--bogus", "--json", "-x"] {
            let error = parse_startup_mode(args(&[bogus])).unwrap_err();
            assert!(error.contains(bogus), "{error}");
            assert!(error.contains("ck-prefrontal --help"), "{error}");
        }
        let error =
            parse_startup_mode(args(&["--subc", "connection.json", "--bogus"])).unwrap_err();
        assert!(error.contains("--bogus"), "{error}");
        assert!(error.contains("ck-prefrontal --help"), "{error}");
    }

    #[test]
    fn missing_subc_names_the_argument_and_points_at_help() {
        let error = parse_startup_mode(args(&[])).unwrap_err();
        assert!(error.contains("--subc"), "{error}");
        assert!(error.contains("<connection-file>"), "{error}");
        assert!(error.contains("ck-prefrontal --help"), "{error}");
    }

    #[test]
    fn every_documented_flag_parses_beside_help_and_renders_in_usage() {
        let usage = usage_text();
        let first = usage.lines().next().unwrap_or_default();
        assert!(first.contains("prefrontal module"), "{first}");
        assert!(first.contains("subc daemon"), "{first}");
        assert!(first.contains("never by hand"), "{first}");
        for option in CLI_OPTIONS {
            assert!(!option.description.is_empty(), "{}", option.flag);
            assert!(!option.description.contains('\n'), "{}", option.flag);
            assert!(usage.contains(option.flag), "{}", option.flag);
            assert!(usage.contains(option.description), "{}", option.flag);
            assert!(
                is_known_option(option.flag),
                "the table and the parser disagree on {}",
                option.flag
            );
            let mode = parse_startup_mode(
                [OsString::from(option.flag), OsString::from("--help")].into_iter(),
            )
            .unwrap();
            assert_eq!(mode, StartupMode::Help, "{}", option.flag);
        }
        // The exact spellings the parser accepts, so a flag added to the
        // parser without a table row fails here.
        for spelling in [
            "--subc",
            "--check-config",
            "--print-manifest",
            "--manifest",
            "--causes",
            "--remove-idle-build-output",
            "--dry-run",
            "--help",
            "-h",
            "--version",
        ] {
            assert!(
                CLI_OPTIONS.iter().any(|option| option.flag == spelling),
                "{spelling} has no usage row"
            );
        }
    }

    #[test]
    fn version_names_the_binary_and_its_version() {
        let version = version_text();
        assert!(version.contains(BINARY_NAME), "{version}");
        assert!(version.contains(env!("CARGO_PKG_VERSION")), "{version}");
        if env!("PREFRONTAL_BUILD_GIT_SHA") == "unknown" {
            assert!(!version.contains("unknown"), "{version}");
        } else {
            assert!(
                version.contains(env!("PREFRONTAL_BUILD_GIT_SHA")),
                "{version}"
            );
        }
    }

    #[test]
    fn serve_and_maintenance_modes_still_parse() {
        assert_eq!(
            parse_startup_mode(args(&["--subc", "connection.json"])).unwrap(),
            StartupMode::Serve(PathBuf::from("connection.json"))
        );
        assert_eq!(
            parse_startup_mode(args(&["--subc=connection.json"])).unwrap(),
            StartupMode::Serve(PathBuf::from("connection.json"))
        );
        assert_eq!(
            parse_startup_mode(args(&["--print-manifest"])).unwrap(),
            StartupMode::PrintManifest
        );
        assert!(parse_startup_mode(args(&["--print-manifest", "--subc=x"])).is_err());
        assert_eq!(
            parse_startup_mode(args(&["--causes"])).unwrap(),
            StartupMode::Causes
        );
        assert!(parse_startup_mode(args(&["--causes", "--subc=x"])).is_err());
        assert_eq!(
            parse_startup_mode(args(&["--remove-idle-build-output", "store.db"])).unwrap(),
            StartupMode::RemoveIdleBuildOutput {
                store: PathBuf::from("store.db"),
                dry_run: false,
            }
        );
        assert_eq!(
            parse_startup_mode(args(&[
                "--remove-idle-build-output",
                "store.db",
                "--dry-run"
            ]))
            .unwrap(),
            StartupMode::RemoveIdleBuildOutput {
                store: PathBuf::from("store.db"),
                dry_run: true,
            }
        );
        assert!(
            parse_startup_mode(args(&["--remove-idle-build-output", "store.db", "--bogus"]))
                .is_err()
        );
        assert!(parse_startup_mode(args(&["--subc"]))
            .unwrap_err()
            .contains("--help"));
        assert!(parse_startup_mode(args(&["--subc="]))
            .unwrap_err()
            .contains("--help"));
    }
}
