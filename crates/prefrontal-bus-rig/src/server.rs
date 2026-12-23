use std::env;
use std::path::PathBuf;
use std::process::Command;

use serde::{Deserialize, Serialize};

use crate::constants::{NATS_SERVER_MINIMUM_MAJOR, NATS_SERVER_MINIMUM_MINOR};

pub const SERVER_ABSENT_REASON: &str = "nats-server-absent";
pub const SERVER_TOO_OLD_REASON: &str = "nats-server-too-old";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DiscoverySource {
    CkNatsServerBin,
    Path,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AvailableServer {
    pub binary: PathBuf,
    pub source: DiscoverySource,
    pub observed_version: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerSkip {
    pub reason: String,
    pub observed_version: Option<String>,
    pub failure_output: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "kebab-case")]
pub enum ServerDiscovery {
    Available(AvailableServer),
    Skipped(ServerSkip),
}

impl ServerDiscovery {
    pub fn discover() -> Self {
        let configured = env::var_os("CK_NATS_SERVER_BIN");
        let (binary, source) = match configured {
            Some(path) => (PathBuf::from(path), DiscoverySource::CkNatsServerBin),
            None => (PathBuf::from("nats-server"), DiscoverySource::Path),
        };
        Self::inspect(binary, source, |binary| {
            Command::new(binary).arg("--version").output()
        })
    }

    fn inspect<F>(binary: PathBuf, source: DiscoverySource, run: F) -> Self
    where
        F: FnOnce(&PathBuf) -> std::io::Result<std::process::Output>,
    {
        let output = match run(&binary) {
            Ok(output) if output.status.success() => output,
            Ok(output) => {
                let failure_output = String::from_utf8_lossy(&output.stderr).trim().to_owned();
                return Self::Skipped(ServerSkip {
                    reason: SERVER_ABSENT_REASON.to_owned(),
                    observed_version: None,
                    failure_output: (!failure_output.is_empty()).then_some(failure_output),
                });
            }
            Err(_) => {
                return Self::Skipped(ServerSkip {
                    reason: SERVER_ABSENT_REASON.to_owned(),
                    observed_version: None,
                    failure_output: None,
                });
            }
        };
        let observed_version = String::from_utf8_lossy(&output.stdout).trim().to_owned();
        classify_observed_version(binary, source, observed_version)
    }
}

pub fn classify_observed_version(
    binary: PathBuf,
    source: DiscoverySource,
    observed_version: String,
) -> ServerDiscovery {
    if !server_at_least_minimum(&observed_version) {
        return ServerDiscovery::Skipped(ServerSkip {
            reason: SERVER_TOO_OLD_REASON.to_owned(),
            observed_version: Some(observed_version),
            failure_output: None,
        });
    }
    ServerDiscovery::Available(AvailableServer {
        binary,
        source,
        observed_version,
    })
}

pub fn server_at_least_minimum(version_output: &str) -> bool {
    let Some(version) = version_output
        .split_whitespace()
        .find_map(|word| word.strip_prefix('v'))
    else {
        return false;
    };
    let mut components = version.split('.');
    let major = components.next().and_then(|part| part.parse::<u64>().ok());
    let minor = components.next().and_then(|part| part.parse::<u64>().ok());
    matches!(
        (major, minor),
        (Some(major), Some(minor))
            if major > NATS_SERVER_MINIMUM_MAJOR
                || major == NATS_SERVER_MINIMUM_MAJOR && minor >= NATS_SERVER_MINIMUM_MINOR
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn minimum_version_parser_keeps_the_2_10_floor() {
        assert!(!server_at_least_minimum("nats-server: v2.9.99"));
        assert!(server_at_least_minimum("nats-server: v2.10.0"));
        assert!(server_at_least_minimum("nats-server: v3.0.0"));
        assert!(!server_at_least_minimum("unknown"));
    }

    #[test]
    fn too_old_skip_records_the_observed_version() {
        let discovery = classify_observed_version(
            PathBuf::from("nats-server"),
            DiscoverySource::Path,
            "nats-server: v2.9.9".into(),
        );
        assert!(matches!(
            discovery,
            ServerDiscovery::Skipped(ServerSkip {
                reason,
                observed_version: Some(version),
                failure_output: None
            }) if reason == SERVER_TOO_OLD_REASON && version == "nats-server: v2.9.9"
        ));
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn nonzero_version_command_keeps_stderr_out_of_the_version_field() {
        #[cfg(unix)]
        use std::os::unix::process::ExitStatusExt;
        #[cfg(windows)]
        use std::os::windows::process::ExitStatusExt;
        use std::process::{ExitStatus, Output};

        #[cfg(unix)]
        let status = ExitStatus::from_raw(1 << 8);
        #[cfg(windows)]
        let status = ExitStatus::from_raw(1);

        let discovery =
            ServerDiscovery::inspect(PathBuf::from("nats-server"), DiscoverySource::Path, |_| {
                Ok(Output {
                    status,
                    stdout: Vec::new(),
                    stderr: b"permission denied".to_vec(),
                })
            });

        let encoded = serde_json::to_value(discovery).expect("encode discovery result");
        assert_eq!(encoded["status"], "skipped");
        assert_eq!(encoded["observed_version"], serde_json::Value::Null);
        assert_eq!(encoded["failure_output"], "permission denied");
    }

    #[test]
    fn path_discovery_candidate_is_never_an_operator_absolute_path() {
        let discovery =
            ServerDiscovery::inspect(PathBuf::from("nats-server"), DiscoverySource::Path, |_| {
                Err(std::io::Error::new(std::io::ErrorKind::NotFound, "missing"))
            });
        assert!(matches!(
            discovery,
            ServerDiscovery::Skipped(ServerSkip {
                reason,
                observed_version: None,
                failure_output: None
            }) if reason == SERVER_ABSENT_REASON
        ));
    }
}
