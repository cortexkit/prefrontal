use std::{collections::HashMap, path::PathBuf, process::Stdio, time::Duration};

use prefrontal_core_store::ScratchDir;
use prefrontal_test_support::{SubcDaemonBinary, TestDaemon};
use serde_json::json;
use subc_protocol::manifest::ModuleManifest;

use super::{
    clear_supervised_module_env_for_client_tests, stand_in_config, stand_in_identities,
    SupervisedIdentity, SETUP_TIMEOUT,
};

pub struct StandInDaemon {
    _child: TestDaemon,
    _scratch: ScratchDir,
    pub connection_file: PathBuf,
}

/// Start the real daemon without starting core or opening a core store.
pub async fn start_daemon_with_only_stand_ins(
    label: &str,
    manifests: &[ModuleManifest],
) -> (StandInDaemon, HashMap<String, SupervisedIdentity>) {
    clear_supervised_module_env_for_client_tests();
    let (modules, pending) = stand_in_config(label, manifests);
    let subc_core = SubcDaemonBinary::build_with_test_support();
    let scratch = ScratchDir::new(label);
    let config_dir = scratch.join("config/cortexkit");
    std::fs::create_dir_all(&config_dir).unwrap();
    std::fs::write(
        config_dir.join("subc.jsonc"),
        serde_json::to_vec_pretty(&json!({"version":1,"modules":modules})).unwrap(),
    )
    .unwrap();
    let log_path = scratch.join("daemon.stderr.log");
    let child = subc_core
        .command(scratch.path())
        .env("SUBC_PORT", "0")
        .stdout(Stdio::null())
        .stderr(Stdio::from(std::fs::File::create(&log_path).unwrap()))
        .spawn()
        .expect("spawn ck-subc with stand-ins");
    let connection_file = scratch.join("runtime/subc-connection.json");
    let daemon_log = || std::fs::read_to_string(&log_path).unwrap_or_default();
    let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
    while !connection_file.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no connection file\n{}",
            daemon_log()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let identities = stand_in_identities(pending, daemon_log).await;
    (
        StandInDaemon {
            _child: child,
            _scratch: scratch,
            connection_file,
        },
        identities,
    )
}
