//! Real-handler samples of archiving an agent and restoring it on the computer
//! that archived it, recorded for Entorhinal's archive driver.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
};

use super::archive::archived;
use super::carried_content::export;
use super::incoming::{receive_request, Receiver};
use super::*;
use sha2::{Digest, Sha256};

/// The archive file's id. Entorhinal chooses it; it is never a cut id.
const ARCHIVE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
/// A restore that is aborted after its import.
const ABORTED_RESTORE: &str = OTHER_CUT;
/// A later restore of the same archive that activates.
const RESTORE: &str = "33333333333333333333333333333333";
const SAMPLES: &str = "samples.json";

// Move bookkeeping that a restore's import and abort are expected to write,
// and the queues the file sweep empties. Every other table holds agent data.
const BOOKKEEPING: [&str; 6] = [
    "agent_move_cut",
    "agent_move_reply",
    "agent_move_incoming",
    "agent_move_incoming_blob",
    "agent_move_stage_garbage",
    "artifact_blob_garbage",
];

fn vector_root() -> PathBuf {
    if let Some(output) = std::env::var_os("PREFRONTAL_AGENT_DATA_ARCHIVE_VECTORS_OUTPUT") {
        return PathBuf::from(output);
    }
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/prefrontal-agent-data-archive-v1")
}

fn with_source(cut: &str) -> Value {
    let mut params = request(cut);
    params["sourceCutId"] = json!(CUT);
    params
}

/// Every row of every table except the move bookkeeping, keyed by table.
fn agent_rows(rig: &Rig) -> BTreeMap<String, BTreeSet<String>> {
    let c = rig.conn();
    let tables: Vec<String> = c
        .prepare(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'
             AND sql NOT LIKE 'CREATE VIRTUAL TABLE%'",
        )
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let mut rows = BTreeMap::new();
    for table in tables {
        if BOOKKEEPING.contains(&table.as_str()) {
            continue;
        }
        let predicate = if table == "read_input_revision" {
            // Restore staging advances the revision of the incoming-move bookkeeping table.
            " WHERE table_name <> 'agent_move_incoming'"
        } else {
            ""
        };
        let mut statement = c
            .prepare(&format!("SELECT * FROM \"{table}\"{predicate}"))
            .unwrap();
        let columns = statement.column_count();
        let values: BTreeSet<String> = statement
            .query_map([], |row| {
                (0..columns)
                    .map(|i| row.get_ref(i).map(cell))
                    .collect::<Result<Vec<_>, _>>()
                    .map(|values| values.join("|"))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        rows.insert(table, values);
    }
    rows
}

fn cell(value: rusqlite::types::ValueRef<'_>) -> String {
    use rusqlite::types::ValueRef;
    match value {
        ValueRef::Null => "NULL".into(),
        ValueRef::Integer(n) => n.to_string(),
        ValueRef::Real(n) => n.to_string(),
        ValueRef::Text(text) => String::from_utf8_lossy(text).into_owned(),
        ValueRef::Blob(bytes) => format!("{:x}", Sha256::digest(bytes)),
    }
}

/// Every published artifact file, leaving out the move's own staging files.
fn artifact_files(rig: &Rig) -> BTreeSet<PathBuf> {
    fn walk(dir: &Path, files: &mut BTreeSet<PathBuf>) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.file_name().is_some_and(|name| name == ".agent-moves") {
                continue;
            }
            if path.is_dir() {
                walk(&path, files);
            } else {
                files.insert(path);
            }
        }
    }
    let mut files = BTreeSet::new();
    walk(&rig.dir.join("files"), &mut files);
    files
}

#[derive(Default)]
struct Samples(Vec<Value>);

impl Samples {
    fn record(
        &mut self,
        name: &str,
        method: &str,
        params: &Value,
        reply: Result<Value, ErrorBody>,
    ) {
        let reply = match reply {
            Ok(result) => json!({"result": result}),
            Err(error) => json!({"error": error}),
        };
        self.0.push(json!({
            "name": name,
            "node": "origin",
            "request": {"method": method, "params": params},
            "reply": reply,
        }));
    }
}

#[tokio::test]
async fn archive_and_restore_samples_match_the_handler() {
    let rig = Rig::new();
    let receiver = Receiver::new(&rig);
    let mut samples = Samples::default();
    // Inbox items get random ids, which would change the stream digest on every
    // run, so the carried data here is the fixture's rows and one file.
    let file = super::carried_content::file(&rig, "art_00000000000000b1", AGENT, b"archived file");

    let (_, door) = export(&rig, CUT).await;
    for (name, method) in [
        ("archive-prepare", "agent_data.prepare"),
        ("archive-export", "agent_data.export"),
    ] {
        // `export` already ran these; the repeats replay the first replies.
        let reply = rig.call(&door, method, &request(CUT)).await;
        samples.record(name, method, &request(CUT), reply);
    }
    archived(&rig);
    let release = json!({"refs": request(CUT)["refs"], "cutId": CUT, "archive": ARCHIVE});
    let reply = rig.call(&door, "agent_data.release", &release).await;
    assert_eq!(reply, Ok(json!({"enforced": true})));
    samples.record("archive-release", "agent_data.release", &release, reply);

    // A restore begins from what this computer kept when it archived the agent.
    let kept = agent_rows(&rig);
    let kept_files = artifact_files(&rig);
    assert!(kept["runner_head_binding"]
        .iter()
        .any(|row| row.starts_with("head|")));
    assert!(kept["agent_move_tombstone"]
        .iter()
        .any(|row| row.contains(ARCHIVE)));

    door.restore(ABORTED_RESTORE, Some(CUT));
    let diverged = request(ABORTED_RESTORE);
    let reply = rig.call(&door, "agent_data.diverged", &diverged).await;
    assert_eq!(reply, Ok(json!({"refs": [{"state": "at_cut"}]})));
    samples.record("restore-diverged", "agent_data.diverged", &diverged, reply);

    let staged = with_source(ABORTED_RESTORE);
    let reply = receive_request(&rig, &door, &receiver, "agent_data.import", &staged).await;
    assert!(reply.is_ok(), "{reply:?}");
    samples.record("restore-import", "agent_data.import", &staged, reply);
    // Import only stages: no agent data changes until activation.
    assert_eq!(agent_rows(&rig), kept);
    assert_eq!(artifact_files(&rig), kept_files);

    let reply = receive_request(&rig, &door, &receiver, "agent_data.abort", &staged).await;
    assert_eq!(reply, Ok(json!({})));
    samples.record("restore-abort", "agent_data.abort", &staged, reply);
    // Aborting the restore drops its staging and leaves everything kept at the archive.
    assert_eq!(agent_rows(&rig), kept);
    assert_eq!(artifact_files(&rig), kept_files);
    assert!(rig
        .store
        .agent_move_incoming(ABORTED_RESTORE)
        .unwrap()
        .is_none());
    for (cut, step) in [(CUT, "released"), (ABORTED_RESTORE, "aborted")] {
        assert_eq!(
            rig.call(&door, "agent_data.status", &request(cut)).await,
            Ok(json!({"step": step}))
        );
    }

    // The same archive restores under a new cut after the aborted one.
    door.restore(RESTORE, Some(CUT));
    let diverged = request(RESTORE);
    let reply = rig.call(&door, "agent_data.diverged", &diverged).await;
    assert_eq!(reply, Ok(json!({"refs": [{"state": "at_cut"}]})));
    samples.record(
        "restore-again-diverged",
        "agent_data.diverged",
        &diverged,
        reply,
    );
    let restore = with_source(RESTORE);
    for (name, method) in [
        ("restore-again-import", "agent_data.import"),
        ("restore-again-activate", "agent_data.activate"),
    ] {
        if method == "agent_data.activate" {
            // Entorhinal records the agent as held here before activating it.
            rig.sql(
                "UPDATE entorhinal_residence SET status='held_here',epoch=43 WHERE agent_id='head'",
            );
        }
        let reply = receive_request(&rig, &door, &receiver, method, &restore).await;
        assert!(reply.is_ok(), "{method}: {reply:?}");
        samples.record(name, method, &restore, reply);
    }
    // Activation applies the restore: the archive tombstone goes and the head is adopted.
    let applied = agent_rows(&rig);
    assert!(applied["agent_move_tombstone"].is_empty());
    assert!(rig
        .store
        .runner_head_binding(AGENT)
        .unwrap()
        .unwrap()
        .adopted_at_ms
        .is_some());
    assert!(rig
        .store
        .get_agent_row(AGENT)
        .unwrap()
        .unwrap()
        .residence
        .is_some());
    assert!(prefrontal_base::artifacts_v2::cas_path(&rig.dir.join("files"), &file).exists());

    // `sourceCutId` belongs only to a restore's import, activate and abort.
    let refused = with_source("44444444444444444444444444444444");
    let reply = rig
        .call(&Door::default(), "agent_data.prepare", &refused)
        .await;
    assert_eq!(reply.clone().unwrap_err().code, RefusalCode::InvalidRequest);
    samples.record(
        "prepare-source-cut-refused",
        "agent_data.prepare",
        &refused,
        reply,
    );

    let root = vector_root();
    let actual = format!("{}\n", serde_json::to_string_pretty(&samples.0).unwrap());
    let sums = format!("{:x}  {SAMPLES}\n", Sha256::digest(actual.as_bytes()));
    if std::env::var_os("UPDATE_PREFRONTAL_AGENT_DATA_ARCHIVE_VECTORS").is_some() {
        fs::create_dir_all(&root).unwrap();
        fs::write(root.join(SAMPLES), &actual).unwrap();
        fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        fs::read_to_string(root.join(SAMPLES)).unwrap(),
        actual,
        "served reply drifted; regenerate with UPDATE_PREFRONTAL_AGENT_DATA_ARCHIVE_VECTORS=1"
    );
    assert_eq!(fs::read_to_string(root.join("SHA256SUMS")).unwrap(), sums);
}
