use super::*;
use prefrontal_core_store::{dev_descriptor, open_cut_migrated_for_tests, ScratchDir};
use rusqlite::{params, Connection};
use std::future::ready;

/// What follows in a notice whose files aren't known.
const WITHOUT_A_LIST: &str = "saved beside each one. The list of files isn't available. Look for the copies beside your files, compare each pair and merge what you need.";

struct Fixture {
    store: AlfonsoCoreStore,
    conn: Connection,
    samples: Value,
    dir: ScratchDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = ScratchDir::new("project-files-watch");
        let path = dir.join("store.db");
        let store = open_cut_migrated_for_tests(&dev_descriptor(
            "project-files-watch",
            path.to_string_lossy(),
        ))
        .unwrap();
        let conn = Connection::open(path).unwrap();
        conn.execute_batch(
            "INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state)
             VALUES ('sample-local','local','local'),('sample-peer','remote','paired');",
        )
        .unwrap();
        let samples = serde_json::from_slice(include_bytes!(
            "../../tests/fixtures/engram-project-files-v1/replies.json"
        ))
        .unwrap();
        Self {
            store,
            conn,
            samples,
            dir,
        }
    }

    fn reopen(self) -> Self {
        let Self {
            store,
            conn,
            samples,
            dir,
        } = self;
        drop(store);
        let store = AlfonsoCoreStore::open_cut_release(&dev_descriptor(
            "project-files-watch",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        Self {
            store,
            conn,
            samples,
            dir,
        }
    }

    fn add_agent(&self, id: &str, role: &str, project: &str, root: &str, retired: bool) {
        self.conn.execute(
            "INSERT INTO agent_identity_replica_agent
             (agent_id,name,tag,role,project_id,name_version,name_normalization_version,
              labels_json,created_at_ms,updated_at_ms,terminal_reason,terminal_at_ms,generation,row_json)
             VALUES (?1,?1,?1,?2,?3,1,1,'[]',1,1,?4,?5,1,'{}')",
            params![id, role, project, retired.then_some("deleted"), retired.then_some(1)],
        ).unwrap();
        self.conn.execute(
            "INSERT INTO agent_residence
             (agent_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,
              residence_state,updated_at_ms)
             SELECT ?1,machine_id,'broca',?2,1,'live',1 FROM machine_binding WHERE binding_kind='local'",
            params![id, json!({"session": id, "project_root": root}).to_string()],
        ).unwrap();
    }

    fn add_matching_head(&self) {
        self.add_agent(
            "target-head",
            "head",
            "example-project",
            &self.folder("target"),
            false,
        );
    }

    fn folder(&self, name: &str) -> String {
        self.dir.join(name).to_str().unwrap().to_owned()
    }

    fn reply(&self, key: &str) -> Value {
        let mut reply = self.samples["samples"][key]["reply"].clone();
        // The wire samples use POSIX paths. The watcher routes notices to native local folders.
        let localize_target = |target: &mut Value| {
            assert_eq!(target["targetRoot"], "/example/target");
            target["targetRoot"] = json!(self.folder("target"));
        };
        match key {
            "watch-pushed-row" | "watch-replayed-row" => localize_target(&mut reply),
            "sources" => {
                for target in reply["result"].as_array_mut().unwrap() {
                    localize_target(target);
                }
            }
            _ => {}
        }
        reply
    }

    async fn frame(&self, reply: Value, sources: Option<Value>) {
        let mut requested = false;
        handle_frame(
            &self.store,
            &serde_json::to_vec(&reply).unwrap(),
            |params| {
                requested = true;
                assert_eq!(params, json!({"projectId": "example-project"}));
                ready(Ok(serde_json::to_vec(
                    &sources.as_ref().expect("no sources request expected"),
                )
                .unwrap()))
            },
        )
        .await
        .unwrap();
        assert_eq!(requested, sources.is_some());
    }

    fn notices(&self) -> Vec<(String, String)> {
        self.conn
            .prepare("SELECT target_id,notice_json FROM inbox_item ORDER BY insert_seq")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }
}

#[tokio::test]
async fn conflict_notifies_only_the_projects_local_live_head_with_paths() {
    let f = Fixture::new();
    f.add_matching_head();
    let target = f.folder("target");
    f.add_agent("other-project", "head", "other-project", &target, false);
    f.add_agent("retired-head", "head", "example-project", &target, true);
    f.add_agent("hiree", "hiree", "example-project", &target, false);
    f.frame(f.reply("watch-open"), None).await;
    f.frame(f.reply("watch-pushed-row"), Some(f.reply("sources")))
        .await;
    let notices = f.notices();
    assert_eq!(notices.len(), 1);
    assert_eq!(notices[0].0, "target-head");
    assert!(notices[0].1.contains(
        "Files brought over from Example computer changed on both computers, so 1 file(s)"
    ));
    assert!(notices[0].1.contains(
        r"beside each one. Compare each pair and merge what you need:\ndocs/conflict → docs/conflict.from-Example computer"
    ));
}

#[tokio::test]
async fn conflict_does_not_notify_a_head_in_another_folder_or_on_another_computer() {
    let f = Fixture::new();
    f.add_agent(
        "target-head",
        "head",
        "example-project",
        &f.folder("other"),
        false,
    );
    f.frame(f.reply("watch-pushed-row"), Some(f.reply("sources")))
        .await;
    assert!(f.notices().is_empty());

    f.conn.execute(
        "UPDATE agent_residence SET residence_machine_id='sample-peer', residence_address_json=?1
         WHERE agent_id='target-head'",
        [json!({"session": "target-head", "project_root": f.folder("target")}).to_string()],
    ).unwrap();
    let mut row = f.reply("watch-pushed-row");
    row["seq"] = json!(3);
    f.frame(row, Some(f.reply("sources"))).await;
    assert!(f.notices().is_empty());
}

#[tokio::test]
async fn source_details_require_the_same_folder_and_generation_and_are_capped() {
    let f = Fixture::new();
    f.add_matching_head();
    let mut sources = f.reply("sources");
    let mut other_folder = sources["result"][0].clone();
    other_folder["targetRoot"] = json!(f.folder("other"));
    sources["result"][0]["generation"] = json!(3);
    sources["result"].as_array_mut().unwrap().push(other_folder);
    f.frame(f.reply("watch-pushed-row"), Some(sources)).await;
    let notices = f.notices();
    assert_eq!(notices.len(), 1);
    assert!(notices[0].1.contains(
        "Files brought over from Example computer changed on both computers, so 1 file(s)"
    ));
    assert!(notices[0].1.contains(WITHOUT_A_LIST));
    assert!(!notices[0].1.contains("docs/conflict"));

    let mut row = f.reply("watch-pushed-row");
    row["seq"] = json!(3);
    row["conflicts"] = json!(9);
    let mut sources = f.reply("sources");
    sources["result"][0]["lastBring"]["conflicts"] = json!({
        "count": 9,
        "items": (1..=6).map(|i| json!({"path": format!("file-{i}"), "copy": format!("copy-{i}")})).collect::<Vec<_>>(),
    });
    f.frame(row, Some(sources)).await;
    let notices = f.notices();
    assert_eq!(notices.len(), 2);
    let text = &notices[1].1;
    assert!(text.contains(
        "Files brought over from Example computer changed on both computers, so 9 file(s)"
    ));
    assert!(text.contains("file-5 → copy-5"));
    assert!(!text.contains("file-6"));
}

#[tokio::test]
async fn zero_conflicts_checkpoints_without_notifying_or_querying_sources() {
    let f = Fixture::new();
    f.add_matching_head();
    let mut row = f.reply("watch-pushed-row");
    row["conflicts"] = json!(0);
    f.frame(row, None).await;
    assert!(f.notices().is_empty());
    assert_eq!(watch_params(&f.store).unwrap(), json!({"afterSeq": 2}));
}

#[tokio::test]
async fn a_row_served_again_after_a_reopen_notifies_once() {
    let f = Fixture::new();
    f.add_matching_head();
    assert_eq!(watch_params(&f.store).unwrap(), json!({}));
    f.frame(f.reply("watch-open"), None).await;
    f.frame(f.reply("watch-pushed-row"), Some(f.reply("sources")))
        .await;
    let f = f.reopen();
    assert_eq!(watch_params(&f.store).unwrap(), json!({"afterSeq": 2}));
    f.frame(f.reply("watch-reopen"), None).await;
    f.frame(f.reply("watch-replayed-row"), Some(f.reply("sources")))
        .await;
    assert_eq!(f.notices().len(), 1);
    assert_eq!(watch_params(&f.store).unwrap(), json!({"afterSeq": 2}));
}

/// Engram says `gap: false` or `gap: true` after its store went back,
/// depending on its version.
#[tokio::test]
async fn rows_below_the_cursor_after_engrams_store_went_back_still_notify() {
    for open in ["watch-open", "watch-gap"] {
        let f = Fixture::new();
        f.add_matching_head();
        f.frame(f.reply("watch-pushed-row"), Some(f.reply("sources")))
            .await;
        let mut last = f.reply("watch-pushed-row");
        last["seq"] = json!(9);
        last["conflicts"] = json!(0);
        f.frame(last, None).await;
        assert_eq!(watch_params(&f.store).unwrap(), json!({"afterSeq": 9}));

        f.frame(f.reply(open), None).await;
        // The restored store gives out number 2 again, for a later bring.
        for seq in [2, 3] {
            let mut row = f.reply("watch-pushed-row");
            row["seq"] = json!(seq);
            row["at"] = json!(row["at"].as_i64().unwrap() + 60_000 * seq);
            f.frame(row, Some(f.reply("sources"))).await;
            assert_eq!(f.notices().len(), seq as usize, "{open}");
            assert_eq!(watch_params(&f.store).unwrap(), json!({"afterSeq": seq}));
        }
    }
}

#[tokio::test]
async fn gap_continues_with_the_rows_engram_serves() {
    let f = Fixture::new();
    f.add_matching_head();
    let mut earlier = f.reply("watch-pushed-row");
    earlier["seq"] = json!(1);
    earlier["conflicts"] = json!(0);
    f.frame(earlier, None).await;
    f.frame(f.reply("watch-gap"), None).await;
    assert_eq!(watch_params(&f.store).unwrap(), json!({"afterSeq": 1}));
    f.frame(f.reply("watch-replayed-row"), Some(f.reply("sources")))
        .await;
    assert_eq!(f.notices().len(), 1);
    assert_eq!(watch_params(&f.store).unwrap(), json!({"afterSeq": 2}));
}

#[tokio::test]
async fn a_refused_file_list_files_the_short_notice_and_saves_the_position() {
    let f = Fixture::new();
    f.add_matching_head();
    let row = serde_json::to_vec(&f.reply("watch-pushed-row")).unwrap();
    // A lost connection says nothing about the files, so the row must come again.
    handle_frame(&f.store, &row, |_| {
        ready(Err(CallError::OutcomeUnknown("connection lost".into())))
    })
    .await
    .unwrap_err();
    assert!(f.notices().is_empty());
    assert_eq!(watch_params(&f.store).unwrap(), json!({}));

    handle_frame(&f.store, &row, |_| {
        ready(Err(CallError::Module(subc_protocol::ErrorBody::new(
            "project_not_here",
            "No folder for this project is bound on this computer.",
        ))))
    })
    .await
    .unwrap();
    let notices = f.notices();
    assert_eq!(notices.len(), 1);
    assert!(notices[0].1.contains(
        "Files brought over from Example computer changed on both computers, so 1 file(s)"
    ));
    assert!(notices[0].1.contains(WITHOUT_A_LIST));
    assert!(!notices[0].1.contains("docs/conflict"));
    assert_eq!(watch_params(&f.store).unwrap(), json!({"afterSeq": 2}));
}
