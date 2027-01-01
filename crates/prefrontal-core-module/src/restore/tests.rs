use std::{fs, path::PathBuf};

use prefrontal_core_store::{open_production_copy, production_descriptor};
use prefrontal_test_support::ScratchDir;
use rusqlite::Connection;

use super::{
    place::{place_with, undo_with, Step, UndoStep},
    *,
};

struct Rig {
    _scratch: ScratchDir,
    data: PathBuf,
    undo: PathBuf,
    handoff: PathBuf,
}

impl Rig {
    fn new() -> Self {
        let scratch = ScratchDir::new("restore-command");
        let data = scratch.join("data");
        let undo = scratch.join("undo");
        let handoff = scratch.join("handoff");
        fs::create_dir(&data).unwrap();
        fs::write(data.join("old-only"), b"keep me").unwrap();
        fs::create_dir(&undo).unwrap();
        fs::create_dir(&handoff).unwrap();
        Self {
            _scratch: scratch,
            data,
            undo,
            handoff,
        }
    }

    fn input<'a>(&'a self, entries: &'a [FolderEntry]) -> Place<'a> {
        Place {
            data: &self.data,
            undo: &self.undo,
            handoff: &self.handoff,
            entries,
            run: "rr_fixture",
            document_sha256: None,
            old_name: "Study",
            old_machine_id: "old-machine",
            copied_at_ms: 1,
            now: 2,
            this_computer: false,
            gone_fonsos: &[],
            checked_fonsos: None,
            allow_unreadable_here: false,
        }
    }

    fn staged(&self, run: &str) -> PathBuf {
        self.data.with_file_name(format!("data.restore-{run}"))
    }

    fn put_to_rest(&self, run: &str) -> impl PutToRest<Counts = u64> {
        StandIn(self.staged(run).join("store.db"))
    }

    fn filetree(&self) -> FolderEntry {
        fs::create_dir_all(self.handoff.join("answer-entry/nested")).unwrap();
        fs::write(self.handoff.join("answer-entry/nested/answer"), b"restored").unwrap();
        entry(
            "prefrontal/sidekick-answers",
            "answer-entry",
            "sidekick-answers",
        )
    }

    fn db_entry(&self) -> (FolderEntry, PathBuf) {
        fs::create_dir(self.handoff.join("db-entry")).unwrap();
        (
            entry("prefrontal/store", "db-entry", "store.db"),
            self.handoff.join("db-entry/store.db"),
        )
    }
}

fn entry(id: &str, path: &str, to: &str) -> FolderEntry {
    let mut entry = FolderEntry::new(id, path);
    entry.to = Some(to.into());
    entry.to_is = Some(
        if to.ends_with(".db") {
            "file"
        } else {
            "folder"
        }
        .into(),
    );
    entry
}

struct StandIn(PathBuf);

mod accepted_before_tests;

impl PutToRest for StandIn {
    type Counts = u64;

    fn put_to_rest(
        &self,
        _store: &AlfonsoCoreStore,
        restored: &Restored<'_>,
        progress: &mut dyn FnMut(u64),
    ) -> Result<u64, Refusal> {
        let c = Connection::open(&self.0).unwrap();
        c.execute(
            "INSERT OR REPLACE INTO module_config (key, value_json, updated_at) VALUES ('restored', json_object('run', ?1), 0)",
            [restored.run],
        ).unwrap();
        progress(1);
        Ok(1)
    }
}

#[test]
fn place_can_open_as_an_ordinary_store_and_undo_preserves_both_folders() {
    let rig = Rig::new();
    let (db, source) = rig.db_entry();
    let original = rig._scratch.join("original/store.db");
    drop(
        open_production_copy(
            original.to_str().unwrap(),
            AlfonsoCoreStore::open_cut_release,
        )
        .unwrap(),
    );
    fs::copy(&original, &source).unwrap();
    let before = fs::read(&source).unwrap();
    let entries = [
        db,
        rig.filetree(),
        entry("prefrontal/future", "unknown", "never-placed"),
    ];
    fs::create_dir(rig.handoff.join("unknown")).unwrap();
    fs::write(rig.handoff.join("unknown/payload"), b"ignore this entry").unwrap();
    let input = rig.input(&entries);
    let progress = Progress::default();
    assert_eq!(
        place(&input, &rig.put_to_rest(input.run), &progress),
        Ok(Placed::Placed(Some(1)))
    );
    assert_eq!(progress.counts().rest_steps, 1);
    assert!(progress.counts().sqlite_steps > 0);
    assert_eq!(fs::read(&source).unwrap(), before);
    assert_eq!(
        fs::read(rig.data.join("sidekick-answers/nested/answer")).unwrap(),
        b"restored"
    );
    assert!(!rig.data.join("never-placed").exists());
    for base in ["store.db", "archive.db"] {
        assert!(!rig.data.join(format!("{base}-wal")).exists());
        assert!(!rig.data.join(format!("{base}-shm")).exists());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            rig.data.metadata().unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            rig.data
                .join("store.db")
                .metadata()
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
    let descriptor = production_descriptor(rig.data.join("store.db").to_str().unwrap());
    drop(AlfonsoCoreStore::open_cut_release(&descriptor).unwrap());
    assert_eq!(
        place(&input, &rig.put_to_rest(input.run), &progress),
        Ok(Placed::Placed(None))
    );
    assert_eq!(undo(&rig.data, &rig.undo), Ok(Undone::Undone));
    assert_eq!(undo(&rig.data, &rig.undo), Ok(Undone::Nothing));
    assert_eq!(fs::read(rig.data.join("old-only")).unwrap(), b"keep me");
    assert_eq!(
        fs::read(rig.undo.join("taken-back/sidekick-answers/nested/answer")).unwrap(),
        b"restored"
    );
}

#[test]
fn undo_recovers_at_each_place_step_then_leaves_the_result_alone() {
    for step in [
        Step::Leased,
        Step::StagingCreated,
        Step::Copied,
        Step::Opened,
        Step::Rested,
        Step::Closed,
        Step::Synced,
        Step::OldRenamed,
        Step::OldSynced,
        Step::NewRenamed,
        Step::NewSynced,
    ] {
        let rig = Rig::new();
        let entries = [rig.filetree()];
        let input = rig.input(&entries);
        let result = place_with(
            &input,
            &rig.put_to_rest(input.run),
            &Progress::default(),
            false,
            |at| step == at,
        );
        assert_eq!(result, Err(Refusal::CutOff), "{step:?}");
        if matches!(step, Step::OldRenamed | Step::OldSynced) {
            assert_eq!(
                place(&input, &rig.put_to_rest(input.run), &Progress::default()),
                Err(Refusal::CutOff)
            );
        }
        let exchanged = matches!(
            step,
            Step::OldRenamed | Step::OldSynced | Step::NewRenamed | Step::NewSynced
        );
        assert_eq!(
            undo(&rig.data, &rig.undo),
            Ok(if exchanged {
                Undone::Undone
            } else {
                Undone::Nothing
            }),
            "{step:?}"
        );
        assert_eq!(undo(&rig.data, &rig.undo), Ok(Undone::Nothing));
        assert_eq!(
            fs::read(rig.data.join("old-only")).unwrap(),
            b"keep me",
            "{step:?}"
        );
    }
}

#[test]
fn start_without_data_is_repeatable_and_undo_preserves_the_restored_data() {
    let rig = Rig::new();
    fs::remove_dir_all(&rig.data).unwrap();
    let entries = [rig.filetree()];
    let input = rig.input(&entries);
    let progress = Progress::default();
    assert_eq!(
        place(&input, &rig.put_to_rest(input.run), &progress),
        Ok(Placed::Placed(Some(1)))
    );
    assert_eq!(
        place(&input, &rig.put_to_rest(input.run), &progress),
        Ok(Placed::Placed(None))
    );
    assert_eq!(undo(&rig.data, &rig.undo), Ok(Undone::Undone));
    assert!(!rig.data.exists());
    assert!(rig.undo.join("taken-back/store.db").exists());
    assert_eq!(undo(&rig.data, &rig.undo), Ok(Undone::Nothing));
}

#[test]
fn undo_onto_no_data_recovers_from_each_place_cut() {
    for step in [
        Step::Leased,
        Step::StagingCreated,
        Step::Copied,
        Step::Opened,
        Step::Rested,
        Step::Closed,
        Step::Synced,
        Step::NothingMarked,
        Step::NothingSynced,
        Step::NewRenamed,
        Step::NewSynced,
    ] {
        let rig = Rig::new();
        fs::remove_dir_all(&rig.data).unwrap();
        let entries = [rig.filetree()];
        let input = rig.input(&entries);
        assert_eq!(
            place_with(
                &input,
                &rig.put_to_rest(input.run),
                &Progress::default(),
                false,
                |at| at == step
            ),
            Err(Refusal::CutOff),
            "{step:?}"
        );
        let was_placed = matches!(step, Step::NewRenamed | Step::NewSynced);
        assert_eq!(
            undo(&rig.data, &rig.undo),
            Ok(if was_placed {
                Undone::Undone
            } else {
                Undone::Nothing
            }),
            "{step:?}"
        );
        assert!(!rig.data.exists(), "{step:?}");
        assert!(!rig.undo.join("nothing-here").exists(), "{step:?}");
        assert_eq!(
            rig.undo
                .join("taken-back/sidekick-answers/nested/answer")
                .exists(),
            was_placed,
            "{step:?}"
        );
        assert_eq!(undo(&rig.data, &rig.undo), Ok(Undone::Nothing));
    }
}

#[test]
fn undo_onto_no_data_recovers_from_each_undo_cut() {
    for step in [
        UndoStep::TakenBack,
        UndoStep::TakenBackSynced,
        UndoStep::MarkerRemoved,
    ] {
        let rig = Rig::new();
        fs::remove_dir_all(&rig.data).unwrap();
        let entries = [rig.filetree()];
        let input = rig.input(&entries);
        place(&input, &rig.put_to_rest(input.run), &Progress::default()).unwrap();
        assert_eq!(
            undo_with(&rig.data, &rig.undo, |at| at == step),
            Err(Refusal::CutOff),
            "{step:?}"
        );
        assert_eq!(
            undo(&rig.data, &rig.undo),
            Ok(if step == UndoStep::MarkerRemoved {
                Undone::Nothing
            } else {
                Undone::Undone
            }),
            "{step:?}"
        );
        assert!(!rig.data.exists(), "{step:?}");
        assert_eq!(
            fs::read(rig.undo.join("taken-back/sidekick-answers/nested/answer")).unwrap(),
            b"restored"
        );
        assert_eq!(undo(&rig.data, &rig.undo), Ok(Undone::Nothing));
    }
}

#[test]
fn held_store_refuses_before_copying_or_reaping_staging() {
    let rig = Rig::new();
    let entries = [rig.filetree()];
    let input = rig.input(&entries);
    let descriptor = production_descriptor(rig.data.join("store.db").to_str().unwrap());
    let _hold = cortexkit_store::acquire_store_lease(&descriptor).unwrap();
    let staging = rig.staged(input.run);
    fs::create_dir(&staging).unwrap();
    let progress = Progress::default();
    assert_eq!(
        place(&input, &rig.put_to_rest(input.run), &progress),
        Err(Refusal::InUse)
    );
    assert!(staging.exists());
    assert_eq!(progress.counts(), ProgressCounts::default());
    assert!(rig.data.join("old-only").exists());
}

#[test]
fn byte_copy_reaps_only_this_runs_staging_and_keeps_handoff() {
    let rig = Rig::new();
    let entries = [rig.filetree()];
    let input = rig.input(&entries);
    let stage = rig.staged(input.run);
    let neighbour = rig.staged("rr_fixture-more");
    for path in [&stage, &neighbour] {
        fs::create_dir(path).unwrap();
        fs::write(path.join("unrelated"), b"unrelated").unwrap();
    }
    let progress = Progress::default();
    let inventory = files::Inventory::read(&rig.handoff, &entries).unwrap();
    let parent = rig.data.parent().unwrap();
    assert_eq!(inventory.needs_bytes_with(parent, |_, _| false), 8);
    assert_eq!(inventory.needs_bytes_with(parent, |_, _| true), 0);
    assert_eq!(
        place_with(
            &input,
            &rig.put_to_rest(input.run),
            &progress,
            false,
            |_| false
        ),
        Ok(Placed::Placed(Some(1)))
    );
    assert_eq!(progress.counts().bytes, 8);
    assert!(!stage.exists());
    assert!(!rig.data.join("unrelated").exists());
    assert_eq!(fs::read(neighbour.join("unrelated")).unwrap(), b"unrelated");
    assert_eq!(
        fs::read(rig.handoff.join("answer-entry/nested/answer")).unwrap(),
        b"restored"
    );
}

#[test]
fn newer_and_damaged_backups_are_refused_without_exchanging() {
    let rig = Rig::new();
    let (entry, source) = rig.db_entry();
    let c = Connection::open(&source).unwrap();
    c.execute_batch(
        "CREATE TABLE cortexkit_schema_version (namespace TEXT, version INTEGER);
                     INSERT INTO cortexkit_schema_version VALUES ('baseline', 999);",
    )
    .unwrap();
    drop(c);
    let entries = [entry];
    let input = rig.input(&entries);
    let check_it = || check(&rig.handoff, &entries, &rig.data);
    let place_it = || place(&input, &rig.put_to_rest(input.run), &Progress::default());
    assert_eq!(check_it(), Err(Refusal::UpdateRequired));
    assert_eq!(place_it(), Err(Refusal::UpdateRequired));
    fs::write(&source, b"this is not SQLite").unwrap();
    assert_eq!(place_it(), Err(Refusal::FolderUnreadable));
    assert_eq!(fs::read(rig.data.join("old-only")).unwrap(), b"keep me");
    assert!(!rig.staged(input.run).exists());
    assert!(!rig.undo.join("data").exists());
}

#[test]
fn an_advertised_newer_backup_requires_an_update_even_with_an_unknown_schema_lineage() {
    let rig = Rig::new();
    let (mut entry, source) = rig.db_entry();
    let db = Connection::open(source).unwrap();
    db.execute_batch(
        "CREATE TABLE cortexkit_schema_version (namespace TEXT, version INTEGER);
        INSERT INTO cortexkit_schema_version VALUES ('future', 1000000);",
    )
    .unwrap();
    drop(db);
    assert!(check(&rig.handoff, &[entry.clone()], &rig.data).is_ok());
    entry.formats.insert("store.db".into(), 1_000_000);
    let entries = [entry];
    let input = rig.input(&entries);
    assert_eq!(
        check(&rig.handoff, &entries, &rig.data),
        Err(Refusal::UpdateRequired)
    );
    assert_eq!(
        place(&input, &rig.put_to_rest(input.run), &Progress::default()),
        Err(Refusal::UpdateRequired)
    );
    assert!(rig.data.join("old-only").exists());
    assert!(!rig.undo.join("data").exists());
}

#[test]
fn flushing_the_staged_files_reports_progress_for_each_file() {
    let rig = Rig::new();
    let stage = rig.staged("rr_fixture");
    fs::create_dir_all(stage.join("nested")).unwrap();
    fs::write(stage.join("store.db"), b"db").unwrap();
    fs::write(stage.join("nested/answer"), b"answer").unwrap();
    let progress = Progress::default();
    files::sync_staging(&stage, &progress).unwrap();
    assert_eq!(progress.counts().files_synced, 2);
}

#[test]
fn explicit_file_destination_requires_its_kind_and_exactly_one_file() {
    let rig = Rig::new();
    let (mut entry, source) = rig.db_entry();
    let inventory = |entry| files::Inventory::read(&rig.handoff, &[entry]).map(|_| ());
    assert_eq!(inventory(entry.clone()), Err(Refusal::FolderUnreadable));
    fs::write(&source, b"one file").unwrap();
    for kind in [None, Some("unrecognized".into()), Some("folder".into())] {
        entry.to_is = kind;
        assert_eq!(inventory(entry.clone()), Err(Refusal::FolderUnreadable));
    }
    entry.to_is = Some("file".into());
    fs::write(source.with_file_name("another-file"), b"extra file").unwrap();
    assert_eq!(inventory(entry), Err(Refusal::FolderUnreadable));
}

#[cfg(unix)]
#[test]
fn link_in_handoff_is_refused_without_touching_its_target() {
    let rig = Rig::new();
    let entries = [rig.filetree()];
    let input = rig.input(&entries);
    std::os::unix::fs::symlink(
        rig.data.join("old-only"),
        rig.handoff.join("answer-entry/nested/link"),
    )
    .unwrap();
    assert_eq!(
        check(&rig.handoff, &entries, &rig.data),
        Err(Refusal::FolderUnreadable)
    );
    assert_eq!(
        place(&input, &rig.put_to_rest(input.run), &Progress::default()),
        Err(Refusal::FolderUnreadable)
    );
    assert_eq!(fs::read(rig.data.join("old-only")).unwrap(), b"keep me");
    assert!(!rig.staged(input.run).exists());
}

pub(super) fn minimal_agents(c: &Connection, ids: &[(&str, &str, &str)]) {
    c.execute_batch("CREATE TABLE machine_binding(machine_id TEXT PRIMARY KEY, binding_kind TEXT);
                     INSERT INTO machine_binding VALUES ('local-machine', 'local'), ('remote-machine', 'remote');
                     CREATE TABLE agent(agent_id TEXT PRIMARY KEY, name TEXT, residence_machine_id TEXT, terminal_reason TEXT, role TEXT DEFAULT 'head');").unwrap();
    for &(id, name, machine) in ids {
        c.execute(
            "INSERT INTO agent (agent_id,name,residence_machine_id,terminal_reason) VALUES (?1, ?2, ?3, NULL)",
            [id, name, machine],
        )
        .unwrap();
    }
}

#[test]
fn here_reads_wal_only_fonsos_and_does_not_change_here() {
    let rig = Rig::new();
    assert_eq!(here(&rig.data), HereNow::Fonsos(vec![]));
    let path = rig.data.join("store.db");
    let writer = Connection::open(&path).unwrap();
    writer
        .execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;")
        .unwrap();
    minimal_agents(
        &writer,
        &[
            ("agent_1", "Juniper", "local-machine"),
            ("agent_2", "Larch", "remote-machine"),
        ],
    );
    let before = fs::read(&path).unwrap();
    assert_eq!(
        here(&rig.data),
        HereNow::Fonsos(vec![Fonso {
            id: "agent_1".into(),
            name: "Juniper".into()
        }])
    );
    assert_eq!(fs::read(&path).unwrap(), before);
    assert_eq!(fs::read(rig.data.join("old-only")).unwrap(), b"keep me");
    assert!(!rig.undo.join("data").exists());
    drop(writer);
    assert!(matches!(here(&rig.data), HereNow::Fonsos(fonsos) if fonsos.len() == 1));
}

#[test]
fn check_reads_old_counts_without_migrating_and_only_names_losses() {
    let rig = Rig::new();
    let (db, source) = rig.db_entry();
    let c = Connection::open(&source).unwrap();
    minimal_agents(&c, &[("kept", "Pine", "local-machine")]);
    c.execute_batch(
        "CREATE TABLE cortexkit_schema_version(namespace TEXT, version INTEGER);
                     INSERT INTO cortexkit_schema_version VALUES ('quick_sessions', 1);",
    )
    .unwrap();
    drop(c);
    let here_db = rig.data.join("store.db");
    let c = Connection::open(&here_db).unwrap();
    minimal_agents(
        &c,
        &[
            ("kept", "Pine", "local-machine"),
            ("lost", "Larch", "local-machine"),
        ],
    );
    drop(c);
    let before = fs::read(&source).unwrap();
    let here_before = fs::read(&here_db).unwrap();
    let report = check(&rig.handoff, &[db], &rig.data).unwrap();
    assert_eq!(
        report.comes_back,
        BackupCounts {
            fonsos: Some(1),
            quick_sessions: None
        }
    );
    assert_eq!(
        report.here_now,
        HereNow::Fonsos(vec![Fonso {
            id: "lost".into(),
            name: "Larch".into()
        }])
    );
    assert_eq!(fs::read(&source).unwrap(), before);
    assert_eq!(fs::read(&here_db).unwrap(), here_before);

    // Build the repository's baseline fixture, without any later migrations.
    let baseline_source = rig._scratch.join("baseline-source/store.db");
    let baseline =
        cortexkit_store::open_sqlite(&production_descriptor(baseline_source.to_str().unwrap()))
            .unwrap();
    baseline
        .migrate(
            prefrontal_core_store::baseline::NAMESPACE,
            &[cortexkit_store::Migration {
                version: prefrontal_core_store::baseline::VERSION,
                statements: prefrontal_core_store::baseline::SQL,
            }],
        )
        .unwrap();
    drop(baseline);
    fs::copy(baseline_source, &source).unwrap();
    let before = fs::read(&source).unwrap();
    let db = entry("prefrontal/store", "db-entry", "store.db");
    assert_eq!(
        check(&rig.handoff, &[db], &rig.data).unwrap().comes_back,
        BackupCounts {
            fonsos: Some(0),
            quick_sessions: Some(0)
        }
    );
    assert_eq!(fs::read(&source).unwrap(), before);
}

#[test]
fn unapproved_live_fonso_prevents_exchange() {
    let rig = Rig::new();
    let path = rig.data.join("store.db");
    let c = Connection::open(&path).unwrap();
    minimal_agents(&c, &[("lost", "Larch", "local-machine")]);
    drop(c);
    let entries = [rig.filetree()];
    let mut input = rig.input(&entries);
    let before = fs::read(&path).unwrap();
    let progress = Progress::default();
    assert_eq!(
        place(&input, &rig.put_to_rest(input.run), &progress),
        Err(Refusal::PlanChanged)
    );
    assert_eq!(fs::read(&path).unwrap(), before);
    assert!(!rig.staged(input.run).exists());
    assert_eq!(progress.counts().rest_steps, 0);
    let approved = ["lost".into()];
    input.gone_fonsos = &approved;
    let old_name = [Fonso {
        id: "lost".into(),
        name: "Was Larch".into(),
    }];
    input.checked_fonsos = Some(&old_name);
    assert_eq!(
        place(&input, &rig.put_to_rest(input.run), &progress),
        Err(Refusal::PlanChanged)
    );
    assert_eq!(fs::read(&path).unwrap(), before);
    let current_name = [Fonso {
        id: "lost".into(),
        name: "Larch".into(),
    }];
    input.checked_fonsos = Some(&current_name);
    assert_eq!(
        place(&input, &rig.put_to_rest(input.run), &progress),
        Ok(Placed::PlacedWithoutReceipts(1))
    );
    assert_eq!(fs::read(rig.undo.join("data/store.db")).unwrap(), before);
}

#[test]
fn a_transient_sidecar_error_before_the_lease_cannot_hide_local_chats() {
    let rig = Rig::new();
    let (entry, backup) = rig.db_entry();
    let path = rig.data.join("store.db");
    drop(open_production_copy(path.to_str().unwrap(), AlfonsoCoreStore::open_cut_release).unwrap());
    fs::copy(&path, backup).unwrap();
    Connection::open(&path).unwrap().execute_batch(
        "INSERT INTO quick_session_names VALUES('here','qs_here');
         INSERT INTO quick_session_requests(request_key,method,fingerprint) VALUES('here','session.open','saved');
         INSERT INTO quick_sessions(id,session,folder,persona,persona_version,persona_incarnation,
              persona_revision_json,persona_templates_json,model_provider,model_id,runner,harness,scope,created_at_ms,
              open_request_key,opened)
         VALUES('qs_here','here','/here','persona','1','I','{}','{}','provider','model','broca','broca','here',1,'here',1);"
    ).unwrap();
    // The destination check cannot read the sidecar until the lease is ours.
    let sidecar = rig.data.join("store.db-journal");
    fs::create_dir(&sidecar).unwrap();
    assert!(store_here(&rig.data).is_err());
    let entries = [entry];
    let input = rig.input(&entries);
    let result = place_with(
        &input,
        &command::PutToRest,
        &Progress::default(),
        false,
        |step| {
            if step == Step::Leased {
                fs::remove_dir(&sidecar).unwrap();
            }
            false
        },
    );
    assert_eq!(result, Ok(Placed::Placed(Some(()))));
    let store = Connection::open(path).unwrap();
    let local: String = store
        .query_row(
            "SELECT folder FROM quick_sessions WHERE id='qs_here' AND opened=1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(local, "/here");
}

#[test]
fn a_log_without_its_database_is_unreadable_not_empty() {
    let rig = Rig::new();
    fs::remove_file(rig.data.join("store.db")).ok();
    let log = rig.data.join("store.db-wal");
    fs::write(&log, b"").unwrap();
    assert_eq!(here(&rig.data), HereNow::Fonsos(Vec::new()));
    fs::write(&log, b"newest data").unwrap();
    assert_eq!(here(&rig.data), HereNow::Unreadable);
    assert_eq!(
        check(&rig.handoff, &[rig.filetree()], &rig.data)
            .unwrap()
            .here_now,
        HereNow::Unreadable
    );
}

#[test]
fn unreadable_store_requires_the_unreadable_row_and_is_saved_byte_for_byte() {
    let rig = Rig::new();
    let entries = [rig.filetree()];
    let mut input = rig.input(&entries);
    let progress = Progress::default();
    let pass = rig.put_to_rest(input.run);
    let store = rig.data.join("store.db");
    input.allow_unreadable_here = true;
    assert_eq!(place(&input, &pass, &progress), Err(Refusal::PlanChanged));
    let damaged = b"\x98\xff\x02\xa5garbled database";
    fs::write(&store, damaged).unwrap();
    assert_eq!(here(&rig.data), HereNow::Unreadable);
    assert_eq!(
        check(&rig.handoff, &entries, &rig.data).unwrap().here_now,
        HereNow::Unreadable
    );
    input.allow_unreadable_here = false;
    assert_eq!(place(&input, &pass, &progress), Err(Refusal::PlanChanged));
    assert_eq!(fs::read(&store).unwrap(), damaged);
    input.allow_unreadable_here = true;
    assert_eq!(
        place(&input, &pass, &progress),
        Ok(Placed::PlacedWithoutReceipts(1))
    );
    assert_eq!(fs::read(rig.undo.join("data/store.db")).unwrap(), damaged);
    assert_eq!(here(&rig.data), HereNow::Fonsos(Vec::new()));
    assert_eq!(
        undo(&rig.data, &rig.undo),
        Ok(Undone::UndoneWithoutReceipts)
    );
    assert_eq!(fs::read(&store).unwrap(), damaged);
}

#[test]
fn the_files_of_a_fonso_without_a_project_come_back_to_its_folder() {
    let rig = Rig::new();
    let work = rig
        .handoff
        .join("files-entry/agent_example/workspace/notes");
    fs::create_dir_all(&work).unwrap();
    fs::write(work.join("plan.md"), b"milk, eggs").unwrap();
    let entries = [entry("prefrontal/agent-files", "files-entry", "agents")];
    let input = rig.input(&entries);
    place(&input, &rig.put_to_rest(input.run), &Progress::default()).unwrap();
    assert_eq!(
        fs::read(
            rig.data
                .join("agents/agent_example/workspace/notes/plan.md")
        )
        .unwrap(),
        b"milk, eggs"
    );
}
