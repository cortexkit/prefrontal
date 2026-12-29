use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
    process::Command,
};

use cortexkit_restore::{
    answer::{codes, read_lines, AnswerResult, ReadOutput},
    call::Call,
    folder::{restore_json_sha256, Computer, FolderEntry, Handoff},
};
use prefrontal_core_store::{
    agent_registry::AgentRole, open_production_copy, production_descriptor, restore_check,
    AlfonsoCoreStore,
};
use prefrontal_test_support::{stage_test_binary, ScratchDir};

struct Rig {
    home: ScratchDir,
    binary: PathBuf,
    data: PathBuf,
    folder: PathBuf,
    undo: PathBuf,
}

impl Rig {
    fn new() -> Self {
        let home = ScratchDir::new("restore-binary");
        let binary = stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-prefrontal")));
        let data = home.join("xdg-data/cortexkit/prefrontal");
        let folder = home.join("backup");
        let undo = home.join("undo");
        fs::create_dir(&undo).unwrap();
        fs::create_dir_all(&data).unwrap();
        fs::create_dir_all(folder.join("db-entry")).unwrap();
        let rig = Self {
            home,
            binary,
            data,
            folder,
            undo,
        };
        rig.prepare_handoff();
        rig
    }

    fn prepare_handoff(&self) {
        let mut entry = FolderEntry::new("prefrontal/store", "db-entry");
        entry.to = Some("store.db".into());
        entry.to_is = Some("file".into());
        Handoff::new("prefrontal", vec![entry])
            .with_computer(Computer {
                name: Some("Study".into()),
                ..Computer::default()
            })
            .with_undo(self.undo.to_str().unwrap())
            .write(&self.folder)
            .unwrap();
    }

    fn seed_backup(&self) {
        let source = self.home.join("source/store.db");
        seed(&source, "from-backup");
        fs::copy(source, self.folder.join("db-entry/store.db")).unwrap();
    }

    fn command(&self) -> Command {
        let mut cmd = Command::new(&self.binary);
        cmd.env("HOME", self.home.path())
            .env("USERPROFILE", self.home.path())
            .env("APPDATA", self.home.join("xdg-config"))
            .env("LOCALAPPDATA", self.home.join("xdg-data"))
            .env("XDG_DATA_HOME", self.home.join("xdg-data"))
            .env("XDG_CONFIG_HOME", self.home.join("xdg-config"))
            .env("XDG_STATE_HOME", self.home.join("xdg-state"))
            .env("XDG_CACHE_HOME", self.home.join("xdg-cache"))
            .env("XDG_RUNTIME_DIR", self.home.join("xdg-run"));
        cmd
    }

    fn call(&self, args: Vec<OsString>, code: i32) -> ReadOutput {
        let mut args = args;
        args.push("--json".into());
        let call = Call::parse(&args).unwrap();
        let output = self.command().arg("restore").args(&args).output().unwrap();
        assert_eq!(output.status.code(), Some(code), "{args:?}: {output:?}");
        read_lines(output.stdout.as_slice(), &call, code).unwrap()
    }
}

fn seed(path: &Path, id: &str) {
    let store =
        open_production_copy(path.to_str().unwrap(), AlfonsoCoreStore::open_cut_release).unwrap();
    store
        .seed_board_boot_agent_for_tests(id, id, AgentRole::Head)
        .unwrap();
}

/// Every row of every table, without the three tables that an undo writes on purpose: it keeps the
/// receipts of the store it takes back, and raises the counters whose numbers others remember.
fn rows_an_undo_must_not_change(path: &Path) -> BTreeMap<String, Vec<String>> {
    let conn =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let names: Vec<String> = conn
        .prepare("SELECT name FROM sqlite_schema WHERE type='table'")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    names
        .into_iter()
        .filter(|name| {
            !["accepted_before", "user_notice_id_floor", "sqlite_sequence"].contains(&name.as_str())
        })
        .map(|name| {
            let mut statement = conn.prepare(&format!("SELECT * FROM \"{name}\"")).unwrap();
            let columns = statement.column_count();
            let mut rows: Vec<String> = statement
                .query_map([], |row| {
                    (0..columns)
                        .map(|column| Ok(format!("{:?}", row.get_ref(column)?)))
                        .collect::<rusqlite::Result<Vec<_>>>()
                        .map(|cells| cells.join("|"))
                })
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            rows.sort();
            (name, rows)
        })
        .collect()
}

#[test]
fn by_hand_previews_refuses_then_places_and_undoes_idempotently() {
    let rig = Rig::new();
    let dest = rig.data.join("store.db");
    let backup = rig.folder.join("db-entry/snapshot.sqlite");
    seed(&dest, "fon-old");
    let source = rig.home.join("source/store.db");
    seed(&source, "fon-new");
    fs::copy(source, &backup).unwrap();
    let original = fs::read(&dest).unwrap();
    let original_rows = rows_an_undo_must_not_change(&dest);
    let backup_bytes = fs::read(&backup).unwrap();
    let folder = rig.folder.as_os_str().to_owned();

    let here = rig.call(vec!["--here".into()], 0);
    assert!(here.progress.is_empty());
    assert_eq!(here.answer.result, AnswerResult::Nothing);
    assert_eq!(here.answer.here_now[0].ids.as_deref().unwrap(), ["fon-old"]);
    let preview = rig.call(vec![folder.clone(), "--check".into()], 0).answer;
    assert_eq!(preview.result, AnswerResult::WouldPlace);
    assert_eq!(preview.undo, Some(rig.undo.canonicalize().unwrap()));
    assert_eq!(preview.here_now, here.answer.here_now);
    assert!(preview.needs_bytes.is_some());
    assert_eq!(preview.comes_back[0].count, 1);

    let refused = rig.call(vec![folder.clone()], 1).answer;
    assert_eq!(refused.code, codes::WOULD_DELETE);
    assert_eq!(refused.here_now, preview.here_now);
    assert_eq!(fs::read(&dest).unwrap(), original);
    assert!(rig.undo.read_dir().unwrap().next().is_none());

    let placed = rig.call(vec![folder.clone(), "--replace".into()], 0).answer;
    assert_eq!(placed.result, AnswerResult::Placed);
    assert_eq!(
        serde_json::to_value(&placed.todo).unwrap(),
        serde_json::json!([
            {"code":"wake_fonsos", "group":"other", "values":{"count":1}}
        ])
    );
    let digest = restore_json_sha256(&rig.folder).unwrap();
    assert!(restore_check::has_restored_identity(
        &dest,
        &format!("hand-{}", &digest[..16]),
        Some(&digest),
    )
    .unwrap());
    assert_eq!(fs::read(&backup).unwrap(), backup_bytes);
    let restored = fs::read(&dest).unwrap();
    assert_ne!(restored, original);
    assert_eq!(
        rig.call(vec![folder, "--replace".into()], 0).answer.result,
        AnswerResult::Placed
    );
    assert_eq!(fs::read(&dest).unwrap(), restored);

    let undo = vec!["--undo".into(), rig.undo.as_os_str().to_owned()];
    assert_eq!(
        rig.call(undo.clone(), 0).answer.result,
        AnswerResult::Undone
    );
    let undone = fs::read(&dest).unwrap();
    assert_eq!(rows_an_undo_must_not_change(&dest), original_rows);
    assert_eq!(rig.call(undo, 0).answer.result, AnswerResult::Nothing);
    assert_eq!(fs::read(&dest).unwrap(), undone);
    assert_eq!(
        fs::read(rig.undo.join("taken-back/store.db")).unwrap(),
        restored
    );
}

#[test]
fn by_hand_undo_puts_the_original_back_when_the_first_rename_left_no_data_folder() {
    let rig = Rig::new();
    rig.seed_backup();
    fs::write(rig.data.join("old-only"), b"original").unwrap();
    fs::rename(&rig.data, rig.undo.join("data")).unwrap();
    let retry = rig.call(
        vec![rig.folder.as_os_str().to_owned(), "--replace".into()],
        1,
    );
    assert_eq!(retry.answer.code, "restore_cut_off");
    assert!(!rig.data.exists());

    let undone = rig.call(vec!["--undo".into(), rig.undo.as_os_str().to_owned()], 0);
    assert_eq!(undone.answer.result, AnswerResult::Undone);
    assert_eq!(fs::read(rig.data.join("old-only")).unwrap(), b"original");
}

#[test]
fn a_retry_reports_only_its_own_restore_and_needs_no_more_copy_space() {
    let rig = Rig::new();
    let live_db = rig.data.join("store.db");
    rig.seed_backup();
    let place = vec![rig.folder.as_os_str().to_owned(), "--replace".into()];
    let first = rig.call(place.clone(), 0).answer;
    assert!(first.needs_bytes.unwrap() > 0);
    let retry = rig.call(place.clone(), 0).answer;
    assert_eq!(retry.result, AnswerResult::Placed);
    assert_eq!(retry.needs_bytes, Some(0));

    // This could be the same undo folder but a new handoff, or a store
    // recreated by startup after an interrupted exchange. Neither proves this handoff is live.
    let document = rig.folder.join("restore.json");
    let mut handoff: serde_json::Value =
        serde_json::from_slice(&fs::read(&document).unwrap()).unwrap();
    handoff["computer"]["name"] = "Another computer".into();
    fs::write(&document, serde_json::to_vec(&handoff).unwrap()).unwrap();
    assert_eq!(rig.call(place.clone(), 1).answer.code, "restore_cut_off");
    fs::remove_dir_all(&rig.data).unwrap();
    seed(&live_db, "recreated-by-startup");
    assert_eq!(rig.call(place, 1).answer.code, "restore_cut_off");
    assert!(rig.undo.join("data").is_dir());
    assert!(!rig.undo.join("taken-back").exists());
}

#[test]
fn by_hand_undo_refuses_while_the_module_holds_the_store() {
    let rig = Rig::new();
    fs::create_dir(rig.undo.join("data")).unwrap();
    fs::write(rig.data.join("live"), b"leave the live folder alone").unwrap();
    let path = rig.data.join("store.db");
    let _hold =
        cortexkit_store::acquire_store_lease(&production_descriptor(path.to_str().unwrap()))
            .unwrap();
    let reply = rig
        .call(vec!["--undo".into(), rig.undo.as_os_str().to_owned()], 1)
        .answer;
    assert_eq!(reply.code, codes::IN_USE);
    assert_eq!(
        reply.sentence.as_str(),
        "This part of CortexKit is still running, so nothing was changed."
    );
    assert!(rig.data.join("live").is_file());
    assert!(rig.undo.join("data").is_dir());
    assert!(!rig.undo.join("taken-back").exists());
}

#[test]
fn wrong_restore_call_has_only_a_stderr_report_and_help_lists_restore() {
    let rig = Rig::new();
    let wrong = rig
        .command()
        .args(["restore", "--here", "--replace"])
        .output()
        .unwrap();
    assert_eq!(wrong.status.code(), Some(2));
    assert!(wrong.stdout.is_empty());
    assert!(String::from_utf8_lossy(&wrong.stderr).contains("usage: restore"));
    let help = rig.command().arg("--help").output().unwrap();
    assert!(help.status.success());
    assert_eq!(
        String::from_utf8_lossy(&help.stdout)
            .lines()
            .filter(|line| line.trim_start().starts_with("restore "))
            .collect::<Vec<_>>(),
        ["  restore    Bring this module's data back from a backup; CortexKit calls it."]
    );
}
