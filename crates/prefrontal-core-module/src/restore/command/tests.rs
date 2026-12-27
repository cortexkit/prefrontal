use std::{fs, path::Path};

use cortexkit_restore::{
    folder::FolderEntry,
    manifest::{How, Replaces, RestoreMember},
    plan::LostHere,
};
use prefrontal_core_store::restore_check;
use prefrontal_test_support::ScratchDir;
use rusqlite::Connection;
use serde_json::json;
use sha2::{Digest, Sha256};

use super::*;

const RUN: &str = "rr_fixture";

struct Rig {
    scratch: ScratchDir,
    data: PathBuf,
    undo: PathBuf,
    folder: PathBuf,
    digest: String,
}

impl Rig {
    fn new() -> Self {
        let scratch = ScratchDir::new("restore-service");
        let data = scratch.join("data");
        let undo = scratch.join("undo");
        let folder = scratch.join("folder");
        fs::create_dir(&data).unwrap();
        fs::create_dir(&undo).unwrap();
        fs::create_dir_all(folder.join("entry")).unwrap();
        fs::write(folder.join("entry/answer"), b"kept").unwrap();
        let entry = FolderEntry::new("prefrontal/sidekick-answers", "entry");
        // The service's undo wins over what the handoff maker wrote.
        Handoff::new(MODULE_ID, vec![entry])
            .with_undo("different-undo")
            .write(&folder)
            .unwrap();
        let digest = restore_json_sha256(&folder).unwrap();
        Self {
            scratch,
            data,
            undo,
            folder,
            digest,
        }
    }

    fn reply(&self, phase: Phase, lost: Vec<LostHere>) -> Value {
        let mut plan = Plan::default();
        plan.backup.commit_hash = "a".repeat(64);
        plan.modules.push(
            serde_json::from_value(json!({
                "module": MODULE_ID, "version": "0.1.3", "how": "command", "lost_here": lost,
            }))
            .unwrap(),
        );
        json!({
            "op": "restore.run", "state": "running", "run": RUN,
            "plan_sha256": plan.canonical_digest().unwrap(), "plan": plan,
            "step": {
                "module": MODULE_ID, "phase": phase, "folder": self.folder,
                "undo": self.undo, "document_sha256": self.digest,
                "storage": {"backend": {"path": self.data.join("store.db")}},
            },
        })
    }

    fn call(&self, flag: &str) -> Call {
        let mut args = vec![OsString::from(flag)];
        if flag == "--check" || flag == "--undo" {
            let folder = if flag == "--check" {
                &self.folder
            } else {
                &self.undo
            };
            args.push(folder.as_os_str().to_owned());
        }
        args.extend(["--run".into(), RUN.into(), "--json".into()]);
        Call::parse(args).unwrap()
    }

    fn ask(&self, call: &Call, reply: Option<Value>) -> Answer {
        execute(
            call,
            &Progress::default(),
            async |requested| {
                assert_eq!(requested, RUN);
                reply.clone()
            },
            || panic!("a verified service destination must not use the hand destination"),
        )
    }
}

#[test]
fn service_requires_its_open_phase_paths_and_exact_handoff() {
    let rig = Rig::new();
    let reply = rig.reply(Phase::Check, vec![]);
    let call = rig.call("--check");
    let answer = rig.ask(&call, Some(reply.clone()));
    assert_eq!(answer.result, AnswerResult::WouldPlace);
    assert_eq!(answer.undo, Some(rig.undo.canonicalize().unwrap()));

    for (field, value, code) in [
        ("/step/phase", json!(Phase::Place), codes::RUN_UNKNOWN),
        ("/step/folder", json!(rig.undo), codes::FOLDER_UNREADABLE),
        (
            "/step/document_sha256",
            json!("0".repeat(64)),
            codes::FOLDER_UNREADABLE,
        ),
        (
            "/step/storage",
            json!({"backend":{"path":"relative/store.db"}}),
            codes::NO_DESTINATION,
        ),
        ("/run", json!("rr_other"), codes::RUN_UNKNOWN),
    ] {
        let mut changed = reply.clone();
        *changed.pointer_mut(field).unwrap() = value;
        assert_eq!(rig.ask(&call, Some(changed)).code, code, "{field}");
    }
    let mut alias = call.clone();
    alias.kind = CallKind::Check {
        folder: rig.folder.join("../folder"),
    };
    assert_eq!(
        rig.ask(&alias, Some(reply.clone())).result,
        AnswerResult::WouldPlace
    );
    assert_eq!(
        rig.ask(&call, Some(json!({"code":"run_unknown"}))).code,
        codes::RUN_UNKNOWN
    );
    assert_eq!(rig.ask(&call, None).code, codes::RUN_UNKNOWN);
    let mut omitted_storage = reply.clone();
    omitted_storage["step"]
        .as_object_mut()
        .unwrap()
        .remove("storage");
    assert_eq!(
        execute(
            &call,
            &Progress::default(),
            async |_| Some(omitted_storage.clone()),
            || Some(rig.data.clone())
        )
        .result,
        AnswerResult::WouldPlace
    );
    assert_eq!(
        execute(
            &call,
            &Progress::default(),
            async |_| {
                tokio::time::pause();
                tokio::time::sleep(RUN_TIMEOUT + Duration::from_secs(1)).await;
                Some(reply.clone())
            },
            || None
        )
        .code,
        codes::RUN_UNKNOWN
    );
}

#[test]
fn a_restore_that_stops_while_staging_does_not_replace_the_store() {
    let rig = Rig::new();
    let old_data = rig.data.join("old-only");
    fs::write(&old_data, b"what was here").unwrap();
    let staging = rig.data.with_file_name(format!("data.restore-{RUN}"));
    let mut place = rig.call("--check");
    place.kind = CallKind::TakeOver {
        folder: rig.folder.clone(),
        replace: false,
    };
    let authorized = rig.reply(Phase::Place, vec![]);
    let changed = |key: &str, value: Value| {
        let mut reply = authorized.clone();
        *reply.pointer_mut(key).unwrap() = value;
        Some(reply)
    };
    for late in [
        changed("/state", json!("stopped")),
        changed("/step/phase", json!(Phase::Start)),
        changed("/step/module", json!("other")),
        changed("/run", json!("rr_other")),
        changed("/step/document_sha256", json!("0".repeat(64))),
        changed(
            "/step/storage/backend/path",
            json!(rig.undo.join("store.db")),
        ),
        None,
    ] {
        let mut calls = 0;
        let answer = execute(
            &place,
            &Progress::default(),
            async |_: &str| {
                calls += 1;
                if calls == 1 {
                    return Some(authorized.clone());
                }
                assert!(staging.join("store.db").is_file());
                assert_eq!(fs::read(&old_data).unwrap(), b"what was here");
                if late.is_none() {
                    tokio::time::pause();
                    tokio::time::sleep(RUN_TIMEOUT + Duration::from_secs(1)).await;
                    return Some(authorized.clone());
                }
                late.clone()
            },
            || None,
        );
        assert_eq!(answer.code, codes::RUN_UNKNOWN, "{late:?}: {answer:?}");
        assert_eq!(calls, 2);
        assert_eq!(fs::read(&old_data).unwrap(), b"what was here");
        assert!(!rig.data.join("store.db").exists());
        assert!(!staging.exists());
        assert!(rig.undo.read_dir().unwrap().next().is_none());
    }
}

#[test]
fn the_wrong_handoff_mode_or_run_cannot_be_previewed_or_placed() {
    let mut rig = Rig::new();
    let document = rig.folder.join("restore.json");
    let original: Value = serde_json::from_slice(&fs::read(&document).unwrap()).unwrap();
    let mut place = rig.call("--check");
    place.kind = CallKind::TakeOver {
        folder: rig.folder.clone(),
        replace: false,
    };
    for (field, value) in [
        ("this_computer", json!(true)),
        ("restore_run", json!("rr_other")),
    ] {
        let mut handoff = original.clone();
        handoff[field] = value;
        fs::write(&document, serde_json::to_vec(&handoff).unwrap()).unwrap();
        rig.digest = restore_json_sha256(&rig.folder).unwrap();
        let before = snapshot(rig.scratch.path());
        for (call, phase) in [(&rig.call("--check"), Phase::Check), (&place, Phase::Place)] {
            let answer = rig.ask(call, Some(rig.reply(phase, vec![])));
            assert_eq!(answer.code, codes::FOLDER_UNREADABLE, "{field}: {answer:?}");
            assert_eq!(snapshot(rig.scratch.path()), before);
        }
    }
}

#[test]
fn service_places_and_undoes_using_the_step_when_no_data_folder_exists() {
    let rig = Rig::new();
    fs::remove_dir(&rig.data).unwrap();
    let mut place = rig.call("--check");
    place.kind = CallKind::TakeOver {
        folder: rig.folder.clone(),
        replace: false,
    };
    let answer = rig.ask(&place, Some(rig.reply(Phase::Place, vec![])));
    assert_eq!(answer.result, AnswerResult::Placed, "{answer:?}");
    assert!(restore_check::has_restored_run(&rig.data.join("store.db"), RUN).unwrap());
    assert!(answer.todo.is_empty());
    let undo = rig.call("--undo");
    let mut wrong = undo.clone();
    wrong.kind = CallKind::Undo {
        folder: rig.folder.clone(),
    };
    assert_eq!(
        rig.ask(&wrong, Some(rig.reply(Phase::Undo, vec![]))).code,
        codes::FOLDER_UNREADABLE
    );
    assert_eq!(
        rig.ask(&undo, Some(rig.reply(Phase::Undo, vec![]))).result,
        AnswerResult::Undone
    );
    assert!(!rig.data.exists());
    assert_eq!(
        fs::read(rig.undo.join("taken-back/sidekick-answers/answer")).unwrap(),
        b"kept"
    );
    assert_eq!(
        rig.ask(&undo, Some(rig.reply(Phase::Undo, vec![]))).result,
        AnswerResult::Nothing
    );
}

fn insert_fonsos(data: &Path, count: i64) {
    let c = Connection::open(data.join("store.db")).unwrap();
    c.pragma_update(None, "journal_mode", "WAL").unwrap();
    c.execute_batch("CREATE TABLE machine_binding(machine_id TEXT PRIMARY KEY, binding_kind TEXT);
        INSERT INTO machine_binding VALUES ('local-machine', 'local');
        CREATE TABLE agent(agent_id TEXT PRIMARY KEY, name TEXT, residence_machine_id TEXT, terminal_reason TEXT, role TEXT);").unwrap();
    c.execute("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?1)
        INSERT INTO agent SELECT printf('agent-%04d',i), printf('Fonso %d',i), 'local-machine', NULL, 'head' FROM n", [count]).unwrap();
}

fn snapshot(root: &Path) -> Vec<(PathBuf, Option<(u64, String)>)> {
    fn visit(root: &Path, directory: &Path, files: &mut Vec<(PathBuf, Option<(u64, String)>)>) {
        for entry in fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            let relative = path.strip_prefix(root).unwrap().to_owned();
            if path.is_dir() {
                files.push((relative, None));
                visit(root, &path, files);
            } else {
                let bytes = fs::read(&path).unwrap();
                files.push((
                    relative,
                    Some((bytes.len() as u64, format!("{:x}", Sha256::digest(bytes)))),
                ));
            }
        }
    }
    let mut files = Vec::new();
    visit(root, root, &mut files);
    files.sort_unstable();
    files
}

#[test]
fn an_extra_fonso_refuses_check_and_place_without_changing_disk() {
    let rig = Rig::new();
    insert_fonsos(&rig.data, 2);
    let approved = LostHere::from_all(
        What::FONSOS,
        vec!["agent-0001".into()],
        Some(vec!["Fonso 1".into()]),
    )
    .unwrap();
    let before = snapshot(rig.scratch.path());
    let mut place = rig.call("--check");
    place.kind = CallKind::TakeOver {
        folder: rig.folder.clone(),
        replace: false,
    };
    for (call, phase) in [(rig.call("--check"), Phase::Check), (place, Phase::Place)] {
        let answer = rig.ask(&call, Some(rig.reply(phase, vec![approved.clone()])));
        assert_eq!(answer.code, codes::PLAN_CHANGED);
        assert_eq!(answer.here_now[0].ids.as_deref().unwrap(), ["agent-0002"]);
        assert_eq!(snapshot(rig.scratch.path()), before);
    }
}

#[test]
fn a_large_here_row_proves_the_whole_set_to_the_plan() {
    let rig = Rig::new();
    insert_fonsos(&rig.data, 201);
    let answer = rig.ask(&rig.call("--here"), Some(rig.reply(Phase::Here, vec![])));
    assert_eq!(answer.result, AnswerResult::Nothing);
    let row = &answer.here_now[0];
    assert_eq!(row.count, Some(201));
    assert_eq!(row.ids.as_ref().unwrap().len(), 200);
    assert_eq!(row.names.as_ref().unwrap().last().unwrap(), "Fonso 200");
    let lines: String = (1..=201).map(|i| format!("agent-{i:04}\n")).collect();
    assert_eq!(
        row.ids_sha256.as_deref().unwrap(),
        format!("{:x}", Sha256::digest(lines))
    );

    let approved = LostHere::try_from(row.clone()).unwrap();
    let check = rig.call("--check");
    assert_eq!(
        rig.ask(
            &check,
            Some(rig.reply(Phase::Check, vec![approved.clone()]))
        )
        .result,
        AnswerResult::WouldPlace
    );
    let c = Connection::open(rig.data.join("store.db")).unwrap();
    c.execute(
        "UPDATE agent SET agent_id='agent-0202' WHERE agent_id='agent-0201'",
        [],
    )
    .unwrap();
    assert_eq!(
        rig.ask(&check, Some(rig.reply(Phase::Check, vec![approved])))
            .code,
        codes::PLAN_CHANGED
    );
}

#[test]
fn release_restore_member_declares_stopped_placement_and_copy_space() {
    let manifest = json!({"restore": {
        "how": "command", "after": ["entorhinal", "magic-context", "broca", "thalamus-harness"], "copies": true,
    }});
    let member = RestoreMember::from_manifest(&manifest, MODULE_ID).unwrap();
    assert_eq!(member.how, How::Command);
    assert!(member.copies);
    assert_eq!(member.replaces, Replaces::Folder);
    assert_eq!(
        member.after,
        ["entorhinal", "magic-context", "broca", "thalamus-harness"]
    );
}
