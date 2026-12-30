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

mod quick_session_tests;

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
        self.reply_for(phase, lost, false)
    }

    fn reply_for(&self, phase: Phase, lost: Vec<LostHere>, this_computer: bool) -> Value {
        let mut plan = Plan::default();
        plan.this_computer = this_computer;
        let handoff: Value =
            serde_json::from_slice(&fs::read(self.folder.join("restore.json")).unwrap()).unwrap();
        if let (false, Some(id)) = (this_computer, handoff.pointer("/computer/machine_id")) {
            plan.lost = serde_json::from_value(json!({"name": "Study", "machine_id": id})).unwrap();
        }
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
fn a_copy_from_another_computer_than_the_plan_names_is_refused() {
    let none = None::<&str>;
    for (own, copied_from, planned, taken) in [
        (false, none, none, true),
        (false, Some("old"), Some("old"), true),
        (false, Some("old"), none, false),
        (false, none, Some("old"), false),
        (false, Some("old"), Some("other"), false),
        (true, Some("this"), none, true),
        (true, Some("this"), Some("before"), true),
    ] {
        let mut rig = Rig::new();
        let document = rig.folder.join("restore.json");
        let mut wire: Value = serde_json::from_slice(&fs::read(&document).unwrap()).unwrap();
        wire["this_computer"] = json!(own);
        if let Some(id) = copied_from {
            wire["computer"] = json!({"name": "Study", "machine_id": id});
        }
        fs::write(&document, serde_json::to_vec(&wire).unwrap()).unwrap();
        rig.digest = restore_json_sha256(&rig.folder).unwrap();

        let mut reply = rig.reply_for(Phase::Check, vec![], own);
        let mut plan: Plan = serde_json::from_value(reply["plan"].clone()).unwrap();
        plan.lost = planned
            .map(|id| serde_json::from_value(json!({"name": "", "machine_id": id})).unwrap());
        reply["plan_sha256"] = json!(plan.canonical_digest().unwrap());
        reply["plan"] = json!(plan);

        let answer = rig.ask(&rig.call("--check"), Some(reply));
        let case = format!("own {own}, copy {copied_from:?}, plan {planned:?}");
        if taken {
            assert_eq!(answer.result, AnswerResult::WouldPlace, "{case}");
        } else {
            assert_eq!(answer.code, codes::FOLDER_UNREADABLE, "{case}");
        }
    }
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

#[test]
fn accepted_before_exchange_warns_in_the_place_and_undo_sentences() {
    let rig = Rig::new();
    fs::write(rig.data.join("store.db"), b"not a SQLite store").unwrap();
    let mut call = rig.call("--check");
    call.kind = CallKind::TakeOver {
        folder: rig.folder.clone(),
        replace: true,
    };
    let (handoff, digest) = open_handoff(&rig.folder, None).unwrap();
    let answer = take_over(
        &call,
        &handoff,
        &rig.data,
        &rig.undo,
        RUN,
        Some(&digest),
        None,
        &Progress::default(),
        |_| Ok(()),
    )
    .unwrap();
    assert_eq!(answer.result, AnswerResult::Placed);
    assert_eq!(answer.sentence, PLACED_WITHOUT_RECEIPTS);
    let answer = undo(&rig.data, &rig.undo, true).unwrap();
    assert_eq!(answer.result, AnswerResult::Undone);
    assert_eq!(answer.sentence, UNDONE_WITHOUT_RECEIPTS);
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

#[test]
fn restore_refuses_overwriting_a_fonso_that_did_not_start_here() {
    use super::super::tests::minimal_agents;

    // Phase is absent if the Fonso was made here. Older restore markers did
    // not record the IDs of moves already present in the restored store.
    for (case, local, phase, marker, own, refused) in [
        ("backup has it locally", true, None, None, false, true),
        ("finished incoming", false, Some("done"), None, false, true),
        (
            "incoming with changed home",
            false,
            Some("adopting"),
            None,
            false,
            true,
        ),
        ("still staging", false, Some("staged"), None, false, false),
        ("replica only", false, None, None, false, false),
        (
            "repeat same backup",
            true,
            None,
            Some(("old-machine", false)),
            false,
            false,
        ),
        (
            "repeat with known arrival",
            true,
            Some("done"),
            Some(("old-machine", true)),
            false,
            false,
        ),
        (
            "repeat with unknown arrival",
            true,
            Some("done"),
            Some(("old-machine", false)),
            false,
            true,
        ),
        (
            "different old computer",
            true,
            None,
            Some(("other-machine", false)),
            false,
            true,
        ),
        (
            "own backup can give it back",
            true,
            Some("done"),
            None,
            true,
            false,
        ),
        (
            "own backup cannot give it back",
            false,
            Some("done"),
            None,
            true,
            true,
        ),
    ] {
        let mut rig = Rig::new();
        let here = Connection::open(rig.data.join("store.db")).unwrap();
        let fonsos = [
            ("agent-z", "Alder", "local-machine"),
            ("agent-a", "Pine", "local-machine"),
        ];
        minimal_agents(&here, &fonsos);
        if let Some(phase) = phase {
            here.execute_batch("CREATE TABLE agent_move_incoming(cut_id TEXT PRIMARY KEY, agent_id TEXT, phase TEXT)").unwrap();
            for (id, _, _) in fonsos {
                here.execute(
                    "INSERT INTO agent_move_incoming VALUES (?1,?1,?2)",
                    [id, phase],
                )
                .unwrap();
            }
        }
        if let Some((id, known)) = marker {
            here.execute_batch("CREATE TABLE module_config(key TEXT PRIMARY KEY, value_json TEXT)")
                .unwrap();
            let mut marker = json!({"run":"earlier", "old_name":"Study", "old_machine_id":id,
                "copied_at_ms":1,"restored_at_ms":2,"this_computer":false,"done":[]});
            if known {
                marker["arrivals"] = json!(["agent-a", "agent-z"]);
            }
            here.execute(
                "INSERT INTO module_config VALUES ('restored',?1)",
                [marker.to_string()],
            )
            .unwrap();
        }
        drop(here);

        fs::remove_file(rig.folder.join("entry/answer")).unwrap();
        let source = Connection::open(rig.folder.join("entry/store.db")).unwrap();
        let machine = if local {
            "local-machine"
        } else {
            "remote-machine"
        };
        minimal_agents(
            &source,
            &[("agent-a", "Pine", machine), ("agent-z", "Alder", machine)],
        );
        source
            .execute_batch("CREATE TABLE cortexkit_schema_version(namespace TEXT, version INTEGER)")
            .unwrap();
        drop(source);
        let document = rig.folder.join("restore.json");
        let mut handoff = Handoff::new(
            MODULE_ID,
            vec![FolderEntry::new("prefrontal/store", "entry")],
        )
        .with_undo(rig.undo.to_string_lossy());
        handoff.entries[0].to = Some("store.db".into());
        handoff.entries[0].to_is = Some("file".into());
        handoff.write(&rig.folder).unwrap();
        let mut wire: Value = serde_json::from_slice(&fs::read(&document).unwrap()).unwrap();
        wire["computer"] = json!({"name":"Study", "machine_id":"old-machine"});
        wire["this_computer"] = json!(own);
        fs::write(&document, serde_json::to_vec(&wire).unwrap()).unwrap();
        rig.digest = restore_json_sha256(&rig.folder).unwrap();
        let before = snapshot(rig.scratch.path());

        let assert_refusal = |answer: Answer| {
            assert_eq!(answer.result, AnswerResult::Refused, "{case}: {answer:?}");
            assert_eq!(answer.code, "fonso_not_made_here", "{case}");
            assert_eq!(
                answer.extra["values"],
                json!({"ids":["agent-a","agent-z"],"names":["Pine","Alder"]}),
                "{case}"
            );
            assert!(
                answer
                    .sentence
                    .starts_with("Pine and Alder live on this computer now"),
                "{case}: {}",
                answer.sentence
            );
            assert_eq!(
                json!(answer)["causes"][0]["values"]["fonsos"]["names"],
                json!(["Pine", "Alder"]),
                "{case}"
            );
            assert!(answer.here_now.is_empty());
            assert_eq!(snapshot(rig.scratch.path()), before, "{case}");
        };
        let check = rig.call("--check");
        let checked = rig.ask(&check, Some(rig.reply_for(Phase::Check, vec![], own)));
        if !refused {
            if local {
                assert_eq!(
                    checked.result,
                    AnswerResult::WouldPlace,
                    "{case}: {checked:?}"
                );
                assert!(checked.here_now.is_empty());
            } else {
                assert_eq!(checked.code, codes::PLAN_CHANGED, "{case}: {checked:?}");
                assert_eq!(
                    checked.here_now[0].ids.as_deref().unwrap(),
                    ["agent-a", "agent-z"],
                    "{case}"
                );
            }
            continue;
        }
        assert_refusal(checked);
        let mut place = check.clone();
        place.kind = CallKind::TakeOver {
            folder: rig.folder.clone(),
            replace: false,
        };
        assert_refusal(rig.ask(&place, Some(rig.reply_for(Phase::Place, vec![], own))));
        for kind in [
            check.kind,
            place.kind,
            CallKind::TakeOver {
                folder: rig.folder.clone(),
                replace: true,
            },
        ] {
            let mut call = rig.call("--check");
            call.kind = kind;
            call.run = None;
            assert_refusal(execute(
                &call,
                &Progress::default(),
                async |_| panic!("hand restore"),
                || Some(rig.data.clone()),
            ));
        }
    }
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
