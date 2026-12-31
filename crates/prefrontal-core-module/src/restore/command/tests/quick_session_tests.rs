use prefrontal_core_store::open_production_copy;

use super::*;

fn rig_with_backup() -> Rig {
    let mut rig = Rig::new();
    let live = rig.data.join("store.db");
    drop(open_production_copy(live.to_str().unwrap(), AlfonsoCoreStore::open_cut_release).unwrap());
    add_sessions(&live, 0..1);
    fs::copy(&live, rig.folder.join("entry/store.db")).unwrap();
    fs::remove_file(rig.folder.join("entry/answer")).unwrap();
    let mut entry = FolderEntry::new("prefrontal/store", "entry");
    entry.to = Some("store.db".into());
    entry.to_is = Some("file".into());
    Handoff::new(MODULE_ID, vec![entry])
        .with_undo(rig.undo.to_string_lossy())
        .write(&rig.folder)
        .unwrap();
    set_mode(&mut rig, true);
    rig
}

fn set_mode(rig: &mut Rig, this_computer: bool) {
    let document = rig.folder.join("restore.json");
    let mut wire: Value = serde_json::from_slice(&fs::read(&document).unwrap()).unwrap();
    wire["this_computer"] = json!(this_computer);
    fs::write(&document, serde_json::to_vec(&wire).unwrap()).unwrap();
    rig.digest = restore_json_sha256(&rig.folder).unwrap();
}

fn add_sessions(store: &Path, indexes: std::ops::Range<u32>) {
    let mut conn = Connection::open(store).unwrap();
    let tx = conn.transaction().unwrap();
    for i in indexes {
        let id = format!("qs_example_{i:04}");
        let session = format!("chat-example-{i:04}");
        let title = (i != 2).then(|| format!("Chat {i}"));
        let person_title = match i {
            0 => Some("Renamed before backup"),
            1 => Some("Renamed after backup"),
            _ => None,
        };
        tx.execute(
            "INSERT INTO quick_session_names VALUES(?1,?2)",
            [&session, &id],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO quick_sessions(id,session,folder,persona,persona_version,persona_incarnation,
                persona_revision_json,persona_templates_json,model_provider,model_id,runner,harness,scope,
                created_at_ms,open_request_key,opened,title,person_title)
             VALUES(?1,?2,'/work','persona','1','I','{}','{}','provider','model','broca','broca',?2,?4,?2,1,?3,?5)",
            rusqlite::params![id, session, title, i, person_title],
        ).unwrap();
    }
    tx.commit().unwrap();
}

fn checked(rig: &Rig, this_computer: bool) -> Answer {
    let mut call = rig.call("--check");
    call.run = None;
    let answer = execute(
        &call,
        &Progress::default(),
        async |_| panic!("a manual check has no service"),
        || Some(rig.data.clone()),
    );
    assert_eq!(answer.result, AnswerResult::WouldPlace, "{answer:?}");
    if !this_computer {
        assert!(answer.here_now.is_empty());
    }
    answer
}

#[test]
fn check_names_only_quick_sessions_that_the_computers_own_backup_would_lose() {
    let mut rig = rig_with_backup();
    let live = rig.data.join("store.db");
    add_sessions(&live, 1..4);
    Connection::open(live)
        .unwrap()
        .execute(
            "UPDATE quick_sessions SET delete_step=1 WHERE id='qs_example_0003'",
            [],
        )
        .unwrap();
    let answer = checked(&rig, true);
    assert_eq!(answer.here_now.len(), 1);
    let row = &answer.here_now[0];
    assert_eq!(row.what.as_str(), What::QUICK_SESSIONS);
    assert_eq!(
        row.ids,
        Some(vec!["qs_example_0001".into(), "qs_example_0002".into()])
    );
    assert_eq!(
        row.names,
        Some(vec!["Renamed after backup".into(), "".into()])
    );
    set_mode(&mut rig, false);
    assert!(checked(&rig, false).here_now.is_empty());
}

#[test]
fn newly_lost_quick_sessions_refuse_place_even_beyond_the_visible_ids() {
    let rig = rig_with_backup();
    let live = rig.data.join("store.db");
    add_sessions(&live, 1..202);
    let answer = checked(&rig, true);
    assert_eq!(answer.here_now.len(), 1);
    let row = &answer.here_now[0];
    let ids = (1..202)
        .map(|i| format!("qs_example_{i:04}\n"))
        .collect::<String>();
    assert_eq!(row.what.as_str(), What::QUICK_SESSIONS);
    assert_eq!(row.count, Some(201));
    assert_eq!(row.ids.as_ref().unwrap().len(), 200);
    assert_eq!(row.ids_sha256, Some(format!("{:x}", Sha256::digest(ids))));

    let mut place = rig.call("--check");
    place.kind = CallKind::TakeOver {
        folder: rig.folder.clone(),
        replace: false,
    };
    let confirmed = LostHere::try_from(row.clone()).unwrap();
    add_sessions(&live, 202..203);
    let before = snapshot(rig.scratch.path());
    let check = rig.reply_for(Phase::Check, vec![confirmed.clone()], true);
    assert_eq!(
        rig.ask(&rig.call("--check"), Some(check)).code,
        codes::PLAN_CHANGED
    );
    let reply = rig.reply_for(Phase::Place, vec![confirmed], true);
    assert_eq!(rig.ask(&place, Some(reply)).code, codes::PLAN_CHANGED);
    assert_eq!(snapshot(rig.scratch.path()), before);

    let (handoff, _) = open_handoff(&rig.folder, None).unwrap();
    let input = Place {
        handoff: &rig.folder,
        entries: &handoff.entries,
        data: &rig.data,
        undo: &rig.undo,
        run: RUN,
        document_sha256: None,
        old_name: "Study",
        old_machine_id: "old-machine",
        copied_at_ms: 1,
        now: 2,
        this_computer: true,
        gone_fonsos: &[],
        checked_fonsos: Some(&[]),
        allow_unreadable_here: false,
    };
    let result = super::super::super::place::place_authorized(
        &input,
        &PutToRest,
        &Progress::default(),
        Some(row),
        |_| panic!("the exchange must not start"),
    );
    assert_eq!(result, Err(Refusal::PlanChanged));
    // Taking the lease updates its file even when place refuses the exchange.
    let without_lease = |snapshot: Vec<(PathBuf, _)>| {
        snapshot
            .into_iter()
            .filter(|(path, _)| path.extension() != Some(std::ffi::OsStr::new("lease")))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        without_lease(snapshot(rig.scratch.path())),
        without_lease(before)
    );
}

#[test]
fn a_plan_from_here_since_can_place_when_the_check_finds_fewer_losses() {
    let rig = rig_with_backup();
    let live = rig.data.join("store.db");
    add_sessions(&live, 1..3);
    let answer = command_here_since(&rig);
    assert_eq!(answer.result, AnswerResult::Nothing);
    assert_eq!(answer.here_now[0].count, Some(3));
    let lost = vec![LostHere::try_from(answer.here_now[0].clone()).unwrap()];
    let check = rig.call("--check");
    assert_eq!(
        rig.ask(&check, Some(rig.reply_for(Phase::Check, vec![], true)))
            .code,
        codes::PLAN_CHANGED
    );
    let reply = rig.ask(
        &check,
        Some(rig.reply_for(Phase::Check, lost.clone(), true)),
    );
    assert_eq!(reply.result, AnswerResult::WouldPlace, "{reply:?}");
    assert_eq!(reply.here_now[0].count, Some(2));

    let mut place = check;
    place.kind = CallKind::TakeOver {
        folder: rig.folder.clone(),
        replace: false,
    };
    let reply = rig.ask(&place, Some(rig.reply_for(Phase::Place, lost, true)));
    assert_eq!(reply.result, AnswerResult::Placed, "{reply:?}");
    assert!(restore_check::has_restored_run(&live, RUN).unwrap());
    assert_eq!(
        restore_check::quick_sessions_here(&live).unwrap(),
        [("qs_example_0000".into(), "Renamed before backup".into())]
    );
    assert!(rig.undo.join("data/store.db").is_file());
}

fn command_here_since(rig: &Rig) -> Answer {
    let (call, since_ms) = Call::parse_with_since(["--here", "--since", "0", "--json"]).unwrap();
    execute_with_since(
        &call,
        since_ms,
        &Progress::default(),
        async |_| panic!("a manual query has no service"),
        || Some(rig.data.clone()),
    )
}

#[test]
fn here_since_without_here_is_invalid_and_an_unreadable_store_has_one_row() {
    assert_eq!(
        Call::parse_with_since(["backup", "--since", "0"])
            .unwrap_err()
            .exit_code(),
        2
    );
    let rig = Rig::new();
    fs::write(rig.data.join("store.db"), b"not SQLite").unwrap();
    assert_eq!(
        command_here_since(&rig).here_now,
        [cortexkit_restore::answer::HereNow::unreadable_store()]
    );
}
