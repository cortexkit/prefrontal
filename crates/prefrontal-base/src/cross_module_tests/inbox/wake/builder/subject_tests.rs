use crate::inbox::wake::builder::ask_answer_tests::{
    decode, Fixture, ANSWERED_AT as NOW, HEAD, SESSION,
};
use crate::inbox::wake::builder::tests::fixture;
use cortexkit_role_agent_orchestrator::params::{FinishParams, Outcome};
use cortexkit_role_tool_display::WakeWrite;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::RecordAskInput;
use prefrontal_core_store::inbox::{
    campaign_notice, CoreNotice, FoldSnapshot, InboxItem, InboxTarget,
};
use prefrontal_core_store::unshipped_work_notices;
use prefrontal_core_store::work_graph_fixtures::{seed_campaign, CAMPAIGN};
use serde_json::{json, Value};
use sha2::Digest;
use sha2::Sha256;
use std::path::PathBuf;

const SLICE: &str = "wi:ct_wg_campaign:0:s1";

const TASK: &str = "bg_wg_s1";

const CAMPAIGN_TITLE: &str = "Split the routing config loader into a reusable crate";

const SLICE_TITLE: &str = "Move the loader into routing-core";

fn ask(f: &Fixture, id: &str, task: &str, convergence: bool) -> InboxItem {
    let input: RecordAskInput = serde_json::from_value(json!({
        "requestID": id, "recipientKind": "parent_session", "askerSessionID": task,
        "taskID": task, "parentSessionID": SESSION, "question": "Is this ready to go?",
        "blocking": true, "askedAt": NOW,
    }))
    .unwrap();
    if convergence {
        f.store.record_spec_convergence_ask(&input, 2).unwrap();
    } else {
        f.store.record(&input).unwrap();
    }
    f.store.inbox_record_ask_wake(id, NOW, false).unwrap();
    f.store
        .inbox_core_item_by_source("ask_wake", "key", id)
        .unwrap()
        .unwrap_or_else(|| panic!("ask_wake was not filed for {id}"))
}

fn insert(f: &Fixture, notice: CoreNotice) -> InboxItem {
    f.store
        .inbox_insert_core_notice(&InboxTarget::Head(HEAD.into()), &notice, NOW)
        .unwrap();
    f.store
        .inbox_core_item_by_key(notice.family, &notice.idempotency_key)
        .unwrap()
        .unwrap()
}

fn completion(f: &Fixture, run: i64, title: Option<&str>) -> InboxItem {
    let mut payload = json!({
        "source_task_id": TASK, "source_work_item_id": SLICE, "outcome": "finished",
        "parts": [{"type":"text", "text":"The loader work is complete."}],
    });
    if let Some(title) = title {
        payload["source_work_item_title"] = json!(title);
        payload["source_task_title"] = json!("A different execution title");
    }
    insert(
        f,
        crate::inbox::family_a::worker_completion_notice(&payload, TASK, run, SLICE, SESSION)
            .notice,
    )
}

fn campaign(f: &Fixture, notice_id: &str) -> InboxItem {
    insert(
        f,
        campaign_notice(
            CAMPAIGN,
            notice_id,
            &json!({"parts":[{
                "type":"text", "text":"Review the proposed revision."
            }]})
            .to_string(),
        ),
    )
}

fn record_sidekick(f: &Fixture, key: &str, title: Option<&str>, first: Option<&str>) {
    if let Some(first) = first {
        let request = json!([{"explore":first},{"map":"Ignore this second question"}]);
        f.store
            .record_agent_sidekick_request(
                key,
                HEAD,
                "Not the Sidekick subject",
                title,
                &request.to_string(),
                NOW,
            )
            .unwrap();
    }
}

fn sidekick(f: &Fixture, key: &str, title: Option<&str>, first: Option<&str>) -> InboxItem {
    f.store
        .open_sidekick_item(key, SESSION, None, NOW)
        .unwrap()
        .unwrap();
    record_sidekick(f, key, title, first);
    f.store
        .finish_sidekick_item(
            &FinishParams::new(
                "prefrontal",
                key,
                Outcome::Done,
                "The loader reads its config once.",
            ),
            false,
            false,
            NOW,
        )
        .unwrap()
        .unwrap();
    crate::awaited_work::delivery::admit_pending(&f.store, NOW).unwrap();
    f.store
        .inbox_core_item_by_source("awaited_work_result", "work_key", key)
        .unwrap()
        .unwrap()
}

fn flow(f: &Fixture, id: &str, title: &str) -> InboxItem {
    crate::flow_sinks::dispatch_test_as(
        &f.store,
        &Default::default(),
        Some(crate::flow_relay::BASAL_PRINCIPAL),
        crate::flow_sinks::DIGEST_OP,
        json!({"flow_id":id,"flow_title":title,"flow_version":1,"run_id":"run-subject","call_position":1,
            "agent":HEAD,"action":"wake","due_at":NOW,"created_at":NOW,
            "item":{"title":"Weekly status","body":"No changes this week."}}),
        NOW as u64,
        Some(HEAD),
    )
    .unwrap();
    f.store
        .inbox_pending_items(&InboxTarget::Head(HEAD.into()))
        .unwrap()
        .into_iter()
        .find(|item| item.family == "flow_digest")
        .unwrap()
}

fn freeze(f: &Fixture, tag: &str, item: InboxItem, folds: &[FoldSnapshot]) -> WakeWrite {
    let (wire, _) = f.freeze_with_folds(&[item], folds, tag);
    let write = decode(&wire);
    assert_eq!(serde_jcs::to_vec(&write).unwrap(), wire);
    assert_eq!(write.body.items.len(), 1);
    write
}

fn check(write: &WakeWrite, kind: &str, subject: Option<&str>) {
    let item = &write.body.items[0];
    assert_eq!(item.kind, kind, "{}", write.send_id);
    assert_eq!(
        item.refs.get("subject"),
        subject.map(|text| json!(text)).as_ref(),
        "{}",
        write.send_id
    );
}

fn head_scope(f: &Fixture) {
    f.store
        .work_status_test_insert_head_scope("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 1, HEAD, SESSION)
        .unwrap();
}

fn sample_writes() -> Vec<(&'static str, WakeWrite)> {
    let f = Fixture::new();
    seed_campaign(&f.store).unwrap();
    head_scope(&f);
    let (room, _, fold) = fixture("room_post");
    let (legacy_sidekick, _, _) = fixture("sidekick_answer");
    record_sidekick(
        &f,
        "sk_123",
        None,
        Some("Where do the route defaults come from?"),
    );
    let (notice, _, _) = fixture("worker_notice");
    let mut samples = Vec::new();
    for (tag, item, folds, kind, expected) in [
        (
            "room_post",
            room,
            vec![fold.unwrap()],
            "room_post",
            Some("fleet-notices"),
        ),
        (
            "worker_question",
            ask(&f, "ask_subject_slice", TASK, false),
            vec![],
            "worker_question",
            Some(SLICE_TITLE),
        ),
        (
            "work_result",
            completion(&f, 17, Some(SLICE_TITLE)),
            vec![],
            "work_result",
            Some(SLICE_TITLE),
        ),
        (
            "campaign_decision",
            ask(&f, "ask_subject_decision", CAMPAIGN, true),
            vec![],
            "worker_question",
            Some(CAMPAIGN_TITLE),
        ),
        (
            "campaign_approval",
            campaign(&f, "notify-approval-ct_wg_campaign-r2"),
            vec![],
            "notice",
            Some(CAMPAIGN_TITLE),
        ),
        (
            "sidekick_result",
            sidekick(
                &f,
                "sk_subject",
                Some("Route defaults research"),
                Some("Which defaults?"),
            ),
            vec![],
            "notice",
            Some("Route defaults research"),
        ),
        (
            "sidekick_answer",
            legacy_sidekick,
            vec![],
            "sidekick_answer",
            Some("Where do the route defaults come from?"),
        ),
        (
            "flow_digest",
            flow(
                &f,
                "acme--flow-routing-health_0123456789abcdef",
                "Routing health",
            ),
            vec![],
            "notice",
            Some("Routing health"),
        ),
        ("notice_without_subject", notice, vec![], "notice", None),
    ] {
        let write = freeze(&f, tag, item, &folds);
        check(&write, kind, expected);
        samples.push((tag, write));
    }
    samples
}

fn set_campaign_title(f: &Fixture, title: &str) {
    f.store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE consult SET prompt_json=?1 WHERE consult_id=?2",
                [&json!({"prompt":title}).to_string(), CAMPAIGN],
            )?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn every_subject_source_is_clipped_and_missing_subjects_are_omitted() {
    let f = Fixture::new();
    seed_campaign(&f.store).unwrap();
    head_scope(&f);
    let title = format!("A\tB{}", "界".repeat(80));
    let clipped = format!("A B{}…", "界".repeat(76));

    let (room, _, fold) = fixture("room_post");
    let mut fold = fold.unwrap();
    fold.room_title = Some(title.clone());
    let first = freeze(&f, "old-title", room.clone(), &[fold.clone()]);
    fold.room_title = None;
    check(
        &freeze(&f, "no-room-title", room, &[fold]),
        "room_post",
        None,
    );
    check(&first, "room_post", Some(&clipped));

    f.store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE work_items SET title=?1 WHERE id=?2",
                [&title, SLICE],
            )?;
            conn.execute(
                "INSERT INTO manager_task(background_task_id,parent_session_id,parent_directory,
                  task_state,status_snapshot,time_created,time_updated,session_id,substrate)
                 VALUES ('bg_untitled',?1,'/fixture','running','running',1,1,'ses_untitled','broca')",
                [SESSION],
            )?;
            Ok(())
        })
        .unwrap();
    set_campaign_title(&f, &title);
    let decision = ask(&f, "ask_long_decision", CAMPAIGN, true);
    for (tag, item, kind) in [
        (
            "question",
            ask(&f, "ask_long_subject", TASK, false),
            "worker_question",
        ),
        (
            "completion",
            completion(&f, 17, Some(&title)),
            "work_result",
        ),
        ("decision", decision.clone(), "worker_question"),
        (
            "approval",
            campaign(&f, "notify-approval-ct_wg_campaign-r2"),
            "notice",
        ),
        (
            "sidekick-fallback",
            sidekick(&f, "sk_long_subject", None, Some(&title)),
            "notice",
        ),
    ] {
        check(&freeze(&f, tag, item, &[]), kind, Some(&clipped));
    }

    let mut digest = flow(&f, &"x".repeat(81), "");
    let actual = freeze(&f, "flow-long", digest.clone(), &[]);
    check(&actual, "notice", Some(&format!("{}…", "x".repeat(79))));
    assert_eq!(actual.body.items[0].refs["title"], "Flow digest");
    // A row from before flows had names carries only the id, or neither.
    digest.source.as_object_mut().unwrap().remove("flow_name");
    digest.source["flow_id"] = json!("A\tB\nC\u{2028}D\u{0080}E");
    check(
        &freeze(&f, "flow-control", digest.clone(), &[]),
        "notice",
        Some("A B C D E"),
    );
    digest.source.as_object_mut().unwrap().remove("flow_id");

    let (mut unshipped, _, _) = fixture(unshipped_work_notices::INBOX_FAMILY);
    unshipped.source["repository"] = Value::Null;
    check(
        &freeze(&f, "unshipped-many", unshipped.clone(), &[]),
        "notice",
        None,
    );
    unshipped.source["repository"] = json!("core");
    check(
        &freeze(&f, "unshipped-one", unshipped, &[]),
        "notice",
        Some("core"),
    );

    set_campaign_title(&f, "");
    for (tag, item, kind) in [
        (
            "question-missing",
            ask(&f, "ask_missing_subject", "bg_untitled", false),
            "worker_question",
        ),
        (
            "completion-missing",
            completion(&f, 18, None),
            "work_result",
        ),
        ("decision-missing", decision, "worker_question"),
        (
            "sidekick-missing",
            sidekick(&f, "sk_missing_subject", None, None),
            "notice",
        ),
        ("flow-missing", digest, "notice"),
    ] {
        check(&freeze(&f, tag, item, &[]), kind, None);
    }

    let report = campaign(&f, "notify-consult-ct_wg_campaign");
    let original = freeze(&f, "report", report.clone(), &[]);
    check(&original, "notice", None);
    set_campaign_title(&f, "New title");
    assert_eq!(freeze(&f, "report", report, &[]), original);
}

fn samples_directory() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/wake-records-v1.2")
}

fn sample_files() -> Vec<(String, Vec<u8>)> {
    let mut files: Vec<_> = sample_writes()
        .into_iter()
        .map(|(tag, write)| {
            (
                format!("{tag}.json"),
                serde_jcs::to_vec(&json!({"tag":tag,"write":write})).unwrap(),
            )
        })
        .collect();
    files.sort_by(|(left, _), (right, _)| left.cmp(right));
    let sums = files
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect::<String>()
        .into_bytes();
    files.push(("SHA256SUMS".into(), sums));
    files
}

#[test]
fn wake_subject_samples_pin_frozen_records() {
    for (name, bytes) in sample_files() {
        assert_eq!(
            std::fs::read(samples_directory().join(&name)).unwrap(),
            bytes,
            "{name}"
        );
    }
}

#[test]
#[ignore = "records consumer samples only when explicitly requested"]
fn record_wake_subject_samples() {
    let directory = std::env::var_os("WAKE_SUBJECT_SAMPLES_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(samples_directory);
    std::fs::create_dir_all(&directory).unwrap();
    for (name, bytes) in sample_files() {
        std::fs::write(directory.join(name), bytes).unwrap();
    }
}
