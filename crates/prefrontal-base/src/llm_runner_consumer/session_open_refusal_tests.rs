use std::cell::Cell;

use super::*;
use crate::test_support::runner::{store_with_broca_task, transcript_claim_consumer_for_test};
use prefrontal_core_store::ScratchDir;

const SESSION: &str = "session-refusal-test";
const TASK: &str = "bg_scope_refusal";

thread_local! {
    pub(super) static RUN_STATE_DECODES: Cell<usize> = const { Cell::new(0) };
}

#[test]
fn session_open_refusal_preserves_codes_details_and_precedence() {
    let scratch = ScratchDir::new("session-open-refusal-cases");
    let store = store_with_broca_task(&scratch, SESSION);
    let consumer = transcript_claim_consumer_for_test(Arc::new(|_| unreachable!()))
        .with_worker_store(Arc::clone(&store));
    let scope = json!({"kind": "owner", "owner": "other", "scope_epoch": 2});
    let wal = json!({"kind": "feature", "missing": ["new_frame"]});
    let latched = json!({"code": "scope_owner_mismatch", "detail": scope});
    let busy = json!({"code": "scope_freeze_busy", "detail": {"kind": "pending_work"}});
    let cases = [
        (None, None),
        (Some(json!({})), None),
        (Some(json!({"scope_send_refusal": busy})), None),
        (Some(json!({"scope_adoption_refused": "old_scope"})), None),
        (
            Some(json!({"scope_send_refusal": {"code": 1}, "wal_newer_writer": null})),
            None,
        ),
        (
            Some(json!({"send_requests": true, "wal_newer_writer": wal})),
            None,
        ),
        (
            Some(json!({"scope_send_refusal": latched, "wal_newer_writer": wal})),
            Some(("scope_owner_mismatch", Some(scope))),
        ),
        (
            Some(json!({"scope_send_refusal": {"code": "scope_owner_mismatch"}})),
            Some(("scope_owner_mismatch", None)),
        ),
        (
            Some(json!({"scope_send_refusal": busy, "wal_newer_writer": wal})),
            Some(("wal_newer_writer", Some(wal))),
        ),
        (
            Some(json!({"wal_newer_writer": {}})),
            Some(("wal_newer_writer", Some(json!({})))),
        ),
        (
            Some(json!({"wal_newer_writer": false})),
            Some(("wal_newer_writer", Some(json!(false)))),
        ),
        (Some(json!({})), None),
    ];
    assert!(consumer.session_open_refusal("unknown-session").is_none());
    for (index, (run, want)) in cases.into_iter().enumerate() {
        let run = run.map(|run| run.to_string());
        store
            .set_task_substrate_run_json(TASK, run.as_deref(), 2000 + index as i64)
            .unwrap();
        let refusal = consumer.session_open_refusal(SESSION);
        if let Some((code, detail)) = want {
            let refusal = refusal.unwrap_or_else(|| panic!("expected {code} for {run:?}"));
            assert_eq!(refusal.code, code);
            assert_eq!(refusal.detail, detail);
            let reason = scope_refusal_reason(code, detail.as_ref())
                .or_else(|| wal_newer_writer_reason(code, detail.as_ref()))
                .unwrap();
            assert_eq!(refusal.message, reason);
        } else {
            assert!(refusal.is_none(), "unexpected refusal for {run:?}");
        }
    }
}

#[test]
fn session_open_refusal_restores_archived_run() {
    use prefrontal_core::manager::task_record::RecordTaskInput;
    use prefrontal_core_store::payload_archive::blob_reads_on_this_thread;

    let scratch = ScratchDir::new("session-open-refusal-archive");
    let store = store_with_broca_task(&scratch, SESSION);
    let task = store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_archived".into(),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                substrate: Some("broca".into()),
                ..Default::default()
            },
            1_000,
        )
        .unwrap();
    store
        .set_task_session("bg_archived", "archived-session", task.row_version, 1_001)
        .unwrap();
    let detail = json!({"kind": "feature", "missing": ["new_frame"]});
    let run = json!({"wal_newer_writer": detail}).to_string();
    store
        .set_task_substrate_run_json("bg_archived", Some(&run), 2_000)
        .unwrap();
    assert!(store.mark_finalized("bg_archived", 3_000).unwrap());
    store.prepare_archive_payload_indexes().unwrap();
    assert_eq!(store.archive_payload_batch().unwrap().moved, 1);

    let consumer =
        transcript_claim_consumer_for_test(Arc::new(|_| unreachable!())).with_worker_store(store);
    let before = blob_reads_on_this_thread();
    let refusal = consumer.session_open_refusal("archived-session").unwrap();
    assert_eq!(blob_reads_on_this_thread() - before, 1);
    assert_eq!(refusal.code, "wal_newer_writer");
    assert_eq!(refusal.detail, Some(detail));
}

#[tokio::test]
async fn admitted_transcript_pages_do_not_decode_run_state() {
    let scratch = ScratchDir::new("transcript-page-refusal-check");
    let store = store_with_broca_task(&scratch, SESSION);
    let document = json!({"send_requests": {"send-1": {
        "send_id": "send-1", "request": {"prompt": "text\n".repeat(45_000)}
    }}});
    store
        .set_task_substrate_run_json(TASK, Some(&document.to_string()), 2000)
        .unwrap();
    let consumer = transcript_claim_consumer_for_test(Arc::new(|params| {
        let ordinal = params["from_ordinal"].as_u64().unwrap_or(0);
        assert!(ordinal < 3);
        json!({
            "history_version": 1, "incarnation": "refusal-check",
            "next_from_ordinal": (ordinal < 2).then_some(ordinal + 1),
            "messages": [{"ordinal": ordinal, "mid": format!("m{ordinal}"), "message": {
                "role": "assistant", "content": [{"type": "text", "text": format!("page {ordinal}")}]
            }}],
        })
    }))
    .with_worker_store(store);
    let before = RUN_STATE_DECODES.get();
    let messages = consumer
        .read(Path::new("/work/repo"), SESSION)
        .await
        .unwrap();
    assert_eq!(messages.len(), 3);
    assert_eq!(RUN_STATE_DECODES.get() - before, 0);
}
