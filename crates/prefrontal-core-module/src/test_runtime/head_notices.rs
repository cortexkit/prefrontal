//! Registers the heads of tasks and reads the notices that reach them.

use std::sync::Arc;
use std::time::Duration;

use prefrontal_base::clock::now_ms;
use prefrontal_core::ask::store::AskStore;
use serde_json::{json, Value};

use crate::manager_runtime::ManagerRuntime;

/// Registers `session` as the residence of a live head agent. A worker's
/// completion notice is an inbox item for the head its parent session
/// belongs to, so a test that reads the notice registers that head first.
pub fn register_parent_head(rt: &ManagerRuntime, session: &str) {
    // This helper only fills in a missing head. If the session already
    // has a registered head (for example a Pi head), leave its residence
    // unchanged instead of re-registering it as OpenCode.
    let exists: bool = rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM agent WHERE role='head' AND terminal_reason IS NULL
         AND json_extract(residence_address_json,'$.session')=?1)",
            [session],
            |r| r.get(0),
        )
        .unwrap();
    if exists {
        return;
    }
    rt.store
        .register_inbox_test_head(&format!("head-{session}"), "opencode", session)
        .unwrap();
}

/// Registers a live head agent in the parent session of every task the
/// test records, now or later (see `register_inbox_test_heads_for_parents`).
pub fn register_parent_heads(rt: &ManagerRuntime) {
    rt.store.register_inbox_test_heads_for_parents().unwrap();
}

pub fn operational_notice(
    rt: &ManagerRuntime,
    key: &str,
) -> Result<Option<crate::inbox::family_a::LegacyShapedNotice>, String> {
    Ok(crate::inbox::family_a::legacy_notice_payload_for_tests(
        rt.store.as_ref(),
        key,
    ))
}

pub fn group_b_notice(
    rt: &ManagerRuntime,
    family: &str,
    id: &str,
) -> prefrontal_core_store::inbox::InboxItem {
    rt.store
        .inbox_core_item_by_source(family, "key", id)
        .unwrap()
        .expect("the producer committed its inbox item")
}

pub fn group_b_text(rt: &ManagerRuntime, item: &prefrontal_core_store::inbox::InboxItem) -> String {
    crate::inbox::render::render_item(
        item,
        None,
        crate::inbox::render::RenderMode::Idle,
        &crate::inbox::family_a::CoreTemplates::new(Arc::clone(&rt.store)),
    )
    .unwrap()
}

pub fn group_b_count(rt: &ManagerRuntime, family: &str) -> i64 {
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .query_row(
            "SELECT count(*) FROM inbox_item WHERE family=?1",
            [family],
            |r| r.get(0),
        )
        .unwrap()
}

/// Present one notice at the fixture clock and commit its positive receipt.
/// Reminder counters must follow that receipt, not insertion into the inbox.
pub fn land_group_b_notice(rt: &ManagerRuntime, family: &str, id: &str, at: i64) {
    use prefrontal_core_store::inbox::*;
    let item = group_b_notice(rt, family, id);
    let residence = rt
        .store
        .inbox_target_residence(&item.target)
        .unwrap()
        .unwrap();
    let reply = rt
        .store
        .inbox_claim(&InboxClaim {
            target: item.target.clone(),
            candidate_ids: vec![item.item_id.clone()],
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: residence.epoch,
            // A running Broca worker that advertises steer, or an idle head.
            observation: if matches!(item.target, InboxTarget::Worker(_)) {
                ActivityObservation {
                    boot_id: "fixture".into(),
                    sequence: 1,
                    idle: false,
                    capabilities: json!({"steer":true}),
                }
            } else {
                ActivityObservation {
                    boot_id: "fixture".into(),
                    sequence: 1,
                    idle: true,
                    capabilities: json!({}),
                }
            },
            ride_only_ids: vec![],
            now_ms: at,
        })
        .unwrap();
    let ClaimReply::Claimed(claim) = reply else {
        panic!(
            "the fixture notice must be claimable: {reply:?}; item={item:?}; ask={:?}",
            rt.store.get(id).unwrap()
        )
    };
    assert_eq!(
        rt.store
            .inbox_commit_bytes(&BytesCommit {
                attempt_id: claim.attempt.attempt_id.clone(),
                members: vec![RenderedMember {
                    item_id: item.item_id,
                    kept: true,
                    render_failed: false,
                    counted_only: false
                }],
                bytes: group_b_text(rt, &claim.items[0]).into_bytes(),
                bytes_hash: "fixture".into(),
                wire_request: json!({}),
                named_unconfirmed: vec![],
                ride_only_ids: vec![],
                now_ms: at,
            })
            .unwrap(),
        BytesReply::Ready
    );
    assert!(rt
        .store
        .inbox_mark_sending(&claim.attempt.attempt_id, at)
        .unwrap());
    rt.store
        .inbox_receipt(&claim.attempt.attempt_id, &ReceiptOutcome::Landed, at)
        .unwrap();
}

pub async fn flush_inbox(rt: &Arc<ManagerRuntime>) {
    crate::test_runtime::runner_heads::CapturedSender::elapse_quiet_window(rt);
    if !rt.inbox.is_recovered() {
        rt.recover_inbox_on_boot();
    }
    rt.run_inbox_scheduler_pass().await;
    tokio::task::yield_now().await;
}

pub async fn next_inbox_notice(
    rt: &Arc<ManagerRuntime>,
    stream: &mut tokio::sync::mpsc::UnboundedReceiver<
        crate::test_runtime::runner_heads::CapturedSend,
    >,
) -> crate::test_runtime::runner_heads::CapturedSend {
    flush_inbox(rt).await;
    match tokio::time::timeout(Duration::from_secs(2), stream.recv()).await {
        Ok(Some(frame)) => frame,
        result => {
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            let items = conn
                .prepare("SELECT family,state,retired_reason,source_json,target_id FROM inbox_item")
                .unwrap()
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, Option<String>>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                    ))
                })
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let agents = conn
                .prepare("SELECT agent_id,residence_harness,residence_address_json FROM agent")
                .unwrap()
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let blocks = conn.prepare("SELECT item_id,kind,COALESCE(boot_id,''),COALESCE(activity_seq,-1),COALESCE(retry_at_ms,-1) FROM inbox_claim_block")
                .unwrap().query_map([], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,i64>(3)?,r.get::<_,i64>(4)?)))
                .unwrap().collect::<Result<Vec<_>,_>>().unwrap();
            let activity = agents
                .iter()
                .filter_map(|(_, _, address)| {
                    let address: Value = serde_json::from_str(address).ok()?;
                    let session = address["session"].as_str()?.to_owned();
                    Some((session.clone(), rt.core_ctx.session_activity.get(&session)))
                })
                .collect::<Vec<_>>();
            let observations = rt
                .store
                .live_runner_head_bindings()
                .unwrap()
                .into_iter()
                .map(|binding| {
                    let observation = rt.store.runner_head_observation(&binding.agent_id);
                    (binding.agent_id, observation)
                })
                .collect::<Vec<_>>();
            panic!(
                "inbox delivery did not arrive (timed_out={}): items={items:?}; agents={agents:?}; blocks={blocks:?}; activity={activity:?}; observations={observations:?}",
                result.is_err()
            )
        }
    }
}

pub fn acknowledge_inbox_notice(
    rt: &Arc<ManagerRuntime>,
    notice: &crate::test_runtime::runner_heads::CapturedSend,
) {
    rt.store
        .inbox_receipt(
            &notice.attempt_id,
            &prefrontal_core_store::inbox::ReceiptOutcome::Landed,
            now_ms(),
        )
        .unwrap();
}

/// A worker's completion notice as the inbox holds it. `payload_json` is
/// the payload the legacy completion intent carried (its facts plus the
/// text part as written at the terminal transition); `text` is the notice
/// as an inbox delivery would render it now.
#[allow(dead_code)]
pub struct CompletionNoticeView {
    pub item: prefrontal_core_store::inbox::InboxItem,
    pub payload_json: String,
    pub text: String,
    /// The session the notice's target lives in now: the head's residence
    /// session, or the parent worker's bound session.
    pub target_session: Option<String>,
}

/// The completion notice of the run that `notify_id` (a run-scoped
/// finalization id, `notify-{task}-r{run}`) names. Shaped like a store
/// lookup so a test reads it where it read the legacy intent.
pub fn completion_notice(
    rt: &ManagerRuntime,
    notify_id: &str,
) -> Result<Option<CompletionNoticeView>, String> {
    let (task_id, run) = notify_id
        .strip_prefix("notify-")
        .and_then(|rest| rest.rsplit_once("-r"))
        .ok_or_else(|| format!("not a run-scoped completion id: {notify_id}"))?;
    let key = format!(
        "{}:{task_id}:{run}",
        prefrontal_core_store::inbox::WORKER_COMPLETION
    );
    let Some(item) = rt
        .store
        .inbox_core_item_by_key(prefrontal_core_store::inbox::WORKER_COMPLETION, &key)
        .map_err(|error| error.to_string())?
    else {
        return Ok(None);
    };
    let cortexkit_role_agent_inbox::post::Content::Template(content) = &item.notice.content else {
        return Err("a completion notice renders from a template".into());
    };
    let slots = &content.template.slots;
    let mut payload = slots.get("payload").cloned().unwrap_or_else(|| json!({}));
    payload["parts"] = json!([{"type": "text", "text": format!(
        "<system-reminder>\n{}\n</system-reminder>",
        slots.get("text").and_then(Value::as_str).unwrap_or("")
    )}]);
    let text = crate::inbox::family_a::render_worker_completion(Some(&rt.store), slots);
    let conn =
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path).map_err(|error| error.to_string())?;
    let target_session = match &item.target {
        prefrontal_core_store::inbox::InboxTarget::Head(agent) => conn.query_row(
            "SELECT json_extract(residence_address_json,'$.session') FROM agent WHERE agent_id=?1",
            [agent],
            |row| row.get(0),
        ),
        prefrontal_core_store::inbox::InboxTarget::Worker(task) => conn.query_row(
            "SELECT session_id FROM manager_task WHERE background_task_id=?1",
            [task],
            |row| row.get(0),
        ),
    }
    .map_err(|error| error.to_string())?;
    Ok(Some(CompletionNoticeView {
        item,
        payload_json: payload.to_string(),
        text,
        target_session,
    }))
}

/// Source key and stored producer payload of each notice, oldest first.
/// Native notices come from inbox items; the legacy branch stages or reads
/// historical effects used by receipt-path tests.
pub fn parent_notices(rt: &ManagerRuntime, prefix: &str) -> Vec<(String, Value)> {
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT json_extract(source_json,'$.key') AS id,json_extract(source_json,'$.payload') AS payload,insert_seq AS seq FROM inbox_item
             WHERE principal='core' AND json_extract(source_json,'$.key') LIKE ?1 AND json_type(source_json,'$.payload')='object'
             UNION ALL SELECT effect_id,payload_json,rowid FROM effect_intent e
             WHERE effect_type='notify_parent' AND effect_id LIKE ?1
               AND NOT EXISTS(SELECT 1 FROM inbox_item WHERE json_extract(source_json,'$.key')=e.effect_id)
             ORDER BY seq,id",
        )
        .unwrap();
    stmt.query_map([format!("{prefix}%")], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })
    .unwrap()
    .map(|row| {
        let (id, payload) = row.unwrap();
        (id, serde_json::from_str::<Value>(&payload).unwrap())
    })
    .collect()
}
