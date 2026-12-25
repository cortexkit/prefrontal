//! A runtime with a head and a worker that Cingulate sends permission notices about.

use std::sync::Arc;

use prefrontal_base::clock::now_ms;
use prefrontal_base::consent_client::tests::{provider, FixtureTransport};
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::RecordTaskInput;
use serde_json::{json, Value};
use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
use subc_protocol::Principal;

use crate::manager_runtime::ManagerRuntime;
use crate::test_runtime::runtime::runtime;

// Notices address daemon scopes, not native session IDs: the worker
// is at epoch 3 and its head at epoch 7. When the head itself asks for
// permission, the notice has no separate "head" field.
// These scope/recipient rules follow Cingulate's permission-ask contract.
pub const HEAD_ASK: &str = r#"{"elicitation_id":"acc_example","purpose":"head_ask","asker":{"scope_ref":"22222222222222222222222222222222","scope_epoch":3},"head":{"scope_ref":"11111111111111111111111111111111","scope_epoch":7},"fields":{"tool":"read","operation":"read","paths":["/tmp/result"],"reason":"Read the result","head_policy":"allow","answers":["allow_once","allow_scope","deny","escalate"]}}"#;

pub fn cingulate() -> Principal {
    Principal::Reserved {
        module_id: "cingulate".into(),
    }
}

pub fn value(raw: &str) -> Value {
    serde_json::from_str(raw).unwrap()
}

pub fn head_stamp(reference: &str, agent: &str) -> ScopeStamp {
    ScopeStamp::new(
        Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        reference,
        7,
        ScopeKind::Head,
    )
    .with_attributes(
        ScopeAttributes::new()
            .with_agent_id(Some(agent.into()))
            .with_delegates(true),
    )
    .with_owner_authorized(true)
}

pub fn fixture() -> (Arc<ManagerRuntime>, Arc<FixtureTransport>) {
    fixture_with_worktree_json(None)
}

pub fn fixture_with_worktree_json(
    worktree_json: Option<String>,
) -> (Arc<ManagerRuntime>, Arc<FixtureTransport>) {
    fixture_with_runtime(runtime(), worktree_json)
}

pub fn fixture_with_runtime(
    mut rt: Arc<ManagerRuntime>,
    worktree_json: Option<String>,
) -> (Arc<ManagerRuntime>, Arc<FixtureTransport>) {
    let wire = Arc::new(FixtureTransport::default());
    *wire.catalog.lock().unwrap() = Ok(vec![provider("cingulate")]);
    *wire.reply.lock().unwrap() = Ok(json!({"result":{"ok":true}}));
    Arc::get_mut(&mut rt)
        .unwrap()
        .set_consent_transport(wire.clone());
    let machine = rt.store.ensure_local_machine_binding().unwrap().machine_id;
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    for (agent, session) in [("head-agent", "ses_head"), ("other-agent", "ses_other")] {
        conn.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms) VALUES (?1,?1,?1,'head',?1,?2,'opencode',?3,0,'live',1,1)",rusqlite::params![agent,machine,json!({"version":1,"server":"local","session":session}).to_string()]).unwrap();
    }
    rt.store.reconcile_session_scopes(now_ms(), 60_000).unwrap();
    conn.execute("UPDATE session_scope SET scope_ref='11111111111111111111111111111111',scope_epoch=7 WHERE agent_id='head-agent'",[]).unwrap();
    conn.execute("UPDATE session_scope SET scope_ref='33333333333333333333333333333333',scope_epoch=7 WHERE agent_id='other-agent'",[]).unwrap();
    rt.store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_permission".into(),
                parent_session_id: Some("ses_head".into()),
                parent_directory: Some(rt.core_ctx.project_root.to_string_lossy().into_owned()),
                owner_provider_id: Some("prov".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                agent: Some("mason".into()),
                worktree_json,
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    let task = rt.store.get_task("bg_permission").unwrap().unwrap();
    rt.store
        .set_task_session("bg_permission", "ses_worker", task.row_version, now_ms())
        .unwrap();
    conn.execute("UPDATE session_scope SET scope_ref='22222222222222222222222222222222',scope_epoch=3 WHERE task_id='bg_permission'",[]).unwrap();
    (rt, wire)
}

pub async fn notice(rt: &Arc<ManagerRuntime>, raw: &str) -> Value {
    rt.dispatch_session_notice(Some(&cingulate()), value(raw))
        .await
        .unwrap()
}
