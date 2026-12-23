use cortexkit_role_agent_inbox::post::{Attention, Content};
use prefrontal_core_store::{
    inbox::InboxTarget,
    run_scope::{NewOwnedRunScope, RunScopeOwner},
};

use super::*;

mod vectors;

const RUN: &str = "test-program";

fn start_program(rig: &Rig, parent: &ScopeStamp, owner: RunScopeOwner) -> ScopeStamp {
    let run = rig
        .store
        .insert_owned_run_scope(&NewOwnedRunScope {
            run_id: RUN.into(),
            outer_call_key: None,
            owner,
            invoking_ref: parent.scope_ref.clone(),
            invoking_epoch: parent.scope_epoch,
            expires_at_ms: NOW + 100,
            catalog_json: json!([{"module": PROVIDER, "tool":"record", "op":"record"}]).to_string(),
        })
        .unwrap()
        .row;
    let record = crate::scope_owner::run_scope_record(&run).unwrap();
    assert!(rig.store.start_run_scope(RUN).unwrap());
    ScopeStamp::new(
        reserved(CORE),
        record.scope_ref,
        record.scope_epoch,
        record.kind,
    )
}

fn start_head_program(rig: &Rig) -> ScopeStamp {
    for head in ["head-a", "head-b"] {
        rig.store
            .register_inbox_test_head(head, "opencode", &format!("session-{head}"))
            .unwrap();
    }
    start_program(rig, &head(A), RunScopeOwner::Head("head-a".into()))
}

fn assert_head_inbox(rig: &Rig, text: &str) {
    delivery::admit_pending(&rig.store, NOW + 1).unwrap();
    let items = rig
        .store
        .inbox_pending_items(&InboxTarget::Head("head-a".into()))
        .unwrap();
    assert_eq!(items.len(), 1, "{items:?}");
    let Content::Text(notice) = &items[0].notice.content else {
        panic!("expected a text notice");
    };
    assert_eq!(notice.text.lines().last(), Some(text));
    assert_eq!(items[0].notice.attention, Attention::Wake);
    assert!(rig
        .store
        .inbox_pending_items(&InboxTarget::Head("head-b".into()))
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn codemode_open_attaches_to_the_parent_heads_inbox() {
    let rig = Rig::new();
    let run = start_head_program(&rig);
    rig.sync("one", &[]).await;
    let item = rig.open(&run, "job").await;
    let progressed: ItemReply = response(rig.call(Some(&run), progress("one", "job")).await);
    assert_eq!(progressed.item, item);
    assert_head_inbox(&rig, "update");
}

#[tokio::test]
async fn codemode_finish_reaches_the_parent_head_after_close_and_provider_restart() {
    let rig = Rig::new();
    let run = start_head_program(&rig);
    rig.sync("one", &[]).await;
    let item = rig.open(&run, "job").await;
    assert!(rig.store.end_run_scope(RUN).unwrap());
    assert!(rig.store.settle_run_scope_end(RUN).unwrap());
    refusal(
        rig.call(Some(&run), open("late", "recording")).await,
        "not_orchestrator_session",
    );

    let synced = rig.sync("two", &["job"]).await;
    assert!(synced.lost.is_empty() && synced.unknown.is_empty());
    let listed: ListReply = response(rig.call(None, list()).await);
    assert_eq!(listed.items, [item]);

    let finished: ItemReply = response(rig.call(None, finish("two", "job", "done")).await);
    assert_eq!(finished.item.state, ItemState::Done);
    assert_head_inbox(&rig, "result");
}

#[tokio::test]
async fn codemode_open_from_a_worker_belongs_to_the_worker_task() {
    let rig = Rig::new();
    rig.add_worker();
    let worker = ScopeStamp::new(reserved(CORE), W, 1, ScopeKind::Worker);
    let run = start_program(&rig, &worker, RunScopeOwner::Worker(TASK.into()));
    rig.sync("one", &[]).await;
    rig.open(&run, "job").await;
    let items = rig
        .store
        .open_awaited_work_for_owner(
            prefrontal_core_store::awaited_work::AwaitedWorkOwner::Worker(TASK),
        )
        .unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].module, PROVIDER);
    let cancelled: ItemReply = response(rig.call(Some(&run), cancel("one", "job")).await);
    assert_eq!(cancelled.item.state, ItemState::Cancelled);
}

#[tokio::test]
async fn codemode_open_refuses_unrelated_or_foreign_ephemeral_scopes() {
    let rig = Rig::new();
    let run = start_head_program(&rig);
    rig.sync("one", &[]).await;
    for scope in [
        ScopeStamp::new(reserved(CORE), "run:unregistered", 1, ScopeKind::Ephemeral),
        ScopeStamp::new(
            reserved("other"),
            run.scope_ref.clone(),
            run.scope_epoch,
            run.kind,
        ),
        ScopeStamp::new(reserved(CORE), run.scope_ref, run.scope_epoch + 1, run.kind),
    ] {
        refusal(
            rig.call(Some(&scope), open("job", "recording")).await,
            "not_orchestrator_session",
        );
    }
}

#[tokio::test]
async fn codemode_open_refuses_a_run_whose_parent_is_gone() {
    let rig = Rig::new();
    let run = start_head_program(&rig);
    rig.sync("one", &[]).await;
    // The parent can retire before the run itself is marked terminal.
    rig.retire_a();
    refusal(
        rig.call(Some(&run), open("job", "recording")).await,
        "not_orchestrator_session",
    );
}
