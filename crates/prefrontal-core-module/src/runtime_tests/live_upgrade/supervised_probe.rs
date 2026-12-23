//! In-process scope work and observations in the supervised child.

use std::io::{Read, Write};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use prefrontal_base::flow_read_scope::ReadScope;
use prefrontal_base::scope_owner::{self, run_scope_record, RunScopeChange};
use prefrontal_core_store::run_scope::{NewOwnedRunScope, RunScopeLifecycle, RunScopeOwner};
use subc_protocol::scope::{ScopeAttributes, ScopeParent, ScopeRecordOutcome};
use subc_protocol::Principal;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::time::Instant;

use super::{wait_for, BUDGET, CHILD_PROBE, CHILD_ROOT};
use crate::{CoreHandler, PREFRONTAL_MODULE_ID};

const AGENT: &str = "agent_upgrade_test";
const RUN_ID: &str = "supervised-upgrade";
pub(super) const RUN: &str = "run:supervised-upgrade";
const HELD: &str = "supervised-held";
pub(super) const HELD_REF: &str = "flow-read/supervised-held";

#[derive(Clone, Copy, Debug)]
#[repr(u8)]
pub(super) enum Event {
    HookInFlight,
    Held,
    RepairInFlight,
    RepairHeld,
    Resumed,
    HoldBlockingWork,
    BlockingWorkStarted,
}

impl Event {
    pub(super) async fn send(self, wire: &mut UnixStream) {
        wire.write_u8(self as u8)
            .await
            .unwrap_or_else(|error| panic!("send {self:?}: {error}"));
    }

    pub(super) async fn expect(self, wire: &mut UnixStream) {
        let event = wire
            .read_u8()
            .await
            .unwrap_or_else(|error| panic!("receive {self:?}: {error}"));
        assert_eq!(event, self as u8, "expected {self:?}");
    }
}

pub(super) async fn hold_blocking_work(wire: &mut UnixStream) {
    Event::HoldBlockingWork.send(wire).await;
    Event::BlockingWorkStarted.expect(wire).await;
}

pub(super) fn booted(handler: &CoreHandler) {
    assert_stripped(handler);
    let handler = handler.clone();
    let root = std::path::PathBuf::from(std::env::var_os(CHILD_ROOT).unwrap());
    tokio::spawn(async move {
        let core = handler.state().unwrap();
        let lifecycle = &handler.inner.live_upgrade;
        let owner = lifecycle.lock().owner.clone().unwrap();
        wait_for(|| lifecycle.import_done.load(Ordering::Acquire).then_some(())).await;
        open_program_run(&root, &core.store, &owner).await;
        let original = core.store.owned_run_scope(RUN_ID).unwrap().unwrap();
        let (_, old_jobs, _) = lifecycle.running_jobs().unwrap();
        let mut wire = UnixStream::connect(std::env::var_os(CHILD_PROBE).unwrap())
            .await
            .unwrap();
        wire.write_u32(std::process::id()).await.unwrap();

        let event = wire.read_u8().await.unwrap();
        if event == Event::HoldBlockingWork as u8 {
            let mut wire = wire.into_std().unwrap();
            wire.set_nonblocking(false).unwrap();
            wire.set_read_timeout(Some(BUDGET)).unwrap();
            tokio::task::spawn_blocking(move || {
                wire.write_all(&[Event::BlockingWorkStarted as u8]).unwrap();
                // The peer keeps this socket open until it checks the exit report.
                let _ = wire.read_exact(&mut [0]);
            });
            return;
        }
        assert_eq!(event, Event::HookInFlight as u8, "expected HookInFlight");
        assert!(lifecycle
            .lock()
            .gap
            .as_ref()
            .is_some_and(|gap| matches!(gap.phase, crate::live_upgrade::Phase::HookSent(_))));
        let basal = Principal::Reserved {
            module_id: "basal".into(),
        };
        let scope = ReadScope::for_tool(
            Some(owner.clone()),
            &basal,
            "flow",
            ScopeParent::new(
                Principal::Reserved {
                    module_id: PREFRONTAL_MODULE_ID.into(),
                },
                original.invoking_ref.clone(),
                original.invoking_epoch,
            ),
            ScopeAttributes::default(),
            HELD,
            crate::now_ms() + 60_000,
            Instant::now() + Duration::from_secs(20),
        );
        tokio::pin!(scope);
        assert!(futures_util::poll!(&mut scope).is_pending());
        Event::Held.send(&mut wire).await;

        // The peer has the repair request but has not answered it. Poll the
        // same open again to check that readiness alone didn't let it send.
        Event::RepairInFlight.expect(&mut wire).await;
        assert!(futures_util::poll!(&mut scope).is_pending());
        assert!(!owner
            .coordinator()
            .flow_reads
            .lock()
            .unwrap()
            .contains_key(HELD_REF));
        Event::RepairHeld.send(&mut wire).await;

        let lease = scope.await.unwrap().unwrap();
        assert_eq!(lease.record.scope_ref, HELD_REF);
        assert!(Arc::ptr_eq(&core, &handler.state().unwrap()));
        assert!(Arc::ptr_eq(
            &owner,
            lifecycle.lock().owner.as_ref().unwrap()
        ));
        let (generation, jobs, _) = lifecycle.running_jobs().unwrap();
        assert_eq!((generation, jobs), (1, old_jobs));
        let live = core.store.owned_run_scope(RUN_ID).unwrap().unwrap();
        assert_eq!(live.lifecycle, RunScopeLifecycle::Running);
        assert_eq!(live.scope_epoch, original.scope_epoch);
        assert_stripped(&handler);

        let mut view = owner.synced_view();
        let passes = view.borrow_and_update().passes;
        scope_owner::scope_set_changed();
        view.wait_for(|v| v.passes > passes).await.unwrap();
        Event::Resumed.send(&mut wire).await;
        // Keep the flow read open until the supervisor stops the child.
        std::future::pending::<()>().await;
        drop(lease);
    });
}

fn assert_stripped(handler: &CoreHandler) {
    let ack = handler.inner.startup_ack.get().expect("retained boot ACK");
    assert!(
        ack.resume_token.is_none(),
        "the retained ACK contains a token"
    );
}

async fn open_program_run(
    root: &Path,
    store: &prefrontal_core_store::AlfonsoCoreStore,
    owner: &crate::live_upgrade::Owner,
) {
    let now = crate::now_ms() as i64;
    let machine = store.ensure_local_machine_binding().unwrap();
    // Seed a local head as the invoking parent, then publish its real scope.
    rusqlite::Connection::open(root.join("store.db")).unwrap().execute(
        "INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,
           residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
         VALUES (?1,?1,'test','head',?1,?2,'broca',?3,0,'live',?4,?4)",
        rusqlite::params![AGENT, machine.machine_id, r#"{"lineage":"session","version":1}"#, now],
    ).unwrap();
    store.register_head_session_scope(AGENT, now).unwrap();
    let head = store.session_scope_for_agent(AGENT).unwrap().unwrap();
    let mut view = owner.synced_view();
    scope_owner::scope_set_changed();
    view.wait_for(|v| v.scopes.get(&head.scope_ref) == Some(&head.scope_epoch))
        .await
        .unwrap();

    let coordinator = owner.coordinator();
    let _publication = coordinator.lock().await;
    let run = store
        .insert_owned_run_scope(&NewOwnedRunScope {
            run_id: RUN_ID.into(),
            outer_call_key: None,
            owner: RunScopeOwner::Head(AGENT.into()),
            invoking_ref: head.scope_ref,
            invoking_epoch: head.scope_epoch,
            expires_at_ms: now + 120_000,
            catalog_json: "[]".into(),
        })
        .unwrap()
        .row;
    assert_eq!(run.scope_ref, RUN);
    let reply = owner
        .apply_run_scope(
            owner.next_generation(now),
            RunScopeChange::Open(run_scope_record(&run).unwrap()),
        )
        .await
        .unwrap();
    assert_eq!(reply.results.len(), 1);
    assert_eq!(reply.results[0].outcome, ScopeRecordOutcome::Created);
    assert!(store.start_run_scope(&run.run_id).unwrap());
    let live = store.owned_run_scope(&run.run_id).unwrap().unwrap();
    assert_eq!(live.lifecycle, RunScopeLifecycle::Running);
}
