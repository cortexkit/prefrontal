//! The same chat, once Agents and Projects has its sealed parts on the list of
//! what a move takes along.

use std::path::PathBuf;

use prefrontal_core_store::{
    agent_move::{MoveCheckoutPlan, MoveContent, MoveHeader},
    runner_head::RunnerHeadBinding,
};

use super::*;
use crate::agent_move::incoming::MoveAdoption;
use crate::agent_move::MoveReceiver;

/// Says only whether Agents and Projects takes sealed parts.
struct Registry {
    takes_parts: bool,
}

#[async_trait::async_trait]
impl MoveReceiver for Registry {
    async fn registry_takes_sealed_parts(&self) -> bool {
        self.takes_parts
    }
    fn prepared_plan(&self, _: &str) -> Result<PathBuf, ErrorBody> {
        unreachable!("nothing arrives here")
    }
    async fn checkout(&self, _: &MoveHeader) -> Result<String, ErrorBody> {
        unreachable!("nothing arrives here")
    }
    async fn preflight(
        &self,
        _: &MoveHeader,
        _: &MoveContent,
        _: &str,
    ) -> Result<MoveCheckoutPlan, ErrorBody> {
        unreachable!("nothing arrives here")
    }
    async fn compose(&self, _: &RunnerHeadBinding) -> Result<MoveCheckoutPlan, ErrorBody> {
        unreachable!("nothing arrives here")
    }
    async fn resume(&self, _: &RunnerHeadBinding) -> Result<bool, ErrorBody> {
        unreachable!("nothing arrives here")
    }
    async fn adopt(&self, _: &RunnerHeadBinding) -> Result<MoveAdoption, ErrorBody> {
        unreachable!("nothing arrives here")
    }
}

async fn call(rig: &Rig, takes_parts: bool, op: &str, params: &Value) -> Result<Value, ErrorBody> {
    handle_with_scope_sync(
        rig.store.clone(),
        &Door::default(),
        Some(&Registry { takes_parts }),
        &rig.dir.join("files"),
        Some(&Principal::Reserved {
            module_id: "entorhinal".into(),
        }),
        op,
        params,
        30,
        &source_scope::ScopeAck { holds: true },
    )
    .await
}

async fn busy_state(rig: &Rig, takes_parts: bool) -> Value {
    let refs = json!({"refs": request(CUT)["refs"]});
    call(rig, takes_parts, "agent_data.busy", &refs)
        .await
        .unwrap()["refs"][0]["state"]
        .clone()
}

/// Confirm every list that would be sent now, and count them.
fn register(rig: &Rig) -> usize {
    let due = rig.store.sealed_parts_to_register(i64::MAX).unwrap();
    for work in &due {
        rig.store
            .record_sealed_parts_registered(&work.agent_id, work.parts.as_ref().unwrap())
            .unwrap();
    }
    due.len()
}

#[tokio::test]
async fn a_move_goes_through_once_the_parts_are_registered() {
    let rig = Rig::new();
    switched(&rig, Some(PART));
    for (registered, takes_parts) in [(false, true), (true, false)] {
        if registered {
            assert_eq!(register(&rig), 1);
        }
        assert_eq!(busy_state(&rig, takes_parts).await, "busy");
        let error = call(&rig, takes_parts, "agent_data.prepare", &request(CUT))
            .await
            .unwrap_err();
        assert_eq!(error.detail, Some(json!({"reason_code": CODE})));
        assert_eq!(error.message, TEXT);
    }
    assert_eq!(busy_state(&rig, true).await, "idle");
    let prepared = call(&rig, true, "agent_data.prepare", &request(CUT))
        .await
        .unwrap();
    assert_eq!(prepared["items"][0]["ref"], AGENT);
}

/// The chat's runner refuses its own `prepare` when it can't take the parts,
/// and by then core has frozen the Fonso already.
#[tokio::test]
async fn an_abort_after_the_runners_refusal_leaves_the_fonso_and_its_parts_as_they_were() {
    let rig = Rig::new();
    switched(&rig, Some(PART));
    assert_eq!(register(&rig), 1);
    // Later posts replace this one, which a frozen Fonso refuses.
    rig.post_for(AGENT, "carried", json!({})).unwrap();
    call(&rig, true, "agent_data.prepare", &request(CUT))
        .await
        .unwrap();
    assert!(rig.post_for(AGENT, "while-frozen", json!({})).is_err());

    call(&rig, true, "agent_data.abort", &request(CUT))
        .await
        .unwrap();
    rig.post_for(AGENT, "after-abort", json!({})).unwrap();
    // Nothing is sent again, and the parts still count as registered.
    assert_eq!(register(&rig), 0);
    assert_eq!(busy_state(&rig, true).await, "idle");
    call(&rig, true, "agent_data.prepare", &request(OTHER_CUT))
        .await
        .unwrap();
}
