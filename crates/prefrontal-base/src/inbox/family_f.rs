//! Operational notices use the inbox like completion and peer notices. Their
//! deterministic source keys survive restarts; only the scheduler may deliver them.

use super::scheduler::{FamilyReadiness, Readiness};

/// A repeated streaming/tool event within one turn must stay read-only. On a
/// transition into busy, retain the existing inbox busy proof for correction
/// nudges, including those held by DND, so an old correction cannot follow a
/// newer turn. No separate activity journal is needed.
pub fn observe_activity(
    store: &AlfonsoCoreStore,
    tracker: &crate::session_activity::SessionActivityTracker,
    event: &prefrontal_core::manager::canonical::CanonicalEvent,
    now: i64,
) {
    use crate::session_activity::SessionActivity;
    let session = event.session_id();
    let was_busy = tracker
        .get(session)
        .is_some_and(|(activity, _)| activity == SessionActivity::Busy);
    tracker.observe(event, now);
    if was_busy {
        return;
    }
    let Some((SessionActivity::Busy, started_at)) = tracker.get(session) else {
        return;
    };
    let Ok(prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent)) =
        store.resolve_live_agent_id_by_session_id(session)
    else {
        return;
    };
    let Ok(Some(agent)) = store.get_agent_row(&agent) else {
        return;
    };
    let target = prefrontal_core_store::inbox::InboxTarget::Head(agent.agent_id);
    if let Err(error) = store.inbox_note_correction_turn(
        &target,
        super::scheduler::module_boot_id(),
        started_at,
        agent.residence.as_ref().map_or(0, |r| r.epoch),
        now,
    ) {
        tracing::error!(%error,session,"head turn could not invalidate pending correction nudges");
    }
}
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{Map, Value};
use std::sync::Arc;

pub struct OperationalReadiness {
    inner: super::family_c::PeerReadiness,
}

impl OperationalReadiness {
    pub fn new(
        store: Arc<AlfonsoCoreStore>,
        activity: Arc<crate::session_activity::SessionActivityTracker>,
    ) -> Self {
        Self {
            inner: super::family_c::PeerReadiness::new(store, activity),
        }
    }
}

impl FamilyReadiness for OperationalReadiness {
    fn readiness(&self, item: &prefrontal_core_store::inbox::InboxItem, now: i64) -> Readiness {
        self.inner.readiness(item, now)
    }

    fn not_ready_reason(&self, item: &prefrontal_core_store::inbox::InboxItem, now: i64) -> String {
        self.inner.not_ready_reason(item, now)
    }
}

pub fn render(id: &str, slots: &Map<String, Value>) -> Option<String> {
    prefrontal_core_store::inbox::GROUP_F_TEMPLATES
        .contains(&id)
        .then(|| {
            slots
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or("Operational notice")
                .to_owned()
        })
}

/// File a notice before the producer acknowledges its source. A store failure
/// leaves the source retryable; an admission refusal is alarmed by the store.
pub fn post(
    store: &AlfonsoCoreStore,
    family: &'static str,
    key: &str,
    task_id: Option<&str>,
    session: &str,
    payload: &Value,
    now: i64,
) -> bool {
    match store.inbox_group_f_notice(family, key, task_id, session, payload, now) {
        Ok(prefrontal_core_store::inbox::CoreNoticeOutcome::Unresolved {
            reason: "rate_limited" | "source_obsolete",
        }) => false,
        Ok(_) => true,
        Err(error) => {
            tracing::error!(family, key, %error, "operational inbox notice could not be committed");
            false
        }
    }
}
