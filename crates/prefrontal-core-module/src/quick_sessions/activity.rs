//! Which quick sessions are working and when each last was, as the runners' run
//! events tell it. A session whose runner sends no events says neither.
use super::*;

use prefrontal_base::{
    bus::{
        broca_run_events::BrocaRunEvents,
        run_activity::{RunActivity, RunActivityListener, RunChange},
    },
    persona::quick_session::runner_ref,
};
use prefrontal_core_module::manager_runtime::ManagerRuntime;
use prefrontal_core_store::quick_sessions::RunPosition;

use super::turn_failures::{TurnEnd, TurnReadPort, TurnReads};

struct Listener {
    service: Arc<Service>,
    turns: Option<Arc<TurnReads>>,
}

impl Service {
    /// Hear of every run's start and end from now on. Call it before the bus
    /// consumer starts.
    pub(crate) fn follow_runs(
        self: &Arc<Self>,
        events: &BrocaRunEvents,
        manager: &Arc<ManagerRuntime>,
    ) {
        self.listen_for_runs(events, Some(Arc::new(Arc::downgrade(manager))));
    }

    pub(super) fn listen_for_runs(
        self: &Arc<Self>,
        events: &BrocaRunEvents,
        port: Option<Arc<dyn TurnReadPort>>,
    ) {
        if let Err(error) = self.store.fill_quick_session_runner_refs(runner_ref) {
            tracing::warn!(%error, "older quick sessions can't show whether they are working");
        }
        events.report_runs_to(Arc::new(Listener {
            service: Arc::clone(self),
            turns: port.map(TurnReads::new),
        }));
    }

    fn apply_run(
        &self,
        activity: &RunActivity,
        at_ms: i64,
        read_end: impl FnOnce(String),
    ) -> Result<(), CoreStoreError> {
        let Ok(seq) = i64::try_from(activity.seq) else {
            return Ok(());
        };
        let Some(id) = self.store.quick_session_for_run(&activity.session_ref)? else {
            return Ok(());
        };
        let _guard = self
            .mutation
            .lock()
            .expect("quick session publication lock poisoned");
        let working = match activity.change {
            RunChange::Started => Some(true),
            RunChange::Ended => Some(false),
            RunChange::Lost => None,
        };
        // Lost events only take back what the row shows. With nothing shown there
        // is no change to tell, but a start from before the loss must still come
        // too late, so the row's position moves on in any case.
        let shown = working.is_some() || self.working().contains_key(&id);
        let position = RunPosition {
            epoch: &activity.epoch,
            seq,
            at_ms,
        };
        let Some(recorded) = self.store.record_quick_session_run(
            &activity.session_ref,
            position,
            working.is_some(),
            shown,
        )?
        else {
            return Ok(());
        };
        // Before the notice, so that a list read after it sees this change.
        match working {
            Some(working) => self.working().insert(recorded.id.clone(), working),
            None => self.working().remove(&recorded.id),
        };
        if let Some(version) = recorded.version {
            let _ = self.changes.send(SessionChange {
                version,
                id: recorded.id.clone(),
                deleted: false,
            });
        }
        // Enqueue under the publication lock so concurrent deliveries keep the order of the row updates.
        if activity.change == RunChange::Ended {
            read_end(recorded.id);
        }
        Ok(())
    }

    pub(super) fn working(&self) -> std::sync::MutexGuard<'_, HashMap<String, bool>> {
        self.working
            .lock()
            .expect("quick session activity poisoned")
    }

    pub(super) fn add_activity(&self, value: &mut Value, row: &StoredSession) {
        if let Some(working) = self.working().get(&row.id) {
            value["activity"] = json!(if *working { "working" } else { "idle" });
        }
        if let Some(at) = row.last_activity_at_ms {
            value["last_activity_at_ms"] = json!(at);
        }
        if let Some(failure) = &row.last_turn_failed {
            value["last_turn_failed"] = json!(failure);
        }
    }

    /// Add the current activity and outcome to an open reply, including a replay
    /// of an already saved reply that predates those changes.
    pub(super) fn add_opened_activity(&self, value: &mut Value) {
        let Some(id) = value["id"].as_str() else {
            return;
        };
        match self.store.quick_session(id) {
            Ok(Some(row)) => self.add_activity(value, &row),
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(%error, "could not read an opened quick session's activity");
            }
        }
    }
}

impl RunActivityListener for Listener {
    fn run_changed(&self, activity: &RunActivity, at_ms: i64) {
        if let Err(error) = self.service.apply_run(activity, at_ms, |id| {
            if let Some(turns) = &self.turns {
                let run_id = activity.run_id.clone();
                turns.enqueue(&self.service, id, TurnEnd { run_id, at_ms });
            }
        }) {
            tracing::warn!(%error, "could not record a quick session's run");
            // The event doesn't come again. Without it a session could show
            // "working" for good, so say nothing until its next event.
            self.service.working().clear();
        }
    }
}
