//! The board liveness pass: busy/idle flips from adopted runner heads, and
//! the session-liveness entries published for them.

use super::*;

impl ManagerRuntime {
    /// Record busy/idle flips from adopted runner heads and publish session
    /// liveness. A durable idle flip lets the board flag a wait that outlived
    /// that transition, including after a daemon restart.
    ///
    /// Each published entry carries the session's last recorded activity, not
    /// this pass's time, so an unchanged session publishes the same value every
    /// pass and the liveness writer skips rewriting it.
    pub async fn run_board_liveness_pass(self: &Arc<Self>, now: i64) {
        let runner_heads = match self.store.live_runner_head_board_liveness_inputs() {
            Ok(heads) => heads,
            Err(error) => {
                eprintln!("[board] runner head list failed: {error}");
                return;
            }
        };
        let runner_sessions: HashSet<_> = runner_heads
            .iter()
            .map(|input| input.binding.native_session.as_str())
            .collect();
        for input in &runner_heads {
            let head = &input.binding;
            let reading = match &input.observation {
                Ok(reading) => reading,
                Err(error) => {
                    eprintln!("[board] runner head observation failed: {error}");
                    continue;
                }
            };
            let (Some(busy), Some(observed_at)) = (reading.busy, reading.observed_at_ms) else {
                continue;
            };
            if let Err(error) = self
                .store
                .record_board_runner_idle(input, !busy, observed_at)
            {
                eprintln!("[board] runner head idle transition record failed: {error}");
                continue;
            }
            // A runner head's activity clock moves at its run starts and ends
            // (and when a frame shows activity while core had it idle); a run's
            // end is also stamped separately on receipt.
            let last_activity = reading
                .last_turn_end_ms
                .map_or(observed_at, |ended| ended.max(observed_at));
            self.work.emit_session_liveness_transition(
                self.work_context().ports,
                &head.native_session,
                if busy {
                    SessionLivenessState::Active
                } else {
                    SessionLivenessState::Idle
                },
                last_activity,
                SessionLivenessMetadata::Known {
                    canonical_root: &head.project_root,
                    harness: &head.harness,
                    project_id_hint: None,
                },
            );
        }
        let candidates = match self.store.list_primary_session_evidence() {
            Ok(candidates) => candidates,
            Err(error) => {
                eprintln!("[board] candidate list failed: {error}");
                return;
            }
        };
        for candidate in candidates {
            // Adopted heads are measured by their runner, even if an old plugin candidate remains.
            if runner_sessions.contains(candidate.session_id.as_str()) {
                continue;
            }
            if !self
                .rooms
                .board_room_is_primary_for_session(&candidate.session_id)
            {
                continue;
            }
            // Without a runner's idle measurement, keep the session active.
            // A false idle transition would mark the session's board waits stale.
            let observed_at = self.board_idle_observation_at(&candidate.session_id, false, now);
            if let Err(error) =
                self.store
                    .observe_board_idle(&candidate.session_id, false, observed_at)
            {
                eprintln!(
                    "[board] idle transition record failed for {}: {error}",
                    candidate.session_id
                );
                continue;
            }
            // Resolve the same live residence used by delivery; never label an
            // unregistered or ambiguous session with a guessed harness.
            let harness = ["opencode", "pi", "broca"]
                .into_iter()
                .find_map(|known_harness| {
                    self.store
                        .find_live_agent_id_by_residence_session(
                            known_harness,
                            &candidate.session_id,
                        )
                        .ok()
                        .flatten()
                        .map(|_| known_harness.to_string())
                });
            if let Some(harness) = harness {
                // The newest of the session's primary-session evidence and the
                // last lifecycle event core received for it.
                let last_activity = self
                    .session_activity_reading(&candidate.session_id)
                    .map_or(candidate.last_activity_ms, |(_, at)| {
                        at.max(candidate.last_activity_ms)
                    });
                self.work.emit_session_liveness_transition(
                    self.work_context().ports,
                    &candidate.session_id,
                    SessionLivenessState::Active,
                    last_activity,
                    SessionLivenessMetadata::Known {
                        canonical_root: &candidate.directory,
                        harness: &harness,
                        project_id_hint: None,
                    },
                );
            } else {
                static UNKNOWN_HARNESS_LOGGED: std::sync::OnceLock<Mutex<HashSet<String>>> =
                    std::sync::OnceLock::new();
                let logged = prefrontal_core::held_memory::once(
                    "rooms.unknown_harness_log",
                    &UNKNOWN_HARNESS_LOGGED,
                );
                if logged
                    .lock()
                    .expect("unknown harness log set poisoned")
                    .insert(candidate.session_id.clone())
                {
                    eprintln!(
                        "[board] cannot emit session liveness for {}: harness is unknown",
                        candidate.session_id
                    );
                }
            }
        }
        self.fleet_share
            .refresh_board_waits(&self.store, None)
            .await;
    }
}
