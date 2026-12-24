use subc_client_rs::config::{ConfigState, ConfigView};

use super::*;

// An unconsumed view still belongs to the bootstrap config channel.
type LiveApply = Result<Result<(), Vec<String>>, ConfigView>;

impl Gap {
    fn ack_validated(&self) -> bool {
        matches!(self.phase, Phase::HookSent(_) | Phase::ScopeAccepted)
    }
}

impl Lifecycle {
    pub(crate) fn apply_settings(
        &self,
        view: ConfigView,
        apply: impl FnOnce(ConfigView, bool) -> LiveApply,
    ) -> Result<LiveApply, Decision> {
        let mut state = self.lock();
        self.check_gap_deadline(&mut state);
        if let Some(decision) = &state.decision {
            return Err(decision.clone());
        }
        let user = view.project_id.is_none();
        if let Some(gap) = &state.gap {
            // The SDK starts the replacement's fresh config session only
            // after the first-frame hook returns. Anything earlier is old.
            if !gap.ack_validated() {
                return Ok(Ok(Ok(())));
            }
        }
        let resumed_user = user && state.gap.is_some();
        let result = apply(view, resumed_user);
        if resumed_user {
            self.check_gap_deadline(&mut state);
            if let Some(decision) = &state.decision {
                return Err(decision.clone());
            }
            match &result {
                Ok(Ok(())) => {
                    let gap = state.gap.as_mut().expect("applying in reconnect gap");
                    // A changed refresh still applies, but readiness records
                    // just the first successful user delivery on this wire.
                    if !gap.user_settings_applied {
                        gap.user_settings_applied = true;
                        self.make_ready(&mut state);
                    }
                }
                Ok(Err(_)) => {
                    self.decide(&mut state, Decision::Failure(Failure::SettingsApplyFailed));
                }
                Err(_) => unreachable!("a reconnect gap requires committed startup"),
            }
        }
        Ok(result)
    }

    // Call only when the SDK identifies the refusal as a user delivery.
    fn user_settings_refused(&self, code: &'static str) {
        let mut state = self.lock();
        self.check_gap_deadline(&mut state);
        if state.gap.as_ref().is_some_and(Gap::ack_validated) {
            self.decide(
                &mut state,
                Decision::Failure(Failure::SettingsRefused(code)),
            );
        }
    }
}

impl CoreHandler {
    pub(crate) fn observe_daemon_config_state(&self, state: ConfigState) {
        tracing::info!(status = state.as_str(), "Managed settings delivery state");
        if matches!(
            state,
            ConfigState::ConfigGated { .. }
                | ConfigState::NotDeliveryTarget { .. }
                | ConfigState::AnchorPending { .. }
        ) {
            self.inner
                .live_upgrade
                .user_settings_refused(state.as_str());
        }
        self.note_user_config_state(state);
    }
}
