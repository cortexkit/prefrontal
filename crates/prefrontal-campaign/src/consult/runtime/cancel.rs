//! Cancelling a consult or a spec campaign.

use super::*;

/// How often one cancel is tried against a consult that keeps moving.
const CANCEL_TRIES: usize = 3;

impl CampaignService {
    /// End a consult for its owner. The reply comes from the stored row: a cancel
    /// can find the consult already ended, and a split consult with a finished
    /// part ends as done, not as failed.
    pub async fn athena_cancel_op(
        &self,
        ports: Arc<dyn CampaignPorts>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        let consult_id = req_str(&params, "consultId")?;
        self.cancel_consult_with_reason(ports, &consult_id, "canceled")
            .await
    }

    pub async fn cancel_consult_for_replaced_computer(
        &self,
        ports: Arc<dyn CampaignPorts>,
        consult_id: &str,
    ) -> Result<Value, ManagerOpError> {
        self.cancel_consult_with_reason(
            ports,
            consult_id,
            prefrontal_core_store::replaced_computer::CODE,
        )
        .await
    }

    async fn cancel_consult_with_reason(
        &self,
        ports: Arc<dyn CampaignPorts>,
        consult_id: &str,
        reason: &str,
    ) -> Result<Value, ManagerOpError> {
        // The write below ends the consult only in the step it was read in. When
        // the drive moves it in between, nothing was written and nothing remembers
        // the cancel, so read the step that won and try again.
        for _ in 0..CANCEL_TRIES {
            let consult = read_consult(ports.as_ref(), consult_id)?;
            if consult.phase.is_terminal() {
                return Ok(already_terminal(&consult));
            }
            let snapshot = ports
                .store()
                .get_consult_snapshot(consult_id)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| ManagerOpError::corrupt("the consult disappeared"))?;
            if snapshot.consult.phase.is_terminal() {
                return Ok(already_terminal(&snapshot.consult));
            }
            #[cfg(any(test, feature = "test-support"))]
            run_before_cancel_hook_for_test(consult_id);
            let applied = match snapshot.consult.kind {
                ConsultKind::Verdict => matches!(
                    self.terminalize_consult(
                        ports.clone(),
                        &snapshot,
                        ConsultPhase::Failed,
                        reason,
                        None,
                    )
                    .await?,
                    ConsultCasOutcome::Applied { .. }
                ),
                ConsultKind::Spec => {
                    let phase =
                        CampaignPhase::parse(snapshot.consult.phase.token()).ok_or_else(|| {
                            ManagerOpError::invalid("spec phase cannot be canceled from this arm")
                        })?;
                    let outcome = self
                        .fail_spec_consult(ports.as_ref(), &snapshot, phase, reason)
                        .await?;
                    outcome != MutationOutcome::LostGeneration
                }
            };
            if applied {
                if snapshot.consult.kind == ConsultKind::Spec {
                    self.kick_consult(ports.as_ref(), consult_id.to_owned());
                }
                let ended = read_consult(ports.as_ref(), consult_id)?;
                return Ok(json!({
                    "state": "canceled",
                    "phase": ended.phase.token(),
                    "terminalReason": ended.terminal_reason,
                }));
            }
        }
        Ok(json!({ "state": "racing" }))
    }
}

fn read_consult(
    ports: &dyn CampaignPorts,
    consult_id: &str,
) -> Result<ConsultRecord, ManagerOpError> {
    ports
        .store()
        .get_consult(consult_id)
        .map_err(ManagerOpError::store)?
        .ok_or_else(|| ManagerOpError::invalid(format!("consult {consult_id} was not found")))
}

fn already_terminal(consult: &ConsultRecord) -> Value {
    json!({
        "state": "already_terminal",
        "phase": consult.phase.token(),
        "terminalReason": consult.terminal_reason,
    })
}

/// Test-only callbacks that run between a cancel's read and its write, keyed by
/// consult id. A callback runs again at every try.
#[cfg(any(test, feature = "test-support"))]
type BeforeCancelHook = Box<dyn FnMut() + Send>;

#[cfg(any(test, feature = "test-support"))]
static BEFORE_CANCEL_HOOKS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, BeforeCancelHook>>,
> = std::sync::LazyLock::new(Default::default);

#[cfg(any(test, feature = "test-support"))]
pub fn set_before_cancel_hook_for_test(consult_id: &str, hook: impl FnMut() + Send + 'static) {
    BEFORE_CANCEL_HOOKS
        .lock()
        .expect("cancel hooks poisoned")
        .insert(consult_id.to_owned(), Box::new(hook));
}

#[cfg(any(test, feature = "test-support"))]
fn run_before_cancel_hook_for_test(consult_id: &str) {
    if let Some(hook) = BEFORE_CANCEL_HOOKS
        .lock()
        .expect("cancel hooks poisoned")
        .get_mut(consult_id)
    {
        hook();
    }
}
