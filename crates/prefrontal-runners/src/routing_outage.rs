use super::*;

const OUTAGE_SINCE: &str = "routing_outage_since_ms";

impl LazyRoutingCooldownRecorder {
    pub(super) fn outage_error(&self, method: &str, cause: &str) -> String {
        let outage = self.outage.mark_expected_back(
            "routing",
            crate::clock::now_ms(),
            crate::routing_wait::ROUTING_OUTAGE_LIMIT_MS,
        );
        v1_select_refusal_error(&Refusal::with(
            RefusalCode::RoutingUnavailable,
            "Prefrontal can't reach routing, which is probably restarting. Prefrontal keeps asking for up to 15 minutes before it gives up.",
            &json!({"operation": method, "error": cause, (OUTAGE_SINCE): outage.since}),
        ))
    }

    pub(super) fn observe_selection_call(
        &self,
        lease: &RoutingLease,
        method: &str,
        answer: Result<Vec<u8>, RoutingCallError>,
    ) -> Result<Vec<u8>, RoutingCallError> {
        let selects = matches!(method, ROUTE_SELECT_OP | ROUTE_SELECT_PANEL_OP);
        let describes = method == cortexkit_role_routing::ops::ROLE_DESCRIBE;
        if answer.as_ref().is_err_and(daemon_or_transport_outage) {
            lease.connection.client.discard(&lease.client);
            if selects || describes {
                let cause = answer.unwrap_err().to_string();
                return Err(RoutingCallError::Outage(self.outage_error(method, &cause)));
            }
        } else if selects || (describes && matches!(answer, Err(RoutingCallError::Module { .. }))) {
            // A new connection can describe itself while selection is still failing.
            // Only an answer to selection (including a refusal) ends that streak.
            self.outage.observe("routing", None);
        }
        answer
    }
}

fn daemon_or_transport_outage(error: &RoutingCallError) -> bool {
    match error {
        RoutingCallError::Transport(_) => true,
        RoutingCallError::Module { code, detail, .. } => {
            matches!(
                code.as_str(),
                "module_reloading"
                    | "module_warming"
                    | "module_restarting"
                    | "module_unavailable"
                    | "module_timeout"
                    | "target_unavailable"
            ) && detail.as_ref().and_then(|d| d["expected_back"].as_bool()) != Some(false)
        }
        RoutingCallError::Outage(_) => false,
    }
}

pub(crate) fn since(refusal: &Refusal) -> Option<i64> {
    if refusal.code != RefusalCode::RoutingUnavailable {
        return None;
    }
    refusal.detail.get(OUTAGE_SINCE)?.as_i64()
}
