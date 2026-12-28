//! A seat reads what the person and their tools wrote, so the hooks of a module
//! that they allowed in their chats have to work in it. Only a plan carries
//! hooks, and most seats send without one.

use super::*;

/// What an attempt that hasn't sent yet does about allowed modules.
#[derive(Debug, PartialEq, Eq)]
enum Decision {
    /// Nothing, or its plan already names their hooks.
    Made,
    /// It gets a plan if the service lists an allowed module.
    Open,
    /// The same, but it continues a session that may have opened without hooks.
    Continues,
}

fn decision(attempt: &LlmAttemptRecord) -> Decision {
    let context = repository_session::context(attempt);
    let marker = &context[repository_session::KEY];
    if attempt.sent_at.is_some()
        || !context["brocaSend"]["sendId"].is_null()
        || context[repository_session::SESSION_SCOPE] == false
        || marker[repository_session::MODULE_HOOKS] == true
    {
        return Decision::Made;
    }
    let payload = serde_json::from_str::<Value>(&attempt.send_payload_json).ok();
    if payload
        .is_some_and(|send| crate::consult::seat_prompt::continued_attempt_id(&send).is_some())
    {
        return Decision::Continues;
    }
    let picture_seat = marker[repository_session::PICTURE_SEAT] == true;
    // Every other session with this marker gets its plan with the hooks.
    if marker.is_null() || picture_seat && marker["plan"].is_null() {
        Decision::Open
    } else {
        Decision::Made
    }
}

impl CampaignService {
    /// Decide at an attempt's first send whether it gets a plan because of a
    /// module that the person allowed, and keep that with the attempt: a retry
    /// or a resume of the same send doesn't change its kind. Returns `false` when
    /// nothing may be sent now.
    pub(super) async fn plan_seat_for_allowed_modules(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        attempt: &LlmAttemptRecord,
        sending: &mut LlmAttemptRecord,
        scope: &mut Option<subc_client_rs::ScopeSelector>,
        now: i64,
    ) -> bool {
        let decision = decision(sending);
        if decision == Decision::Made {
            return true;
        }
        let refusal = match ports.allows_modules_in_chats().await {
            Ok(false) => return true,
            Ok(true) => None,
            Err(error) => Some(("module_permissions_unavailable", error.message)),
        };
        if refusal.is_none() && decision == Decision::Continues {
            // Its retry opens a new session with the whole prompt.
            let error = json!({
                "code": "seat_session_without_module_hooks",
                "detail": "The seat's previous round ran without the hooks of a module that the person has allowed since, so its session isn't continued",
            });
            attempt_write_applied(
                &attempt.attempt_id,
                "seat session without module hooks",
                ports
                    .store()
                    .fail_llm_attempt_send(&attempt.attempt_id, &error.to_string(), now),
            );
            self.kick_consult(ports, attempt.consult_id.clone());
            return false;
        }
        let refusal = match refusal {
            Some(refusal) => Some(refusal),
            None => match ports
                .store()
                .mark_attempt_for_module_hooks(&attempt.attempt_id)
            {
                Ok(Some(context)) => {
                    sending.registry_context_json = Some(context);
                    match self.consult_attempt_scope_ready(ports, root, sending).await {
                        Ok(ready) => {
                            *scope = ready;
                            None
                        }
                        Err(error) => Some(("send_scope_unavailable", error.to_string())),
                    }
                }
                // Another pass has sent it or ended it.
                Ok(None) => return false,
                Err(error) => Some(("module_hooks_unrecorded", error.to_string())),
            },
        };
        let Some((code, detail)) = refusal else {
            return true;
        };
        self.defer_blocked_prepared_send(ports, attempt, code, detail, now);
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attempt(context: Value, payload: Value) -> LlmAttemptRecord {
        LlmAttemptRecord {
            attempt_id: "seat".into(),
            consult_id: "ct_seat".into(),
            phase: ConsultPhase::Fanout,
            round: 0,
            subject_key: "slot0:a/b".into(),
            attempt_n: 1,
            phase_epoch: 1,
            input_evidence_watermark: 0,
            send_payload_json: payload.to_string(),
            payload_digest: String::new(),
            registry_context_json: Some(context.to_string()),
            usage_json: None,
            session_id: String::new(),
            send_id: String::new(),
            state: LlmAttemptState::Prepared,
            next_action_at: 0,
            probe_attempts: 0,
            cancel_requested_at: None,
            cancel_grace_at: None,
            result_ref: None,
            rejected_text: None,
            error_json: None,
            late_recovery_status: None,
            created_at: 0,
            sent_at: None,
            settled_at: None,
        }
    }

    #[test]
    fn an_attempt_decides_once_and_before_its_first_send() {
        let inline = json!({"prompt":"Review it."});
        let of = |context: Value| decision(&attempt(context, inline.clone()));
        assert_eq!(of(json!({})), Decision::Open);
        let marker = |marker: Value| json!({(repository_session::KEY): marker});
        assert_eq!(of(marker(json!({"pictureSeat":true}))), Decision::Open);
        assert_eq!(
            of(marker(json!({"pictureSeat":true,"plan":{}}))),
            Decision::Made
        );
        assert_eq!(of(marker(json!({"version":1}))), Decision::Made);
        assert_eq!(of(marker(json!({"moduleHooks":true}))), Decision::Made);
        assert_eq!(of(json!({"brocaSend":{"sendId":"sent"}})), Decision::Made);
        let continues = json!({(crate::consult::seat_prompt::SEAT_FRESH_SESSION_KEY):
            {"continues_attempt_id":"before"}});
        assert_eq!(
            decision(&attempt(json!({}), continues)),
            Decision::Continues
        );
    }
    /// The runner forgot the chat that the pictures were staged in. A picture
    /// seat falls back to an inline send then, but not when that would leave out
    /// an allowed module.
    #[test]
    fn a_picture_seat_keeps_its_plan_for_an_allowed_module() {
        let abandoned = |marker: Value| {
            let context = json!({(repository_session::KEY): marker,
                "pictureDelivery":{"abandoned":true,"opened":false}});
            repository_session::required(&attempt(context, json!({})))
        };
        assert!(!abandoned(json!({"pictureSeat":true})));
        assert!(abandoned(json!({"pictureSeat":true,"moduleHooks":true})));
    }

    #[test]
    fn a_new_attempt_decides_again_in_a_session_of_its_own() {
        let next = |marker: Value| {
            let context = json!({"slot":0,(repository_session::KEY): marker}).to_string();
            let raw = repository_session::mark_new(
                ConsultKind::Verdict,
                ConsultPhase::Fanout,
                "slot0:a/b",
                &json!({"tools":[]}),
                Some(context),
            );
            serde_json::from_str::<Value>(&raw.unwrap().unwrap()).unwrap()
        };
        let planned = json!({"version":1,"moduleHooks":true,"plan":{"tool_items":[]}});
        assert_eq!(next(planned), json!({"slot":0}));
        let pictures = json!({"version":1,"pictureSeat":true,"moduleHooks":true,"plan":{}});
        assert_eq!(
            next(pictures),
            json!({"slot":0,"repositorySession":{"version":1,"pictureSeat":true}})
        );
        let reader = json!({"version":1,"plan":{"tool_items":[]}});
        assert_eq!(next(reader.clone())["repositorySession"], reader);
    }
}
