use super::*;
use crate::consult::seat_prompt::{
    fresh_session_registry_context, restore_fresh_session_form, SEAT_FRESH_SESSION_KEY,
};
use crate::seat_record::{seat_record_tool_declaration, SeatRecordTool};
use prefrontal_base::catalog_consumer::CATALOG_ROLES_UNAVAILABLE;
use prefrontal_base::structured_output::SEND_FIELD;

impl CampaignService {
    /// Validate the durable send against the current panelist choice and grants.
    /// Only the role-controlled surface is rebuilt; the member's evidence,
    /// route, result channel and other inputs belong to the prepared attempt.
    pub(super) async fn panelist_send_is_current(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
        attempt: &LlmAttemptRecord,
    ) -> Result<bool, ManagerOpError> {
        let mut context = repository_session::context(attempt);
        let journal = &context["brocaSend"];
        if journal["sendId"] == attempt.send_id
            && (!journal["receipt"].is_null() || journal["refusal"].is_null())
        {
            // The delivery path follows this journal instead of starting a new send.
            return Ok(true);
        }
        if consult_send_outcome_unknown(attempt) {
            return Ok(false);
        }
        let mut payload: Value = serde_json::from_str(&attempt.send_payload_json)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let route = frozen_attempt_route_key(attempt)
            .ok_or_else(|| ManagerOpError::corrupt("panelist attempt has no frozen model"))?;
        let (provider, model) = split_route_key(&route)?;
        let variant = payload["model"]["variant"].as_str();
        let submit_tool = payload[SEND_FIELD]["mode"] == "submit_tool";
        let placement = Self::consult_worker_placement(attempt);
        let material = ports
            .panelist_material(
                consult,
                &provider,
                &model,
                variant,
                submit_tool,
                &placement.harness,
            )
            .await;
        let now = ports.recovery_clock().now_ms();
        let material = match material {
            Ok(material) => material,
            Err(error) if error.code == CATALOG_ROLES_UNAVAILABLE => {
                self.defer_blocked_prepared_send(ports, attempt, error.code, error.message, now);
                ports.rearm_recovery(RecoveryRearmSite::ConsultRoutingWait);
                return Ok(false);
            }
            Err(error) => {
                let mut failure = json!({
                    "code": error.code,
                    "detail": error.message,
                    "panelist_recomposition_refused": true,
                });
                for key in ["tag", "role"] {
                    if let Some(value) = error.details.get(key) {
                        failure[key] = value.clone();
                    }
                }
                self.supersede_panelist_send(ports, attempt, None, &failure, now)?;
                return Ok(false);
            }
        };

        let mut tools = material.tools;
        if submit_tool {
            ensure_seat_record_tool(&mut tools, SeatRecordTool::Claim);
        }
        // A continued turn's system text and declarations live in its saved
        // fresh-session form. If they change, the new send must open a new session.
        let continued = payload.get(SEAT_FRESH_SESSION_KEY).is_some();
        let surface = if continued {
            &mut payload[SEAT_FRESH_SESSION_KEY]
        } else {
            &mut payload
        };
        surface["system"] = json!(material.role.fixed_prefix());
        surface["tools"] = json!(tools);
        let digest = payload_digest(&payload.to_string()).map_err(ManagerOpError::corrupt)?;
        let grants = if material.grants.is_empty() {
            Value::Null
        } else {
            json!(material.grants)
        };
        // A continuation keeps its session's grants. A fresh send prepared by an
        // older process may have the same declarations but no provider grants yet.
        let grants_key = repository_session::CATALOG_PANELIST_GRANTS;
        let spend_continuation = continued && context["spendWaitPredecessor"].is_string();
        if digest == attempt.payload_digest
            && (continued && !spend_continuation || grants == context[grants_key])
        {
            return Ok(ports
                .store()
                .get_llm_attempt_lean(&attempt.attempt_id)
                .map_err(ManagerOpError::store)?
                .is_some_and(|current| {
                    current.state == LlmAttemptState::Prepared
                        && current.sent_at.is_none()
                        && current.send_id == attempt.send_id
                        && current.payload_digest == digest
                }));
        }

        let attempt_id = next_replacement_attempt_id(&attempt.attempt_id);
        let session_id = format!("consult-{}", attempt_id.replace(':', "-"));
        let send_id = format!("send-{attempt_id}");
        payload["send_id"] = json!(send_id);
        if let Some(object) = context.as_object_mut() {
            object.remove("brocaSend");
            if grants.is_null() {
                object.remove(grants_key);
            } else {
                object.insert(grants_key.into(), grants);
            }
        }
        let mut context = Some(context.to_string());
        if restore_fresh_session_form(&mut payload) {
            context = fresh_session_registry_context(context, "panelist_material_changed");
            if spend_continuation {
                // The old session already saw these items. Its replacement needs a
                // copy in the prompt so it knows which findings not to record again.
                context = super::attempts::carry_block::append(
                    ports.store(),
                    &mut payload,
                    attempt,
                    context,
                )?;
            }
        }
        let send_payload_json = payload.to_string();
        let registry_context_json = repository_session::mark_new(
            consult.kind,
            attempt.phase,
            &attempt.subject_key,
            &payload,
            context,
        )?;
        let replacement = PrepareLlmAttemptInput {
            attempt_id,
            consult_id: attempt.consult_id.clone(),
            phase: attempt.phase,
            round: attempt.round,
            subject_key: attempt.subject_key.clone(),
            attempt_n: attempt.attempt_n,
            input_evidence_watermark: attempt.input_evidence_watermark,
            payload_digest: payload_digest(&send_payload_json).map_err(ManagerOpError::corrupt)?,
            send_payload_json,
            registry_context_json,
            session_id,
            send_id,
            next_action_at: now,
        };
        self.supersede_panelist_send(
            ports,
            attempt,
            Some(&replacement),
            &json!({"code": "panelist_material_changed"}),
            now,
        )?;
        Ok(false)
    }

    fn supersede_panelist_send(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        replacement: Option<&PrepareLlmAttemptInput>,
        reason: &Value,
        now: i64,
    ) -> Result<(), ManagerOpError> {
        if let FenceOutcome::Applied(()) = ports
            .store()
            .supersede_unsent_panelist_attempt(attempt, replacement, &reason.to_string(), now)
            .map_err(ManagerOpError::store)?
        {
            self.kick_consult(ports, attempt.consult_id.clone());
        }
        Ok(())
    }
}

pub(super) fn ensure_seat_record_tool(tools: &mut Vec<Value>, tool: SeatRecordTool) {
    if !tools
        .iter()
        .any(|declaration| declaration["name"] == tool.tool_name())
    {
        tools.push(seat_record_tool_declaration(tool));
    }
}
