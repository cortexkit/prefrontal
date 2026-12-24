use super::*;

impl LlmRunnerEffectExecutor {
    /// Build the inbox steer once so a resend repeats it byte for byte.
    /// It uses ordered `["steer", "idle_start"]` when advertised and `"steer"`
    /// otherwise. Building it never writes to the task's run state.
    pub fn inbox_worker_request(
        &self,
        task_id: &str,
        session: &str,
        send_id: &str,
        prompt: &str,
    ) -> Result<Value, String> {
        self.inbox_worker_request_for_delivery(
            task_id,
            session,
            send_id,
            prompt,
            SendDelivery::Steer,
        )
    }

    pub(crate) fn inbox_worker_request_for_delivery(
        &self,
        task_id: &str,
        session: &str,
        send_id: &str,
        prompt: &str,
        delivery: SendDelivery,
    ) -> Result<Value, String> {
        let task = self
            .store
            .get_task(task_id)
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("worker task {task_id} not found"))?;
        let item = self
            .store
            .work_item_for_execution(&task.background_task_id)
            .ok()
            .flatten();
        if let Some(reason) = mason_plan_wake_refusal(&task, item.as_deref()) {
            return Err(format!(
                "{}: {reason}",
                crate::fetch_plan::admission::PLAN_UNAVAILABLE
            ));
        }
        if task.session_id.as_deref() != Some(session) {
            return Err(format!(
                "worker task {task_id} is no longer bound to session {session}"
            ));
        }
        let mut state = parse_run_state(&task);
        let payload = json!({ "prompt": prompt });
        // A joining steer inherits the active run's settings. A steer built for
        // an idle worker still needs its model and routing for idle_start.
        let joining = delivery == SendDelivery::Steer && state.active_run_id.is_some();
        let mut request = if joining {
            prepare_task_worker_send(&task, session, send_id, payload, delivery, &mut state)
        } else {
            let title = worker_send_is_mason(&task, &payload, &state)
                .then(|| self.work_item_title_for_task(&task))
                .flatten();
            prepare_task_worker_send_with_title(
                &task,
                title.as_deref(),
                session,
                send_id,
                payload,
                SendDelivery::Queue,
                &mut state,
            )
        }
        .map_err(|error| error.to_string())?;
        if let Some(mode) = delivery.wire_value() {
            request["delivery"] = Value::from(mode);
        }
        ensure_session_conversation_key(session, &mut request)
            .map_err(|error| error.to_string())?;
        let description = self.consumer.cached_role_description();
        crate::cache_policy::project_continuation(&mut request, description.as_deref());
        // Account capability projection applies to new admissions, not to the
        // credential already frozen on the run we are joining.
        let frozen_auth = joining.then(|| request.get("auth").cloned()).flatten();
        LlmRunnerConsumer::project_send_capabilities(
            session,
            &mut request,
            description.as_deref().cloned(),
            false,
        )
        .map_err(|error| error.to_string())?;
        if let Some(auth) = frozen_auth {
            request["auth"] = auth;
        }
        send_policy::prepare_substrate_send_policy(
            &mut request,
            self.consumer.send_substrate(),
            description.as_deref(),
            false,
        )?;
        Ok(request)
    }
}
