use super::*;

impl ManagerRuntime {
    pub async fn dispatch_flow_sink(
        &self,
        principal: Option<&str>,
        method: &str,
        params: Value,
    ) -> Result<Value, crate::flow_sinks::SinkError> {
        self.dispatch_flow_sink_scoped(principal, None, method, params)
            .await
    }

    pub async fn dispatch_flow_sink_scoped(
        &self,
        principal: Option<&str>,
        scope: Option<&subc_protocol::scope::ScopeStamp>,
        method: &str,
        params: Value,
    ) -> Result<Value, crate::flow_sinks::SinkError> {
        let reports_check_in = method == crate::flow_sinks::BOARD_REPORTS_CHECK_IN_OP;
        if reports_check_in {
            crate::flow_sinks::reports_check_in::require_scope(principal, scope)?;
        }
        let is_flow_scope = scope.is_some_and(|scope| {
            scope
                .attributes
                .flow_id
                .as_deref()
                .is_some_and(|flow| !flow.is_empty())
        });
        let is_scoped_sink = crate::flow_sinks::SCOPED_SINKS.contains(&method);
        if is_flow_scope && principal != Some(crate::flow_relay::BASAL_PRINCIPAL) {
            return Err(crate::flow_sinks::SinkError {
                code: crate::flow_scope_gate::REFUSED,
                message: crate::flow_scope_gate::message(method),
                detail: Some(crate::flow_scope_gate::refusal(method)["detail"].clone()),
            });
        }
        let revocations = if is_scoped_sink && principal == Some(crate::flow_relay::BASAL_PRINCIPAL)
        {
            self.flows
                .require_basal_approvals()
                .await
                .map_err(|error| {
                    if reports_check_in {
                        crate::flow_sinks::reports_check_in::unavailable()
                    } else {
                        crate::flow_sinks::SinkError {
                            code: error.code,
                            message: error.message,
                            detail: None,
                        }
                    }
                })?;
            Some(Arc::clone(self.flows.revocations()))
        } else {
            None
        };
        let reply = crate::flow_sinks::dispatch_live_with_revocations(
            &self.store,
            &self.status_line_holder(),
            self.core_ctx.projects_consumer.load().as_ref(),
            principal,
            method,
            params,
            now_ms() as u64,
            revocations,
            scope,
        )
        .await?;
        if method == crate::flow_notice::SEND {
            if let Some(id) = reply["id"].as_i64() {
                self.after_user_notice_send(id, now_ms()).await;
            }
        }
        Ok(reply)
    }
}
