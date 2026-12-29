use super::*;

impl ManagerRuntime {
    pub async fn athena_consult_op(
        self: &Arc<Self>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        let lane_id = opt_str(&params, "lane");
        let caller_session = opt_str(&params, "callerSession");
        let caller_harness =
            opt_str(&params, "callerHarness").unwrap_or_else(|| "opencode".to_string());
        let result = self
            .campaign
            .athena_consult_op(self.owned_campaign_ports(), params)
            .await?;
        if let (Some(lane_id), Some(caller_session), Some(consult_id)) = (
            lane_id,
            caller_session,
            result
                .get("consultID")
                .or_else(|| result.get("consultId"))
                .and_then(Value::as_str),
        ) {
            self.store
                .attach_board_lane(
                    &RoomIdentity::new(caller_harness, caller_session),
                    &lane_id,
                    consult_id,
                    now_ms(),
                )
                .map_err(|error| ManagerOpError::store(error.to_string()))?;
        }
        Ok(result)
    }

    pub fn athena_list_consults_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        self.campaign.consult.list_query(self, params)
    }

    pub async fn athena_get_consult_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        let mut detail = self.campaign.consult.get_query(self, params)?;
        self.campaign
            .complete_spec_ruling_application_report_link(self.campaign_ports(), &mut detail)
            .await?;
        Ok(detail)
    }

    pub async fn athena_cancel_op(
        self: &Arc<Self>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.campaign
            .athena_cancel_op(self.owned_campaign_ports(), params)
            .await
    }

    pub async fn athena_pause_op(self: &Arc<Self>, params: Value) -> Result<Value, ManagerOpError> {
        self.campaign
            .pause_consult_op(self.owned_campaign_ports(), params)
            .await
    }

    pub async fn athena_resume_op(
        self: &Arc<Self>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.campaign
            .resume_consult_op(self.owned_campaign_ports(), params)
            .await
    }

    pub async fn retry_queued_launch_op(
        self: &Arc<Self>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.work
            .retry_queued_launch(self.owned_work_ports(), params)
            .await
    }

    pub async fn pause_worker_op(self: &Arc<Self>, params: Value) -> Result<Value, ManagerOpError> {
        self.work.pause_worker_op(self.work_context(), params).await
    }

    pub async fn resume_worker_op(
        self: &Arc<Self>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.work
            .resume_worker_op(self.owned_work_context(), params)
            .await
    }

    pub async fn prompt_request_op(
        self: &Arc<Self>,
        mut params: Value,
    ) -> Result<Value, ManagerOpError> {
        // Only core-authored permission notices can bypass validation of the
        // brief's references. Don't accept the bypass flag from a request.
        if let Some(object) = params.as_object_mut() {
            object.remove("permissionNotice");
        }
        heap_future(|| self.prompt_op(params)).await
    }

    pub async fn work_render_show_op(
        self: &Arc<Self>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.work
            .task_lifecycle_work_render_show(self.owned_work_ports(), params)
            .await
    }

    pub fn work_render_scoped_list_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        crate::work_view_render::dispatch(crate::work_view_render::OP_RENDER_SCOPED_LIST, &params)
            .map_err(|error| ManagerOpError {
                code: error.code,
                message: error.message,
            })
    }

    pub fn work_render_value_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        crate::work_view_render::dispatch(crate::work_view_render::OP_RENDER_VALUE, &params)
            .map_err(|error| ManagerOpError {
                code: error.code,
                message: error.message,
            })
    }

    pub async fn work_list_scoped_op(
        self: &Arc<Self>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        let runtime = Arc::clone(self);
        tokio::task::spawn_blocking(move || runtime.work_surface_op("work.list_scoped", params))
            .await
            .map_err(|error| ManagerOpError::store(error.to_string()))?
    }

    pub async fn work_show_composite_op(
        self: &Arc<Self>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.work
            .task_lifecycle_show_composite(self.owned_work_ports(), params)
            .await
    }

    pub fn work_resolve_alias_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        self.work_surface_op("work.resolve_alias", params)
    }

    pub fn work_unblock_op(self: &Arc<Self>, params: Value) -> Result<Value, ManagerOpError> {
        self.campaign
            .work_unblock_op(self.owned_campaign_ports(), params)
    }

    pub async fn scope_describe_agent_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        crate::scope_owner::describe_agent::describe_agent(&self.store, params).await
    }

    pub async fn work_score_report_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        crate::work_score_report::build(Arc::clone(&self.store), params).await
    }

    pub fn peer_thread_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        crate::peer_thread::build(&self.store, params)
    }

    pub fn presence_delivery_get_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        crate::presence_delivery::build(&self.store, params)
    }

    pub fn runner_head_locate_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        self.runner_head_locate(params)
            .map_err(|error| ManagerOpError {
                code: match error.code.as_str() {
                    "invalid_params" => "invalid_params",
                    "no_head" => "no_head",
                    "not_on_runner" => "not_on_runner",
                    _ => "runner_head_store",
                },
                message: error.message,
            })
    }
}
