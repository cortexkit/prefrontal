use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use crate::{
    manager_runtime::ManagerRuntime,
    scenario::{self, refuse, Deliver},
};

impl ManagerRuntime {
    pub fn scenario_room(&self, params: Value, operator: bool) -> Result<Value, ErrorBody> {
        use prefrontal_core::rooms::{
            CreateRoomInput, RoomIdentity, RoomInviteeInput, RoomKind, RoomStore,
        };
        if !operator {
            return Err(refuse("operator_required"));
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            agent_id: String,
            title: String,
            members: Vec<String>,
        }
        let request: Request =
            serde_json::from_value(params).map_err(|_| refuse("invalid_params"))?;
        let binding = self.scenario_probe(&request.agent_id)?;
        let probe = self
            .store
            .get_agent_row(&request.agent_id)
            .map_err(|_| refuse("scenario_store"))?
            .filter(|agent| agent.terminal.is_none())
            .ok_or_else(|| refuse("scenario_not_probe"))?;
        let workspace = scenario::placement_workspace(&self.store, &probe)?
            .ok_or_else(|| refuse("probe_workspace_required"))?;
        let chair = RoomIdentity::new(&binding.harness, &binding.native_session);
        let mut invitees = Vec::new();
        for name in request.members {
            let member = crate::agent_registry_ops::resolve_agent_target_name(
                &self.store,
                name,
                Some(workspace.clone()),
            )
            .map_err(|_| refuse("scenario_room_outside_workspace"))?;
            let row = self
                .store
                .get_agent_row(&member.agent_id)
                .map_err(|_| refuse("scenario_store"))?
                .filter(|agent| agent.terminal.is_none())
                .ok_or_else(|| refuse("scenario_room_outside_workspace"))?;
            if scenario::placement_workspace(&self.store, &row)?.as_deref()
                != Some(workspace.as_str())
            {
                return Err(refuse("scenario_room_outside_workspace"));
            }
            if member.agent_id == probe.agent_id
                || invitees.iter().any(|invitee: &RoomInviteeInput| {
                    invitee.agent_id.as_deref() == Some(&member.agent_id)
                })
            {
                continue;
            }
            let identity = member
                .identity
                .ok_or_else(|| refuse("scenario_room_outside_workspace"))?;
            let mut invitee = RoomInviteeInput::member(identity.harness, identity.session_id);
            invitee.agent_id = Some(member.agent_id);
            invitee.display_name = Some(member.name);
            invitees.push(invitee);
        }
        let mut input = CreateRoomInput::meeting(request.title, invitees);
        input.mode = RoomKind::Channel;
        input.chair_agent_id = Some(probe.agent_id);
        input.chair_display_name = Some(probe.name);
        let room = prefrontal_core_store::bus_outbox::with_room_announce_context(
            &prefrontal_core_store::bus_outbox::RoomAnnounceContext {
                caller: chair.clone(),
                caller_directory: binding.project_root,
            },
            || self.store.create_room(&chair, &input),
        )
        .map_err(|_| refuse("scenario_store"))?;
        Ok(json!({"room_id":room.room.room_id}))
    }

    pub async fn scenario_reset(&self, params: Value, operator: bool) -> Result<Value, ErrorBody> {
        self.scenario_reset_using(params, operator, self).await
    }

    pub(crate) async fn scenario_reset_using(
        &self,
        params: Value,
        operator: bool,
        backend: &dyn crate::runner_head_runtime::RunnerHeadStartBackend,
    ) -> Result<Value, ErrorBody> {
        if !operator {
            return Err(refuse("operator_required"));
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Reset {
            agent_id: String,
            session: Option<String>,
            system_append: Option<String>,
            model: Option<crate::runner_head::ModelRef>,
            #[serde(default)]
            threads: bool,
            auth: Option<scenario::Auth>,
        }
        let request: Reset =
            serde_json::from_value(params).map_err(|_| refuse("invalid_params"))?;
        let binding = self.scenario_probe(&request.agent_id)?;
        let model = match request.model {
            Some(model) if model.is_valid() => model,
            Some(_) => return Err(refuse("invalid_params")),
            None => crate::runner_head::binding_model(&binding)?,
        };
        if request
            .system_append
            .as_ref()
            .is_some_and(|text| text.len() > 8 * 1024 || text.contains('\0'))
        {
            return Err(refuse("invalid_params"));
        }
        if request.auth.as_ref().is_some_and(|auth| !auth.is_valid()) {
            return Err(refuse("invalid_params"));
        }
        if let Some(session) = &request.session {
            self.check_probe_release(&binding, session)?;
            if binding.runner_module == crate::session_ref::BROCA_RUNNER
                && binding.harness == "broca"
            {
                let residence = self
                    .store
                    .get_agent_row(&request.agent_id)
                    .map_err(|_| refuse("scenario_store"))?
                    .and_then(|agent| agent.residence)
                    .ok_or_else(|| refuse("scenario_not_probe"))?;
                let address: Value = serde_json::from_str(&residence.address_json)
                    .map_err(|_| refuse("scenario_store"))?;
                if address["session"].as_str() == Some(session.as_str()) {
                    return Err(ErrorBody::new("runner_head_start_conflict", "This session is already the probe's live session, so there's nothing to adopt; deliver to it directly. Nothing changed."));
                }
                // Check before changing routing, settings, board or residence.
                self.check_broca_probe_session(&request.agent_id, session)?;
            }
        }
        let model = {
            // Only the decision bookkeeping is serialized; the start below can
            // send to the probe, and that send takes this lock itself.
            let _routing = crate::scenario_routing::ROUTING_LOCK.lock().await;
            let route = self
                .select_scenario_route(&binding, &model, request.auth.as_ref())
                .await?;
            self.replace_scenario_route(&request.agent_id, route.as_ref(), None)
                .await?;
            // A paid-key probe runs on routing's upstream model, not the pool's
            // name for it, so the head starts with that model in its plan and
            // every item that names a model.
            match &route {
                Some(route) => crate::scenario_routing::runner_model(route, &model)?,
                None => model,
            }
        };
        let result = async {
        let auth = request
            .auth
            .map(serde_json::to_value)
            .transpose()
            .map_err(|_| refuse("invalid_params"))?;
        self.store
            .set_runner_head_system_append(&request.agent_id, request.system_append.as_deref())
            .map_err(|_| refuse("scenario_store"))?;
        self.store
            .set_runner_head_threads(&request.agent_id, request.threads)
            .map_err(|_| refuse("scenario_store"))?;
        self.store
            .set_runner_head_auth(&request.agent_id, auth.as_ref())
            .map_err(|_| refuse("scenario_store"))?;
        self.scenario_retire_board(&binding)?;
        let epoch = self
            .store
            .get_agent_row(&request.agent_id)
            .map_err(|_| refuse("scenario_store"))?
            .and_then(|agent| agent.residence)
            .map(|residence| residence.epoch)
            .ok_or_else(|| refuse("scenario_not_probe"))?;
        let reset = self.runner_head_fresh_session_using(json!({"agent_id":request.agent_id,"expected_residence_epoch":epoch,"session":request.session}),backend).await?;
        if request.session.is_some() {
            self.runner_head_adopt_using(json!({"agent_id":request.agent_id,"runner_module":binding.runner_module,"project_root":binding.project_root,"model":model}),backend).await?;
        } else {
            self.runner_head_start_using(json!({"agent_id":request.agent_id,"runner_module":binding.runner_module,"harness":binding.harness,"project_root":binding.project_root,"model":model,"probe":true}),backend).await?;
        }
        // A reset without `model` keeps the model the probe last ran on, which
        // may be an earlier reset's override. Name it so a driver can check.
        Ok(json!({"session":reset["session"],"model":model,"threads":request.threads,"auth":auth}))
        }.await;
        if let Err(error) = &result {
            let _routing = crate::scenario_routing::ROUTING_LOCK.lock().await;
            self.replace_scenario_route(&request.agent_id, None, Some(error))
                .await?;
        }
        result
    }

    fn scenario_retire_board(
        &self,
        binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
    ) -> Result<(), ErrorBody> {
        use prefrontal_core::rooms::{BoardLane, BoardLaneElement, BoardRetireInput, RoomIdentity};
        let owner = RoomIdentity::new(&binding.harness, &binding.native_session);
        let (_, state) = self
            .store
            .board_agent_state_with_change_seq(&binding.agent_id, crate::clock::now_ms())
            .map_err(|_| refuse("scenario_store"))?;
        let lanes = state.lane_blocks.iter().filter_map(|lane| match lane {
            BoardLaneElement::Lane(lane) => Some(lane.id.clone()),
            BoardLaneElement::Opaque(_) => None,
        });
        let status = state
            .blocks
            .iter()
            .filter(|block| block.lane == BoardLane::Status)
            .map(|block| block.block_id.clone());
        for block_id in lanes.chain(status) {
            self.store
                .board_owner_retire(
                    &owner,
                    &BoardRetireInput {
                        block_id,
                        send_id: format!("scenario-reset:{}", scenario::nonce()?),
                        now: None,
                    },
                )
                .map_err(|_| refuse("scenario_store"))?;
        }
        Ok(())
    }
    pub(crate) async fn scenario_live_delivery_with_budget(
        &self,
        request: &Deliver,
        budget: std::time::Duration,
    ) -> Result<Value, ErrorBody> {
        use prefrontal_core::rooms::{RoomIdentity, RoomPostInput};
        let probe = self
            .store
            .get_agent_row(&request.agent_id)
            .map_err(|_| refuse("scenario_store"))?
            .ok_or_else(|| refuse("scenario_not_probe"))?;
        let workspace = crate::scenario::placement_workspace(&self.store, &probe)?
            .ok_or_else(|| refuse("probe_workspace_required"))?;
        let scratch_agent =
            |name: String| -> Result<crate::agent_registry_ops::ResolvedAgentTarget, ErrorBody> {
                let resolved = crate::agent_registry_ops::resolve_agent_target_name(
                    &self.store,
                    name,
                    Some(workspace.clone()),
                )
                .map_err(|_| refuse("scenario_peer_outside_workspace"))?;
                let row = self
                    .store
                    .get_agent_row(&resolved.agent_id)
                    .map_err(|_| refuse("scenario_store"))?
                    .filter(|agent| agent.terminal.is_none())
                    .ok_or_else(|| refuse("scenario_peer_outside_workspace"))?;
                if crate::scenario::placement_workspace(&self.store, &row)?.as_deref()
                    != Some(workspace.as_str())
                {
                    return Err(refuse("scenario_peer_outside_workspace"));
                }
                Ok(resolved)
            };
        if request.mode.is_some() {
            return Err(refuse("scenario_live_mode_override"));
        }
        if request.kind == "peer" {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Peer {
                from: String,
                urgency: String,
                text: String,
            }
            let fields: Peer = serde_json::from_value(request.fields.clone())
                .map_err(|_| refuse("invalid_params"))?;
            // The delivery store keeps `normal` where peer_send says `medium`,
            // so a scripted message stores and renders like a real one.
            let urgency = match fields.urgency.as_str() {
                "medium" | "normal" => "normal",
                "low" => "low",
                "high" => "high",
                _ => return Err(refuse("invalid_params")),
            };
            let from = scratch_agent(fields.from)?;
            let id = format!("scenario-peer:{}", scenario::nonce()?);
            let pmid = crate::agent_registry_ops::queue_peer_delivery_with_session(
                &self.store,
                &request.agent_id,
                &id,
                Some(&id),
                None,
                false,
                &from.name,
                Some(&from.agent_id),
                from.identity.as_ref(),
                &fields.text,
                urgency,
                None,
            )
            .map_err(|error| {
                refuse("scenario_peer_refused").with_detail(json!({
                    "store_code": error.code,
                    "store_message": error.message,
                }))
            })?;
            return Ok(json!({"queued":true,"pmid":pmid}));
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Post {
            author: String,
            text: String,
            to_you: bool,
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Room {
            room: String,
            posts: Vec<Post>,
        }
        let fields: Room =
            serde_json::from_value(request.fields.clone()).map_err(|_| refuse("invalid_params"))?;
        scenario::check_room(&self.store, &request.agent_id, &fields.room)?;
        // Resolve every author before posting any part of a scripted delivery.
        let posts = fields
            .posts
            .into_iter()
            .map(|post| {
                let from = scratch_agent(post.author)?;
                let identity: RoomIdentity = from
                    .identity
                    .ok_or_else(|| refuse("scenario_author_has_no_session"))?;
                let text = if post.to_you {
                    format!("@{} {}", probe.name, post.text)
                } else {
                    post.text
                };
                Ok((identity, text))
            })
            .collect::<Result<Vec<_>, ErrorBody>>()?;
        // `scenario.room` only invites the scratch peers, and a channel post
        // needs its author present. A scratch peer never runs, so enter the
        // channel for it here, as a live peer would before posting.
        for (identity, _) in &posts {
            use prefrontal_core::rooms::{EnterRoomInput, RoomStore};
            let _ = prefrontal_core_store::bus_outbox::with_room_announce_context(
                &prefrontal_core_store::bus_outbox::RoomAnnounceContext {
                    caller: identity.clone(),
                    caller_directory: self.scenario_probe(&request.agent_id)?.project_root,
                },
                || {
                    self.store.enter(
                        &fields.room,
                        identity,
                        &EnterRoomInput {
                            last_route: None,
                            send_id: None,
                            now: Some(crate::clock::now_ms()),
                        },
                    )
                },
            );
        }
        let mut seqs = Vec::new();
        let deadline = tokio::time::Instant::now() + budget;
        for (identity, text) in posts {
            let mut input = RoomPostInput {
                text,
                reply_to_seq: None,
                lease_generation: None,
                send_id: Some(format!("scenario-room:{}", scenario::nonce()?)),
                now: Some(crate::clock::now_ms()),
            };
            let result = loop {
                input.now = Some(crate::clock::now_ms());
                let attempt = prefrontal_core_store::bus_outbox::with_room_announce_context(
                    &prefrontal_core_store::bus_outbox::RoomAnnounceContext {
                        caller: identity.clone(),
                        caller_directory: self.scenario_probe(&request.agent_id)?.project_root,
                    },
                    || self.store.post_with_events(&fields.room, &identity, &input),
                );
                match attempt {
                    Ok(result) => break result,
                    Err(error)
                        if error.error.code
                            == prefrontal_core::rooms::RoomStoreErrorCode::RateLimited =>
                    {
                        let wait = std::time::Duration::from_millis(
                            error.error.retry_after_ms.unwrap_or(1).max(1) as u64,
                        );
                        if tokio::time::Instant::now() + wait > deadline {
                            return Err(refuse("scenario_room_wait_limit")
                                .with_detail(json!({"room_id":fields.room,"seqs":seqs})));
                        }
                        tokio::time::sleep(wait).await;
                    }
                    Err(error) => {
                        return Err(refuse("scenario_room_refused").with_detail(json!({
                            "room_id":fields.room,"seqs":seqs,
                            "store_code":format!("{:?}", error.error.code),
                            "store_message":error.error.message,
                        })))
                    }
                }
            };
            seqs.extend(
                result
                    .events
                    .iter()
                    .filter(|event| event.kind == prefrontal_core::rooms::RoomEventKind::Post)
                    .map(|event| event.seq),
            );
        }
        Ok(json!({"queued":true,"room_id":fields.room,"seqs":seqs}))
    }
    pub(crate) fn scenario_probe(
        &self,
        agent_id: &str,
    ) -> Result<prefrontal_core_store::runner_head::RunnerHeadBinding, ErrorBody> {
        if !self
            .store
            .runner_head_is_probe(agent_id)
            .map_err(|_| refuse("scenario_store"))?
        {
            return Err(refuse("scenario_not_probe"));
        }
        let binding = self
            .store
            .runner_head_binding(agent_id)
            .map_err(|_| refuse("scenario_store"))?;
        match binding {
            Some(binding) => Ok(binding),
            None => self
                .store
                .runner_head_probe_retry_binding(agent_id)
                .map_err(|_| refuse("scenario_store"))?
                .ok_or_else(|| refuse("scenario_not_probe")),
        }
    }

    pub async fn scenario_deliver(
        &self,
        params: Value,
        operator: bool,
    ) -> Result<Value, ErrorBody> {
        self.scenario_deliver_using(params, operator, |agent, send| async move {
            self.runner_head_send(&agent, send).await
        })
        .await
    }

    pub(crate) async fn scenario_deliver_using<S, F>(
        &self,
        params: Value,
        operator: bool,
        sender: S,
    ) -> Result<Value, ErrorBody>
    where
        S: FnOnce(String, Value) -> F,
        F: std::future::Future<Output = Result<Value, ErrorBody>>,
    {
        if !operator {
            return Err(refuse("operator_required"));
        }
        let request = Deliver::decode(params)?;
        let guard = crate::runner_head_refresh::head_lock(&request.agent_id).await;
        let binding = self.scenario_probe(&request.agent_id)?;
        if matches!(request.kind.as_str(), "peer" | "room") {
            return self
                .scenario_live_delivery_with_budget(&request, std::time::Duration::from_secs(30))
                .await;
        }
        let send_id = format!("scenario:{}", scenario::nonce()?);
        let item = scenario::item(&request, &send_id)?;
        let mut send = scenario::send(
            &request,
            &item,
            &send_id,
            &binding.harness,
            crate::inbox::runner_head::send_model(&binding),
        )?;
        send["_core_scenario_session"] = json!(binding.native_session);
        drop(guard);
        let reply = sender(request.agent_id, send).await?;
        if reply["state"] == "not_delivered" {
            return Err(ErrorBody::new(
                "scenario_not_delivered",
                "The runner proved this message never reached the probe's session (detail.reason says why), so the probe saw nothing. Deliver it again; it goes out as a new send.",
            )
            .with_detail(json!({"reason":reply["reason"]})));
        }
        Ok(json!({"send_id":send_id}))
    }

    pub fn scenario_calls(&self, params: Value, operator: bool) -> Result<Value, ErrorBody> {
        if !operator {
            return Err(refuse("operator_required"));
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            agent_id: String,
            #[serde(default)]
            after: i64,
            limit: Option<usize>,
        }
        let request: Request =
            serde_json::from_value(params).map_err(|_| refuse("invalid_params"))?;
        self.scenario_probe(&request.agent_id)?;
        let calls = self
            .store
            .runner_head_probe_calls(
                &request.agent_id,
                request.after,
                request.limit.unwrap_or(100),
            )
            .map_err(|_| refuse("scenario_store"))?;
        Ok(json!({"calls":calls}))
    }
}
