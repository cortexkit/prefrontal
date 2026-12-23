use super::*;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BoardRequest {
    agent_id: String,
    call_id: String,
}

fn refuse(code: &str) -> ErrorBody {
    let message = match code {
        "head_reader_board_principal_required" => {
            "Only the Colliculus module can read an agent's board during a call."
        }
        "head_reader_board_invalid_params" => {
            "head_reader.board takes agent_id and call_id; call_id is 1 to 128 printable ASCII characters with no spaces."
        }
        "head_reader_board_lease_required" => {
            "This agent has no active voice-front lease for Colliculus, so its board can't be read."
        }
        "head_reader_board_lease_expired" => {
            "The voice-front lease for this agent has expired. Renew it with head_reader.grant first."
        }
        "head_reader_board_call_mismatch" => {
            "This call_id is not the call that holds the agent's voice-front lease."
        }
        _ => "Prefrontal couldn't read this agent's board from its store. Try again.",
    };
    ErrorBody::new(code, message)
}

impl ManagerRuntime {
    /// The dispatcher supplies a daemon-attested module identity outside any
    /// head or worker scope.
    /// Request fields cannot select the principal whose lease authorizes a read.
    pub async fn head_reader_board(
        &self,
        params: Value,
        caller_module: Option<&str>,
    ) -> Result<Value, ErrorBody> {
        self.head_reader_board_using(params, caller_module, &crate::clock::now_ms)
            .await
    }

    pub(super) async fn head_reader_board_using(
        &self,
        params: Value,
        caller_module: Option<&str>,
        clock: &(dyn Fn() -> i64 + Sync),
    ) -> Result<Value, ErrorBody> {
        let [agent, _, call] = request_summary(&params);
        let result = self
            .head_reader_board_inner(params, caller_module, clock)
            .await;
        match &result {
            Ok(reply) => tracing::info!(
                agent_id = %agent,
                call_id = %call,
                lanes = reply["lanes"].as_array().map_or(0, Vec::len),
                "head reader board call answered"
            ),
            Err(error) => tracing::warn!(
                agent_id = %agent,
                call_id = %call,
                code = %error.code,
                "head reader board call refused"
            ),
        }
        result
    }

    async fn head_reader_board_inner(
        &self,
        params: Value,
        caller_module: Option<&str>,
        clock: &(dyn Fn() -> i64 + Sync),
    ) -> Result<Value, ErrorBody> {
        if caller_module != Some("colliculus") {
            return Err(refuse("head_reader_board_principal_required"));
        }
        let request: BoardRequest = serde_json::from_value(params)
            .map_err(|_| refuse("head_reader_board_invalid_params"))?;
        if request.agent_id.trim().is_empty()
            || request.call_id.is_empty()
            || request.call_id.len() > 128
            || !request
                .call_id
                .bytes()
                .all(|byte| (b'!'..=b'~').contains(&byte))
        {
            return Err(refuse("head_reader_board_invalid_params"));
        }

        // Admission is checked under the same lock as lease replacement and end,
        // so a lease can't be swapped between these checks. The read itself
        // doesn't need it, and holding it would stall head plan refreshes.
        let guard = crate::runner_head_refresh::head_lock(&request.agent_id).await;
        let now = clock();
        let lease = self
            .store
            .head_reader_open()
            .map_err(|_| refuse("head_reader_board_store"))?
            .into_iter()
            .find(|lease| {
                lease.agent_id == request.agent_id
                    && lease.purpose == Purpose::VoiceFront
                    && lease.reader_module == "colliculus"
            })
            .ok_or_else(|| refuse("head_reader_board_lease_required"))?;
        if lease.expires_at <= now {
            return Err(refuse("head_reader_board_lease_expired"));
        }
        if lease.call_id.as_deref() != Some(request.call_id.as_str()) {
            return Err(refuse("head_reader_board_call_mismatch"));
        }
        if !self
            .store
            .head_reader_active_leases(&request.agent_id, now)
            .map_err(|_| refuse("head_reader_board_store"))?
            .iter()
            .any(|active| active.lease_id == lease.lease_id)
        {
            return Err(refuse("head_reader_board_lease_required"));
        }
        drop(guard);

        let store = self.store.clone();
        let agent_id = request.agent_id;
        tokio::task::spawn_blocking(move || {
            let store_error = |_| refuse("head_reader_board_store");
            let (seq, state) = store
                .board_agent_state_with_change_seq(&agent_id, now)
                .map_err(store_error)?;
            compact_board(&agent_id, seq, state.lane_blocks)
        })
        .await
        .map_err(|_| refuse("head_reader_board_store"))?
    }
}

fn compact_board(
    agent_id: &str,
    board_seq: i64,
    lane_blocks: Vec<prefrontal_core::rooms::BoardLaneElement>,
) -> Result<Value, ErrorBody> {
    use prefrontal_core::rooms::{BoardLaneElement, BoardLaneItemState};
    let mut lanes = Vec::new();
    for element in lane_blocks {
        let BoardLaneElement::Lane(lane) = element else {
            continue;
        };
        let mut items = Vec::new();
        let mut done = 0;
        for item in lane.items {
            if item.state == BoardLaneItemState::Done {
                done += 1;
                continue;
            }
            let mut compact = json!({"text":item.text,"state":item.state});
            if item.state == BoardLaneItemState::Blocked {
                if let Some(wait) = &item.wait {
                    // Use the board renderer's label order, never its raw ref.
                    let words = wait
                        .display_name
                        .as_deref()
                        .or(wait.sender.as_deref())
                        .unwrap_or(&wait.on);
                    compact["waiting_on"] = json!(words);
                }
            }
            if let Some(ms) = item.eta_ms {
                let eta = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ms)
                    .ok_or_else(|| refuse("head_reader_board_store"))?
                    .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true);
                compact["eta"] = json!(eta);
            }
            items.push(compact);
        }
        lanes.push(json!({"title":lane.title,"status":lane.status,"items":items,"done":done}));
    }
    Ok(json!({"agent_id":agent_id,"board_seq":board_seq,"lanes":lanes}))
}
