use super::*;

pub(super) const BOARD_MIN_INTERVAL: Duration = Duration::from_secs(2);
// A board read also checks where each agent lives, so the view changes when
// an agent moves to or from another computer.
pub(super) const BOARD_WATCH_INPUTS: &[&str] = &["board_owner_generation", "entorhinal_residence"];
const MAX_WATCHED_AGENTS: usize = prefrontal_core::rooms::BOARD_VERSIONS_MAX_SESSIONS;
const MAX_AGENT_ID_BYTES: usize = 256;
pub(super) const MAX_ENTRY_MESSAGE_BYTES: usize = 1024;

/// Truncate at a UTF-8 boundary, counting JSON quotes and escapes.
pub(super) fn truncate_message(message: &str) -> String {
    if encode(&json!(message)).len() <= MAX_ENTRY_MESSAGE_BYTES {
        return message.to_string();
    }
    let mut kept = String::new();
    // Two bytes for the quotes.
    let mut size = 2;
    let mut buffer = [0u8; 4];
    for character in message.chars() {
        let escaped = encode(&json!(&*character.encode_utf8(&mut buffer))).len() - 2;
        if size + escaped > MAX_ENTRY_MESSAGE_BYTES {
            break;
        }
        size += escaped;
        kept.push(character);
    }
    kept
}

fn board_error_entry(agent_id: &str, code: &str, message: &str) -> Value {
    json!({
        "agentId": agent_id,
        "error": {"code": code, "message": truncate_message(message)},
    })
}

fn board_unknown_entry(agent_id: &str) -> Value {
    board_error_entry(
        agent_id,
        "agent_board_unknown",
        &format!("no board is listed for agent '{agent_id}'"),
    )
}

/// Watch updates track changes to the board version or error code, not the error message.
fn board_entry_key(entry: &Value) -> Value {
    match entry.get("error") {
        Some(error) => json!(["error", error.get("code")]),
        None => json!([entry.get("version")]),
    }
}

/// The requested agentIds, deduplicated in order, or the refusal a subscribe
/// with them ends with.
fn requested_agents(value: Option<&Value>) -> Result<Option<Vec<String>>, HandlerOutcome> {
    let Some(value) = value else {
        return Ok(None);
    };
    let invalid = || {
        error_end(
            "invalid_request",
            format!(
                "agentIds must be an array of at most {MAX_WATCHED_AGENTS} nonempty strings of at most {MAX_AGENT_ID_BYTES} bytes"
            ),
        )
    };
    let ids = value.as_array().ok_or_else(invalid)?;
    if ids.len() > MAX_WATCHED_AGENTS {
        return Err(invalid());
    }
    let mut agents: Vec<String> = Vec::with_capacity(ids.len());
    for id in ids {
        let id = id
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= MAX_AGENT_ID_BYTES)
            .ok_or_else(invalid)?;
        if !agents.iter().any(|agent| agent == id) {
            agents.push(id.to_string());
        }
    }
    Ok(Some(agents))
}

impl Watch {
    async fn board_generations(
        &self,
        requested: Option<&[String]>,
    ) -> Result<Vec<(String, Option<String>)>, ReadFailure> {
        let store = Arc::clone(&self.state.store);
        let requested = requested.map(<[String]>::to_vec);
        blocking(move || store.board_agent_watch_generations(requested.as_deref()))
            .await
            .ok_or_else(ReadFailure::worker_failed)?
            .map_err(|error| ReadFailure::Transient(error_end("store_error", error.message)))
    }

    /// Evaluate only watched agents whose generation moved since the last successful read.
    async fn board_entries(
        &self,
        agents: Vec<String>,
    ) -> Result<Vec<(String, Value)>, ReadFailure> {
        if injected_failure() {
            return Err(ReadFailure::Transient(error_end(
                "storage_error",
                "injected evaluation failure",
            )));
        }
        let mut params = self.read_params.clone();
        if !params.is_object() {
            params = json!({});
        }
        params["agentIds"] = json!(agents);
        crate::stamp_session_state_caller(
            &self.state,
            &self.module_id,
            self.route.as_ref(),
            "board.versions",
            &mut params,
        )
        .map_err(|error| ReadFailure::Refusal(error_end(&error.code, error.message)))?;
        let store = Arc::clone(&self.state.store);
        let reply = blocking(move || crate::dispatch::board::agent_versions(&params, &store))
            .await
            .ok_or_else(ReadFailure::worker_failed)?
            .map_err(|error| ReadFailure::Transient(error_end(error.code, error.message)))?;
        let boards = reply["boards"]
            .as_array()
            .expect("board.versions returns boards");
        Ok(agents
            .into_iter()
            .zip(boards.iter().cloned().map(|mut entry| {
                if let Some(message) = entry["error"]["message"].as_str() {
                    entry["error"]["message"] = json!(truncate_message(message));
                }
                entry
            }))
            .collect())
    }
}

pub(super) async fn run_board_versions(w: Watch) -> HandlerOutcome {
    let requested = match requested_agents(w.watch_params.get("agentIds")) {
        Ok(requested) => requested,
        Err(refusal) => return refusal,
    };
    if requested.is_none() && !w.operator() {
        return error_end(
            "observer_carrier_required",
            "watching every board requires the daemon-attested operator carrier; name the agents in agentIds",
        );
    }
    let store = Arc::clone(&w.state.store);
    let tables =
        w.op.input_tables()
            .expect("board versions read store tables");
    let mut feed = FeedWake::new(&store, &tables);
    let notify = Arc::clone(&feed.notify);
    let scope = w.scope(json!(requested));
    let mut baseline: Option<BTreeMap<String, Value>> = None;
    let mut generations = BTreeMap::new();
    let mut last_evaluation: Option<Instant> = None;
    let mut retry_at: Option<Instant> = None;
    loop {
        if let Some(last) = last_evaluation {
            // Dirty inputs wait only for the minimum time between reads.
            let mut feed_due = None;
            loop {
                feed.absorb();
                if feed.dirty() {
                    feed_due.get_or_insert_with(Instant::now);
                }
                let Some(due) = due_at(last + BOARD_MIN_INTERVAL, &[feed_due, retry_at]) else {
                    tokio::select! {
                        biased;
                        _ = w.stopped() => return HandlerOutcome::Streamed,
                        _ = notify.notified() => continue,
                    }
                };
                tokio::select! {
                    biased;
                    _ = w.stopped() => return HandlerOutcome::Streamed,
                    _ = tokio::time::sleep_until(due) => break,
                    _ = notify.notified() => {}
                }
            }
        }
        feed.take_tables();
        last_evaluation = Some(Instant::now());
        retry_at = None;
        let seq = store.change_feed().current_seq();
        let evaluation = async {
            let current = w.board_generations(requested.as_deref()).await?;
            if current.len() > MAX_WATCHED_AGENTS {
                return Err(ReadFailure::Refusal(error_end(
                    "invalid_request",
                    format!("more than {MAX_WATCHED_AGENTS} agents have boards; name the agents to watch in agentIds"),
                )));
            }
            let changed: Vec<String> = current.iter()
                .filter(|(agent, key)| generations.get(agent) != Some(key))
                .map(|(agent, _)| agent.clone())
                .collect();
            // Recheck that the caller can still read before sending the first
            // snapshot or any change, including a removed board.
            if baseline.is_none() || !changed.is_empty() || current.len() < generations.len() {
                w.readmit().map_err(ReadFailure::Refusal)?;
            }
            let entries = if baseline.is_none() || !changed.is_empty() {
                w.board_entries(changed).await?
            } else {
                Vec::new()
            };
            Ok((current.into_iter().collect::<BTreeMap<_, _>>(), entries))
        }.await;
        let (current, entries) = match evaluation {
            Ok(evaluation) => evaluation,
            Err(ReadFailure::Transient(outcome)) => {
                if baseline.is_none() {
                    return outcome;
                }
                retry_at = Some(Instant::now() + RETRY_AFTER);
                continue;
            }
            Err(ReadFailure::Refusal(outcome)) => return outcome,
        };
        let cursor = w.cursor(seq, &scope);
        let (notice, next) = match &baseline {
            None => {
                let boards: Vec<&Value> = entries.iter().map(|(_, entry)| entry).collect();
                (
                    Some(
                        json!({"kind": "changes", "cursor": cursor.value(), "full": true, "boards": boards}),
                    ),
                    entries.iter().cloned().collect::<BTreeMap<_, _>>(),
                )
            }
            Some(previous) => {
                let mut boards = Vec::new();
                let mut next = previous.clone();
                for (agent_id, entry) in &entries {
                    if previous.get(agent_id).map(board_entry_key) != Some(board_entry_key(entry)) {
                        boards.push(entry.clone());
                    }
                    next.insert(agent_id.clone(), entry.clone());
                }
                // When watching all boards, an agent that leaves the list gets one
                // agent_board_unknown entry and is dropped.
                for agent_id in previous.keys() {
                    if !current.contains_key(agent_id) {
                        next.remove(agent_id);
                        let unknown = board_unknown_entry(agent_id);
                        if previous.get(agent_id).map(board_entry_key)
                            != Some(board_entry_key(&unknown))
                        {
                            boards.push(unknown);
                        }
                    }
                }
                let notice = (!boards.is_empty()).then(
                    || json!({"kind": "changes", "cursor": cursor.value(), "boards": boards}),
                );
                (notice, next)
            }
        };
        generations = current;
        baseline = Some(next);
        if let Some(notice) = notice {
            let body = encode(&notice);
            if body.len() > NOTICE_BOUND {
                return error_end("reply_too_large", "the board hints exceed one notice");
            }
            if w.emit(body).await.is_err() {
                return HandlerOutcome::Streamed;
            }
        }
    }
}
