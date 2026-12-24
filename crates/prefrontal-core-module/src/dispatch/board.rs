use super::*;
use prefrontal_core_store::fleet_waits::Admissions;
fn board_err(error: prefrontal_core::rooms::RoomStoreError) -> OpError {
    OpError {
        detail: None,
        code: error.code.as_str(),
        message: error.message,
        retry_after_ms: error.retry_after_ms,
    }
}

pub fn operations() -> Vec<ManagementOperation> {
    use ManagementOperationKind::{Mutate, Query};
    vec![
        op("board.post", Mutate),
        op("board.retire", Mutate),
        op("board.update", Mutate),
        op("board.detail", Query),
        op("board.ask", Mutate),
        op("board.state", Query),
        op("board.versions", Query),
        op("board.health", Query),
        op("board.ack", Mutate),
        op("board.register_primary", Mutate),
        op("board.question_leak", Mutate),
    ]
}

fn owner(params: &Value) -> Result<RoomIdentity, OpError> {
    let harness = params
        .get("harness")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .unwrap_or("opencode");
    // Accept both spellings of the owner session. board.* historically took
    // `session` while rooms.* takes `sessionId`, and a caller that works
    // against one family then gets a "missing string param" error from the
    // other: over a wire client that only reads a `result` member, that
    // error reads as a malformed reply rather than a bad param. Making a
    // caller memorize which family uses which key buys nothing, so accept either here.
    let session = params
        .get("session")
        .or_else(|| params.get("sessionId"))
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .ok_or_else(|| invalid("missing string param 'session'"))?;
    Ok(RoomIdentity::new(harness, session))
}

/// The board owner a request means. The apps name only the session, and a
/// head that moved to another harness keeps its session, so when the
/// request gives no harness, the board's own owner decides it. Before the
/// board exists, a unique live head residence supplies the harness.
fn owner_for(store: &SharedStore, params: &Value) -> Result<RoomIdentity, OpError> {
    let mut owner = owner(params)?;
    let named = params
        .get("harness")
        .and_then(Value::as_str)
        .is_some_and(|value| !value.is_empty());
    if !named {
        if let Some(harness) = store
            .board_owner_harness(&owner.session_id)
            .map_err(board_err)?
        {
            owner.harness = harness;
        }
    }
    Ok(owner)
}

fn reject_retired_chat_lane(params: &Value) -> Result<(), OpError> {
    if params.get("lane").and_then(Value::as_str) == Some("chat") {
        return Err(OpError {
            detail: None,
            code: RoomStoreErrorCode::ChatLaneRetired.as_str(),
            message: "the board chat lane is retired; use the typed transcript for conversation"
                .to_string(),
            retry_after_ms: None,
        });
    }
    Ok(())
}

fn render_module_reply(args: Value, reply: Value, now_ms: i64) -> Result<Value, OpError> {
    prefrontal_core_module::forwarding_provider::tool_display::note_board(&args, &reply);
    board_render::dispatch(
        board_render::OP_RENDER,
        &json!({ "args": args, "reply": reply, "now_ms": now_ms }),
    )
    .map_err(|error| OpError {
        detail: None,
        code: error.code,
        message: error.message,
        retry_after_ms: None,
    })
}

fn render_operation_params(params: &Value) -> Result<Value, OpError> {
    let mut operation_params = params.clone();
    let object = operation_params
        .as_object_mut()
        .ok_or_else(|| invalid("board.render params must be an object"))?;
    object.remove("args");
    object.remove("nowMs");
    Ok(operation_params)
}

pub fn render_dispatch(
    params: Value,
    store: &SharedStore,
    _route_project_root: Option<&Path>,
) -> Result<Value, OpError> {
    render_with_fleet_waits(params, store, None)
}

/// Block ids for `show` detail ops. A detail op without its own blockId reads
/// the lane the show names. A show that names several lanes doesn't say which
/// one is meant, so there the op needs its own.
fn detail_block_ids(
    args: &serde_json::Map<String, Value>,
    operations: &[Value],
) -> Result<Vec<Value>, OpError> {
    let shown_lane = match args.get("lane") {
        Some(Value::Array(lanes)) if lanes.len() == 1 => lanes[0].as_str(),
        lane => lane.and_then(Value::as_str),
    };
    let mut block_ids = Vec::with_capacity(operations.len());
    for (index, operation) in operations.iter().enumerate() {
        let operation = operation
            .as_object()
            .ok_or_else(|| invalid(format!("show op {index} must be detail")))?;
        if operation.get("op").and_then(Value::as_str) != Some("detail") {
            return Err(invalid(format!("show op {index} must be detail")));
        }
        let block_id = operation
            .get("blockId")
            .and_then(Value::as_str)
            .or(shown_lane)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                invalid(format!(
                    "show detail op {index} needs a blockId (a lane id such as ln_…), or the show's lane"
                ))
            })?;
        block_ids.push(Value::String(block_id.to_string()));
    }
    Ok(block_ids)
}

#[cfg(test)]
mod detail_block_id_tests {
    use serde_json::json;

    fn ids(args: serde_json::Value) -> Result<Vec<serde_json::Value>, String> {
        let args = args.as_object().unwrap().clone();
        let ops = args["ops"].as_array().unwrap().clone();
        super::detail_block_ids(&args, &ops).map_err(|error| format!("{error:?}"))
    }

    #[test]
    fn detail_without_block_id_reads_the_named_lane() {
        assert_eq!(
            ids(json!({"verb":"show","lane":"ln_a","ops":[{"op":"detail"}]})).unwrap(),
            vec![json!("ln_a")]
        );
        assert_eq!(
            ids(
                json!({"verb":"show","lane":"ln_a","ops":[{"op":"detail","blockId":"status.main"}]})
            )
            .unwrap(),
            vec![json!("status.main")]
        );
        assert_eq!(
            ids(json!({"verb":"show","lane":["ln_a"],"ops":[{"op":"detail"}]})).unwrap(),
            vec![json!("ln_a")]
        );
        for args in [
            json!({"verb":"show","ops":[{"op":"detail"}]}),
            json!({"verb":"show","lane":["ln_a","ln_b"],"ops":[{"op":"detail"}]}),
        ] {
            let refused = ids(args).unwrap_err();
            assert!(refused.contains("needs a blockId"), "{refused}");
        }
    }
}

pub(crate) fn render_with_fleet_waits(
    params: Value,
    store: &SharedStore,
    admissions: Option<&Admissions>,
) -> Result<Value, OpError> {
    let args = params
        .get("args")
        .and_then(Value::as_object)
        .cloned()
        .ok_or_else(|| invalid("board.render requires object args"))?;
    let now_ms = params
        .get("nowMs")
        .and_then(Value::as_i64)
        .ok_or_else(|| invalid("board.render requires integer nowMs"))?;
    match args.get("verb").and_then(Value::as_str) {
        Some("show") => {
            let detail_ops = args
                .get("ops")
                .and_then(Value::as_array)
                .filter(|ops| !ops.is_empty());
            if let Some(operations) = detail_ops {
                let block_ids = detail_block_ids(&args, operations)?;
                let mut operation_params = render_operation_params(&params)?;
                operation_params
                    .as_object_mut()
                    .expect("render params were checked as an object")
                    .insert("blockIds".to_string(), Value::Array(block_ids));
                let input: BoardDetailInput = decode(operation_params, "board.detail")?;
                let detail = to_value(
                    store
                        .board_agent_show_detail(&owner(&params)?, &input, now_ms)
                        .map_err(board_err)?,
                )?;
                return render_module_reply(
                    Value::Object(args),
                    json!({ "detail": detail }),
                    now_ms,
                );
            }

            let caller = owner(&params)?;
            let state = to_value(store.board_agent_show(&caller, now_ms).map_err(board_err)?);
            match state {
                Ok(mut state) => {
                    if let Ok(owner) = owner(&params) {
                        let mut paused = Vec::new();
                        for pause in store
                            .paused_tasks_for_parent(&owner.session_id)
                            .map_err(|error| store_err(error.to_string()))?
                        {
                            paused.push(
                                json!({"id":pause.background_task_id,"status":pause.annotation()}),
                            );
                        }
                        if !paused.is_empty() {
                            state["pausedWorkers"] = json!(paused);
                        }
                    }
                    render_module_reply(Value::Object(args), json!({ "state": state }), now_ms)
                }
                Err(error) => render_module_reply(
                    Value::Object(args),
                    json!({ "error": { "message": error.message } }),
                    now_ms,
                ),
            }
        }
        Some("update") => {
            let operations = args
                .get("ops")
                .and_then(Value::as_array)
                .filter(|ops| !ops.is_empty());
            let Some(operations) = operations else {
                return render_module_reply(Value::Object(args), json!({}), now_ms);
            };
            let mut operation_params = render_operation_params(&params)?;
            operation_params
                .as_object_mut()
                .expect("render params were checked as an object")
                .insert("ops".to_string(), Value::Array(operations.clone()));
            match update_with_fleet_waits(operation_params, store, true, admissions) {
                Ok(update) => {
                    render_module_reply(Value::Object(args), json!({ "update": update }), now_ms)
                }
                Err(error) if error.code == "board_wait_holder_unreachable" => Err(error),
                Err(error) => render_module_reply(
                    Value::Object(args),
                    json!({ "error": { "message": error.message } }),
                    now_ms,
                ),
            }
        }
        Some(other) => Err(invalid(format!(
            "board.render has unsupported verb '{other}'"
        ))),
        None => Err(invalid("board.render requires string verb")),
    }
}

pub fn dispatch(
    op_name: &str,
    params: Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
) -> Result<Value, OpError> {
    if matches!(op_name, "state" | "detail" | "health" | "versions" | "ack") {
        return match op_name {
            "state" => {
                let agent = string_param(&params, "agentId")?;
                let mut input: BoardStateInput = decode(params, "board.state")?;
                input.now = None;
                to_value(store.board_agent_state(&agent, &input).map_err(board_err)?)
            }
            "detail" => {
                let agent = string_param(&params, "agentId")?;
                let input = decode(params, "board.detail")?;
                to_value(
                    store
                        .board_agent_detail(&agent, &input)
                        .map_err(board_err)?,
                )
            }
            "health" => to_value(
                store
                    .board_agent_health(&string_param(&params, "agentId")?)
                    .map_err(board_err)?,
            ),
            "versions" => agent_versions(&params, store),
            "ack" => {
                let agent = string_param(&params, "agentId")?;
                let seq = params["seq"]
                    .as_i64()
                    .ok_or_else(|| invalid("board.ack requires integer seq"))?;
                let seen = store.board_agent_ack(&agent, seq).map_err(board_err)?;
                Ok(json!({"agentId": agent, "seenSeq": seen}))
            }
            _ => unreachable!(),
        };
    }
    if op_name == "update" {
        return update(params, store, false);
    }
    match op_name {
        "post" => {
            let owner = owner_for(store, &params)?;
            reject_retired_chat_lane(&params)?;
            let mut input: BoardPostInput = decode(params, "board.post")?;
            input.now = None;
            store.board_owner_post(&owner, &input).map_err(board_err)
        }
        "retire" => {
            let owner = owner_for(store, &params)?;
            let mut input: BoardRetireInput = decode(params, "board.retire")?;
            input.now = None;
            to_value(
                store
                    .board_owner_retire(&owner, &input)
                    .map_err(board_err)?,
            )
        }
        "ask" => {
            let owner = owner_for(store, &params)?;
            let send_id = string_param(&params, "sendId")?;
            let caller_directory = resolve_caller_directory(&params, route_project_root, store);
            let mut ask_params = params;
            let object = ask_params
                .as_object_mut()
                .ok_or_else(|| invalid("board.ask params must be an object"))?;
            object.insert("recipientKind".to_string(), json!("user"));
            object.insert(
                "askerSessionID".to_string(),
                json!(owner.session_id.clone()),
            );
            let input: RecordAskInput = decode(ask_params, "board.ask")?;
            let mut fingerprint_input = input.clone();
            fingerprint_input.silence_policy = None;
            let fingerprint = json!({
                "operation": "board.ask",
                "ask": to_value(fingerprint_input)?,
            })
            .to_string();
            let now = now_ms();
            super::ask::reject_collapsed_tool_call(&input)?;
            // Read inherited settings outside the board transaction. The level
            // lookup uses the same verified owner as the board write.
            let inherited = super::autonomy_source::resolve_autonomy_source(
                caller_directory.as_deref().map(Path::new),
            );
            let mut warning = None;
            let outcome = store
                .board_owner_ask_with_autonomy(
                    &owner,
                    &input,
                    &send_id,
                    &fingerprint,
                    now,
                    Some(|level| {
                        let source =
                            super::autonomy_source::resolve_filing_autonomy(level, || inherited);
                        let prepared =
                            super::ask::prepare_record_policy(input.clone(), now, source);
                        warning = prepared.warning;
                        prepared.input
                    }),
                )
                .map_err(board_err)?;
            let mut value = to_value(outcome)?;
            if let Some(warning) = warning {
                value["warning"] = Value::String(warning);
            }
            Ok(value)
        }
        "register_primary" => {
            let owner = owner_for(store, &params)?;
            let applied = store
                .register_board_owner(&owner, now_ms())
                .map_err(board_err)?;
            Ok(json!({ "ok": true, "applied": applied }))
        }
        "question_leak" => {
            let owner = owner_for(store, &params)?;
            let input: BoardQuestionLeakInput = decode(params, "board.question_leak")?;
            to_value(
                store
                    .board_owner_counters(
                        &owner,
                        &BoardEnforcementCountersInput {
                            turn_final_questions_without_ask: 1,
                            rung3_nudges: 0,
                            send_id: input.send_id,
                            now: None,
                        },
                    )
                    .map_err(board_err)?,
            )
        }
        other => Err(OpError {
            detail: None,
            code: "unknown_method",
            message: format!("unknown method 'board.{other}'"),
            retry_after_ms: None,
        }),
    }
}

/// Apply a board update batch. `agent_tool` is true only for the agent's own
/// `board` tool (reached through board.render); that path merges lane items by
/// id, guards omitted open items and trims old done items at the cap. The
/// board.update management op keeps the plain whole-list replace.
fn update(params: Value, store: &SharedStore, agent_tool: bool) -> Result<Value, OpError> {
    update_with_fleet_waits(params, store, agent_tool, None)
}

pub(crate) fn update_with_fleet_waits(
    params: Value,
    store: &SharedStore,
    agent_tool: bool,
    admissions: Option<&Admissions>,
) -> Result<Value, OpError> {
    if let Some(ops) = params.get("ops").and_then(Value::as_array) {
        prefrontal_core_store::check_board_update_counts(ops).map_err(board_err)?;
    }
    let owner = owner_for(store, &params)?;
    let mut input: BoardUpdateInput = decode(params, "board.update")?;
    input.now = None;
    let outcome = store
        .board_update_with_fleet_waits(&owner, &input, agent_tool, admissions)
        .map_err(board_err)?;
    // When every op in a nonempty result was refused, return a typed error
    // with the refusal reasons. Report the longest retry delay only if all
    // refusals have one. Partial and empty results keep the per-op shape.
    if !outcome.results.is_empty() && outcome.refused_count == outcome.results.len() {
        let messages = outcome
            .results
            .iter()
            .enumerate()
            .map(|(index, result)| {
                let message = result
                    .pointer("/refused/message")
                    .and_then(Value::as_str)
                    .unwrap_or("refused");
                format!("op {index} refused: {message}")
            })
            .collect::<Vec<_>>()
            .join("\n");
        let mut error = invalid(format!("no ops applied\n{messages}"));
        if outcome.results.iter().all(|result| {
            result.pointer("/refused/code").and_then(Value::as_str) == Some("lane_emptying_refused")
        }) {
            error.code = "lane_emptying_refused";
        }
        if outcome.results.iter().all(|result| {
            result.pointer("/refused/code").and_then(Value::as_str)
                == Some("board_wait_holder_unreachable")
        }) {
            error.code = "board_wait_holder_unreachable";
            error.message = "The computer that runs the item's owner couldn't be reached, so this wait can't be checked. Try again when that computer is online.".into();
        }
        if let Some(delay) = outcome.results.iter().try_fold(0, |max, result| {
            result
                .pointer("/refused/retryAfterMs")
                .and_then(Value::as_i64)
                .map(|ms| max.max(ms))
        }) {
            error.code = "rate_limited";
            error.retry_after_ms = Some(delay);
        }
        return Err(error);
    }
    to_value(outcome)
}

pub(crate) fn agent_versions(params: &Value, store: &SharedStore) -> Result<Value, OpError> {
    let agents = params
        .get("agentIds")
        .and_then(Value::as_array)
        .filter(|agents| agents.len() <= prefrontal_core::rooms::BOARD_VERSIONS_MAX_SESSIONS)
        .and_then(|agents| {
            agents
                .iter()
                .map(|value| value.as_str().filter(|s| !s.is_empty()))
                .collect::<Option<Vec<_>>>()
        })
        .ok_or_else(|| invalid("board.versions accepts at most 64 nonempty agentId strings"))?;
    let mut boards = vec![Value::Null; agents.len()];
    let mut readable = Vec::new();
    for (index, &agent) in agents.iter().enumerate() {
        if let Some(error) = params
            .get("boardVersionRefusals")
            .and_then(|errors| errors.get(index))
            .filter(|error| !error.is_null())
        {
            boards[index] = json!({"agentId": agent, "error": error});
        } else {
            readable.push((index, agent));
        }
    }
    let targets: Vec<_> = readable.iter().map(|(_, agent)| *agent).collect();
    let versions = store
        .board_agent_versions(&targets)
        .unwrap_or_else(|error| vec![Err(error); targets.len()]);
    for ((index, agent), version) in readable.into_iter().zip(versions) {
        boards[index] = match version.map_err(board_err) {
            Ok(version) => json!({"agentId": agent, "version": version}),
            Err(error) => {
                json!({"agentId": agent, "error": {"code": error.code, "message": error.message}})
            }
        };
    }
    Ok(json!({"boards": boards}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    use prefrontal_core_store::dev_descriptor;
    use std::sync::Arc;

    #[test]
    fn board_agent_read_wire_addresses_agents_and_preserves_index_refusals() {
        use prefrontal_core_store::{AlfonsoCoreStore, ScratchDir};
        let scratch = ScratchDir::new("board-agent-read-wire");
        let descriptor = dev_descriptor(
            "board-agent-read-wire",
            scratch.join("store.db").to_string_lossy(),
        );
        let store = Arc::new(AlfonsoCoreStore::open(&descriptor).unwrap());
        store
            .seed_board_boot_agent_for_tests("ag_head", "head", AgentRole::Head)
            .unwrap();
        store
            .seed_board_boot_agent_for_tests("ag_hired", "hired", AgentRole::Hiree)
            .unwrap();
        store
            .seed_board_boot_agent_for_tests("ag_assistant", "assistant", AgentRole::Assistant)
            .unwrap();
        let state = dispatch("state", json!({"agentId":"ag_head"}), &store, None).unwrap();
        assert_eq!(state["agentId"], "ag_head");
        assert_eq!(state["servedSeq"], 0);
        assert!(state["blocks"].as_array().unwrap().is_empty());
        assert!(state.get("roomId").is_none());
        assert!(state.get("sessionId").is_none());
        assert!(state.get("lanes").is_none());
        assert!(state["health"]["props"].get("cleanup").is_none());
        let health = dispatch("health", json!({"agentId":"ag_head"}), &store, None).unwrap();
        assert_eq!(
            health,
            json!({"agentId":"ag_head","headSeq":0,"humanSeenSeq":0,"openAsks":[]})
        );
        let version = &state["version"];
        assert_eq!(
            dispatch(
                "state",
                json!({"agentId":"ag_head","ifVersion":version}),
                &store,
                None
            )
            .unwrap(),
            json!({"agentId":"ag_head","unchanged":true,"version":version})
        );
        let detail = dispatch(
            "detail",
            json!({"agentId":"ag_head","blockIds":["absent"]}),
            &store,
            None,
        )
        .unwrap();
        assert_eq!(detail, json!({"blocks":[],"missing":["absent"]}));
        let hired = dispatch("state", json!({"agentId":"ag_hired"}), &store, None).unwrap();
        assert_eq!(hired["agentId"], "ag_hired");
        assert_eq!(hired["servedSeq"], 0);
        let refused = json!({"code":"session_scope_mismatch","message":"not this agent"});
        let batch = dispatch(
            "versions",
            json!({
                "agentIds":["ag_head","ag_assistant","ag_head","ag_missing","ag_hired"],
                "boardVersionRefusals":[null,null,refused,null,null],
            }),
            &store,
            None,
        )
        .unwrap();
        assert_eq!(
            batch["boards"][0],
            json!({"agentId":"ag_head","version":version})
        );
        assert_eq!(batch["boards"][1]["agentId"], "ag_assistant");
        assert_eq!(batch["boards"][1]["error"]["code"], "not_found");
        assert_eq!(
            batch["boards"][2],
            json!({"agentId":"ag_head","error":refused})
        );
        assert_eq!(batch["boards"][3]["agentId"], "ag_missing");
        assert_eq!(batch["boards"][3]["error"]["code"], "not_found");
        assert_eq!(
            batch["boards"][4],
            json!({"agentId":"ag_hired","version":hired["version"]})
        );
        for bad in [
            json!({"sessions":["head"]}),
            json!({"agentIds":[""]}),
            json!({"agentIds":vec!["ag_head";65]}),
        ] {
            assert_eq!(
                dispatch("versions", bad, &store, None).unwrap_err().code,
                "invalid_request"
            );
        }
        assert_eq!(
            dispatch("state", json!({"session":"head"}), &store, None)
                .unwrap_err()
                .code,
            "invalid_request"
        );
        assert_eq!(
            dispatch("state", json!({"agentId":"ag_assistant"}), &store, None)
                .unwrap_err()
                .code,
            "not_found"
        );
    }

    fn fresh_store() -> SharedStore {
        fresh_store_and_path().0
    }

    fn fresh_store_and_path() -> (SharedStore, std::path::PathBuf) {
        // Two tests starting in the same clock tick have collided on a
        // nanosecond-only key; the counter makes the key unique per call.
        static NEXT_STORE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let serial = NEXT_STORE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let key = format!("{}_{nanos}_{serial}", std::process::id());
        let path = prefrontal_test_support::scratch_root()
            .join(format!("alfonso_board_dispatch_{key}.sqlite"));
        // The storage lease is keyed on the descriptor's module id, so tests
        // in this module can only run in parallel when each holds its own id.
        let module_id = format!("prefrontal-core-board-dispatch-test-{key}");
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
                &module_id,
                path.to_string_lossy().to_string(),
            ))
            .unwrap(),
        );
        register_live_agent(&store, "ses_dispatch");
        (store, path)
    }

    fn params(value: Value) -> Value {
        let mut value = value;
        let object = value.as_object_mut().unwrap();
        object.insert("agentId".to_string(), json!("ses_dispatch"));
        object.insert("harness".to_string(), json!("opencode"));
        object.insert("session".to_string(), json!("ses_dispatch"));
        object.insert("callerIsPrimary".to_string(), json!(true));
        value
    }

    fn register_live_agent(store: &SharedStore, session: &str) {
        store
            .seed_board_boot_agent_for_tests(session, session, AgentRole::Head)
            .unwrap();
    }

    fn board_count(store: &SharedStore, agent: &str) -> i64 {
        store
            .with_board_write_for_test(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM board WHERE agent=?1",
                    [agent],
                    |row| row.get(0),
                )
            })
            .unwrap()
    }

    #[test]
    fn board_versions_matches_state_refuses_per_entry_and_caps_batches() {
        let store = fresh_store();
        let state = dispatch("state", params(json!({})), &store, None).unwrap();
        let builds = store.board_state_read_call_count();
        let unchanged = dispatch(
            "state",
            params(json!({"ifVersion":state["version"]})),
            &store,
            None,
        )
        .unwrap();
        assert_eq!(
            unchanged,
            json!({"agentId":"ses_dispatch","unchanged":true,"version":state["version"]})
        );
        assert_eq!(store.board_state_read_call_count(), builds);
        let missing = dispatch("state", json!({"agentId":"unreadable"}), &store, None).unwrap_err();
        let batch = dispatch(
            "versions",
            json!({"agentIds":["ses_dispatch","unreadable","ses_dispatch"]}),
            &store,
            None,
        )
        .unwrap();
        assert_eq!(
            batch,
            json!({"boards":[
                {"agentId":"ses_dispatch","version":state["version"]},
                {"agentId":"unreadable","error":{"code":missing.code,"message":missing.message}},
                {"agentId":"ses_dispatch","version":state["version"]}
            ]})
        );
        assert_eq!(store.board_state_read_call_count(), builds);
        assert_eq!(
            dispatch("versions", json!({"agentIds":[]}), &store, None).unwrap(),
            json!({"boards":[]})
        );
        let full = dispatch(
            "versions",
            json!({"agentIds":vec!["ses_dispatch";64]}),
            &store,
            None,
        )
        .unwrap();
        assert_eq!(full["boards"].as_array().unwrap().len(), 64);
        assert!(dispatch(
            "versions",
            json!({"agentIds":vec!["ses_dispatch";65]}),
            &store,
            None
        )
        .is_err());
        assert!(dispatch("versions", json!({"agentIds":[7]}), &store, None).is_err());
        assert!(super::super::manifest_operations()
            .iter()
            .any(|op| op.name == "board.versions"));
    }

    /// Registers `count` head sessions and gives each a board with one
    /// status block, then warms every board's cached version.
    fn seed_boards(store: &SharedStore, count: usize) -> Vec<String> {
        let sessions = (0..count)
            .map(|n| format!("ses_board_{n:02}"))
            .collect::<Vec<_>>();
        for session in &sessions {
            register_live_agent(store, session);
            store
                .board_owner_post(
                    &RoomIdentity::new("opencode", session),
                    &BoardPostInput {
                        lane: prefrontal_core::rooms::BoardWriteLane::Status,
                        block_type: Some("status".into()),
                        rev: None,
                        props: Some(json!({"text":"Working"})),
                        text: None,
                        block_id: Some("status.main".into()),
                        send_id: format!("seed-{session}"),
                        now: Some(1000),
                    },
                )
                .unwrap();
        }
        dispatch("versions", json!({ "agentIds": sessions }), store, None).unwrap();
        sessions
    }

    #[test]
    fn warm_board_reads_take_one_snapshot_and_never_the_writer() {
        use std::time::Instant;
        let store = fresh_store();
        let sessions = seed_boards(&store, 64);
        let versions = json!({ "agentIds": sessions });
        let first = dispatch("versions", versions.clone(), &store, None).unwrap();
        let version = first["boards"][0]["version"].clone();
        let builds = store.board_state_read_call_count();
        let reads_before = store.connection_access_call_count();
        let writes_before = store.writer_access_call_count();
        let median = |run: &dyn Fn()| {
            let mut samples = (0..11)
                .map(|_| {
                    let start = Instant::now();
                    run();
                    start.elapsed().as_secs_f64() * 1000.0
                })
                .collect::<Vec<_>>();
            samples.sort_by(f64::total_cmp);
            samples[5]
        };
        let versions_ms = median(&|| {
            assert_eq!(
                dispatch("versions", versions.clone(), &store, None).unwrap(),
                first
            );
        });
        let versions_reads = store.connection_access_call_count() - reads_before;
        let reads_before = store.connection_access_call_count();
        let state_ms = median(&|| {
            let reply = dispatch(
                "state",
                json!({"agentId": sessions[0], "ifVersion": version}),
                &store,
                None,
            )
            .unwrap();
            assert_eq!(reply["unchanged"], true);
        });
        let state_reads = store.connection_access_call_count() - reads_before;
        // Each closure above ran 11 times. Timings are printed for the
        // record only: wall-clock bounds fail on a loaded CI machine
        // without any change in the code path.
        eprintln!(
            "warm board.versions (64 boards) median {versions_ms:.3} ms, {versions_reads} store reads over 11 calls; warm board.state median {state_ms:.3} ms, {state_reads} store reads over 11 calls"
        );
        // Warm replies come from the cache: nothing was rebuilt.
        assert_eq!(store.board_state_read_call_count(), builds);
        // Warm reads never enter the writer.
        assert_eq!(store.writer_access_call_count(), writes_before);
        // Both reads open one snapshot, even when the batch has 64 boards.
        assert!(
            versions_reads <= 11,
            "warm board.versions took {versions_reads} store reads over 11 calls"
        );
        assert!(
            state_reads <= 11,
            "warm board.state took {state_reads} store reads over 11 calls"
        );
    }

    #[test]
    fn board_reads_do_not_wait_for_a_slow_writer() {
        use std::time::{Duration, Instant};
        let store = fresh_store();
        let sessions = seed_boards(&store, 8);
        let versions = json!({ "agentIds": sessions });
        let before = dispatch("versions", versions.clone(), &store, None).unwrap();
        let version = before["boards"][0]["version"].clone();
        // The writer holds the store's writer lock and an open SQLite write
        // transaction for 1.5 s. Its write puts new work on the first
        // board, so committing it must change that board's version.
        let writer_store = Arc::clone(&store);
        let owner = sessions[0].clone();
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            writer_store
                .with_board_write_for_test(|conn| {
                    conn.execute(
                        "INSERT INTO work_items(id,type,title,status,created_by,claimed_by,created_at,updated_at) VALUES('wi_slow_writer','task','Slow writer work','open',?1,?1,2000,2000)",
                        [&owner],
                    )?;
                    held_tx.send(()).unwrap();
                    std::thread::sleep(Duration::from_millis(1500));
                    Ok(())
                })
                .unwrap();
        });
        held_rx.recv().unwrap();
        let start = Instant::now();
        let during = dispatch("versions", versions.clone(), &store, None).unwrap();
        let versions_ms = start.elapsed().as_millis();
        let start = Instant::now();
        let state = dispatch(
            "state",
            json!({"agentId": sessions[0], "ifVersion": version}),
            &store,
            None,
        )
        .unwrap();
        let state_ms = start.elapsed().as_millis();
        let writer_finished = writer.is_finished();
        writer.join().unwrap();
        assert!(
            !writer_finished && versions_ms < 500,
            "board.versions waited {versions_ms} ms for the writer"
        );
        assert!(
            state_ms < 500,
            "board.state waited {state_ms} ms for the writer"
        );
        // Readers see the last committed snapshot, never the open write.
        assert_eq!(during, before);
        assert_eq!(state["unchanged"], true);
        // Once the write commits, its counter bump retires the cached
        // version: only the written board changes, and board.state no
        // longer answers "unchanged" to the old version.
        let after = dispatch("versions", versions, &store, None).unwrap();
        let (after_boards, before_boards) = (
            after["boards"].as_array().unwrap(),
            before["boards"].as_array().unwrap(),
        );
        assert_ne!(after_boards[0], before_boards[0]);
        assert_eq!(after_boards[1..], before_boards[1..]);
        let state = dispatch(
            "state",
            json!({"agentId": sessions[0], "ifVersion": version}),
            &store,
            None,
        )
        .unwrap();
        assert_eq!(state["version"], after["boards"][0]["version"]);
        assert!(state.get("unchanged").is_none());
    }

    #[test]
    fn concurrent_board_readers_share_one_rebuild() {
        let store = fresh_store();
        let sessions = seed_boards(&store, 2);
        // New work on the first board retires its cached render.
        store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "INSERT INTO work_items(id,type,title,status,created_by,claimed_by,created_at,updated_at) VALUES('wi_shared_rebuild','task','Shared rebuild','open',?1,?1,2000,2000)",
                    [&sessions[0]],
                )
            })
            .unwrap();
        // Hold each render open long enough that all readers arrive while
        // the first one is still rendering.
        store.set_board_build_delay_for_test(300);
        let builds = store.board_state_read_call_count();
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let readers = (0..8)
            .map(|n| {
                let store = Arc::clone(&store);
                let barrier = Arc::clone(&barrier);
                let session = sessions[0].clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    if n % 2 == 0 {
                        dispatch("state", json!({ "agentId": session }), &store, None).unwrap()
                            ["version"]
                            .clone()
                    } else {
                        dispatch("versions", json!({ "agentIds": [session] }), &store, None)
                            .unwrap()["boards"][0]["version"]
                            .clone()
                    }
                })
            })
            .collect::<Vec<_>>();
        let versions = readers
            .into_iter()
            .map(|reader| reader.join().unwrap())
            .collect::<Vec<_>>();
        store.set_board_build_delay_for_test(0);
        assert_eq!(
            store.board_state_read_call_count() - builds,
            1,
            "eight concurrent readers of one board must share one render"
        );
        assert!(versions[0].is_string());
        assert!(versions.iter().all(|version| version == &versions[0]));
    }

    /// Agent id and change counter of every board, in agent order.
    fn board_generations(conn: &rusqlite::Connection) -> Vec<(String, i64)> {
        conn.prepare("SELECT agent, generation FROM board_owner_generation ORDER BY agent")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    }

    fn boards_whose_counter_moved(
        before: &[(String, i64)],
        after: &[(String, i64)],
    ) -> Vec<String> {
        assert_eq!(before.len(), after.len());
        before
            .iter()
            .zip(after)
            .filter(|(before, after)| before != after)
            .map(|(_, after)| after.0.clone())
            .collect()
    }

    #[test]
    fn identity_write_to_one_agent_invalidates_only_its_own_board() {
        let (store, _path, sessions, conn) = board_fixture(6, 12, 12);
        let versions = json!({ "agentIds": sessions });
        let before = dispatch("versions", versions.clone(), &store, None).unwrap();
        for session in &sessions[..2] {
            let generations = board_generations(&conn);
            store
                .with_board_write_for_test(|conn| {
                    conn.execute(
                        "UPDATE agent_residence SET residence_epoch=residence_epoch+1 WHERE agent_id=?1",
                        [session],
                    )
                })
                .unwrap();
            assert_eq!(
                boards_whose_counter_moved(&generations, &board_generations(&conn)),
                vec![session.clone()],
                "residence write for one agent"
            );
        }
        // Only the two touched boards re-render; neither reply changed.
        let builds = store.board_state_read_call_count();
        assert_eq!(
            dispatch("versions", versions, &store, None).unwrap(),
            before
        );
        assert_eq!(store.board_state_read_call_count() - builds, 2);
    }

    #[test]
    fn board_write_commit_flushes_native_generations_without_a_rebuild() {
        let (store, _path, sessions, conn) = board_fixture(6, 12, 12);
        let versions = json!({ "agentIds": sessions });
        let before = dispatch("versions", versions.clone(), &store, None).unwrap();
        let dirty = || {
            conn.query_row(
                "SELECT count(*) FROM board_generation_dirty_owner",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
        };
        let previous = board_generations(&conn);
        // Retitling one work item invalidates its board in the same commit.
        store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE work_items SET title='Board write' WHERE id='wi_0000000000000000'",
                    [],
                )
            })
            .unwrap();
        assert_eq!(dirty(), 0);
        assert_eq!(
            boards_whose_counter_moved(&previous, &board_generations(&conn)),
            vec![sessions[0].clone()]
        );
        let after = dispatch("versions", versions.clone(), &store, None).unwrap();
        let (after, before) = (
            after["boards"].as_array().unwrap(),
            before["boards"].as_array().unwrap(),
        );
        assert_ne!(after[0], before[0]);
        assert_eq!(after[1..], before[1..]);
    }

    /// `boards` head boards with `work_items` and `peer_messages` spread
    /// over them, after the identity cutover.
    fn board_fixture(
        boards: usize,
        work_items: usize,
        peer_messages: usize,
    ) -> (
        SharedStore,
        std::path::PathBuf,
        Vec<String>,
        rusqlite::Connection,
    ) {
        use prefrontal_core_store::agent_identity_replica::{IdentityAgent, IdentitySnapshot};
        let (store, path) = fresh_store_and_path();
        let sessions = (0..boards)
            .map(|n| format!("board-bench-{n:02}"))
            .collect::<Vec<_>>();
        let mut agents = Vec::new();
        for session in &sessions {
            register_live_agent(&store, session);
            let id = store
                .find_live_agent_id_by_residence_session("opencode", session)
                .unwrap()
                .unwrap();
            let row = store.get_agent_row(&id).unwrap().unwrap();
            agents.push(IdentityAgent {
                agent_id: id,
                name: row.name,
                name_version: 1,
                name_normalization_version: 1,
                tag: row.tag,
                labels: vec![],
                role: AgentRole::Head,
                project_id: row.project_id,
                workspace_id: None,
                avatar: None,
                github_identity: None,
                status: "live".into(),
                merged_into: None,
                supervisor_agent_id: None,
                request_key: None,
                created_at_ms: 1,
                updated_at_ms: 1,
                terminal_at_ms: None,
                agent_generation: 1,
            });
        }
        store.with_board_write_for_test(|conn| {
            conn.execute_batch("CREATE TEMP TABLE bench_agents(n INTEGER PRIMARY KEY,agent_id TEXT,session TEXT)")?;
            for (n, session) in sessions.iter().enumerate() {
                conn.execute("INSERT INTO bench_agents VALUES(?1,?2,?2)", rusqlite::params![i64::try_from(n).unwrap(), session])?;
            }
            conn.execute_batch(&format!("WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n WHERE x<{work_items})
            INSERT INTO work_items(id,type,title,status,created_by,claimed_by,created_at,updated_at)
            SELECT printf('wi_%016x',x),'task','Seeded work','open',a.session,a.session,1000+x,1000+x FROM n JOIN bench_agents a ON a.n=x%{boards} WHERE x<{work_items};
            WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n WHERE x<{peer_messages})
            INSERT INTO peer_messages(id,from_name,to_name,body,created_at,sender_agent_id,recipient_agent_id)
            SELECT printf('pm_%016x',x),'Owner','Peer','Seeded peer message',1000+x,a.agent_id,b.agent_id
            FROM n JOIN bench_agents a ON a.n=x%{boards} JOIN bench_agents b ON b.n=(x+1)%{boards} WHERE x<{peer_messages};
            DROP TABLE bench_agents;") )
        }).unwrap();
        for session in &sessions {
            store
                .board_owner_post(
                    &RoomIdentity::new("opencode", session),
                    &BoardPostInput {
                        lane: prefrontal_core::rooms::BoardWriteLane::Status,
                        block_type: Some("status".into()),
                        rev: None,
                        props: Some(json!({"text":"Working"})),
                        text: None,
                        block_id: Some("status.main".into()),
                        send_id: "bench-status".into(),
                        now: Some(1000),
                    },
                )
                .unwrap();
        }
        // Run the production migration that replaces the agent table with
        // a view joining identity, session-address and runtime rows. Populate
        // its identity rows from the 37 seeded agents before measuring reads.
        let epoch = store.begin_agent_identity_sync("board benchmark").unwrap();
        store
            .replace_agent_identity_snapshot(
                &IdentitySnapshot {
                    incarnation: "0123456789abcdef".into(),
                    generation: 1,
                    agents,
                    claims: vec![],
                },
                epoch,
                2001,
            )
            .unwrap();
        store.activate_agent_identity_replica(2002).unwrap();
        let conn = rusqlite::Connection::open(&path).unwrap();
        assert_eq!(
            conn.query_row(
                "SELECT type FROM sqlite_schema WHERE name='agent'",
                [],
                |row| row.get::<_, String>(0)
            )
            .unwrap(),
            "view"
        );
        assert_eq!(
            conn.query_row("SELECT count(*) FROM work_items", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            work_items as i64
        );
        assert_eq!(
            conn.query_row("SELECT count(*) FROM peer_messages", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            peer_messages as i64
        );
        assert_eq!(conn.query_row("SELECT count(*) FROM sqlite_schema WHERE type='trigger' AND name LIKE 'board_version_%'",[],|row|row.get::<_,i64>(0)).unwrap(),0);
        (store, path, sessions, conn)
    }

    #[test]
    fn board_reads_heads_without_board_rows_as_empty_but_refuses_unknown_agents() {
        let store = fresh_store();
        for harness in ["opencode2", "claude-code", "pi", "broca"] {
            let session = format!("ses_empty_{harness}");
            let agent = format!("head-{harness}");
            store
                .register_inbox_test_head(&agent, harness, &session)
                .unwrap();
            let state = dispatch("state", json!({"agentId":agent}), &store, None).unwrap();
            assert_eq!(state["servedSeq"], 0);
            assert_eq!(state["blocks"], json!([]));
            let version = state["version"].as_str().unwrap();
            let versions = dispatch(
                "versions",
                json!({"agentIds":[agent,"unknown"]}),
                &store,
                None,
            )
            .unwrap();
            assert_eq!(versions["boards"][0]["version"], version);
            assert_eq!(versions["boards"][1]["error"]["code"], "not_found");
            assert_eq!(board_count(&store, &agent), 0);
        }
        assert_eq!(
            dispatch("state", json!({"agentId":"unknown"}), &store, None)
                .unwrap_err()
                .code,
            "not_found"
        );
    }

    #[test]
    fn board_versions_and_terminal_waits_have_native_wire_shape() {
        let store = fresh_store();
        let state = dispatch("state", params(json!({})), &store, None).unwrap();
        store
            .register_inbox_test_head("agent_vector_runner", "claude-code", "ses_runner")
            .unwrap();
        let runner_state = dispatch(
            "state",
            json!({"agentId":"agent_vector_runner"}),
            &store,
            None,
        )
        .unwrap();
        let unchanged = dispatch(
            "state",
            params(json!({"ifVersion":state["version"]})),
            &store,
            None,
        )
        .unwrap();
        let versions = dispatch(
            "versions",
            json!({"agentIds":["ses_dispatch","agent_vector_runner","unreadable"]}),
            &store,
            None,
        )
        .unwrap();

        const ROTTEN_TERMINAL_AT_MS: i64 = 1_700_000_000_000;
        const IDLE_AFTER_ROTTEN_TERMINAL_MS: i64 = ROTTEN_TERMINAL_AT_MS + 1;
        const NON_ROTTEN_TERMINAL_AT_MS: i64 = ROTTEN_TERMINAL_AT_MS + 2;
        let rotten_wait_store = fresh_store();
        let owner = RoomIdentity::new("opencode", "ses_dispatch");
        for (request_id, asked_at_ms) in [
            ("ask_vector_rotten", ROTTEN_TERMINAL_AT_MS - 1_000),
            ("ask_vector_not_rotten", ROTTEN_TERMINAL_AT_MS - 1_000),
        ] {
            let ask: RecordAskInput = serde_json::from_value(json!({
                "requestID": request_id,
                "recipientKind": "user",
                "askerSessionID": "ses_dispatch",
                "question": "Choose the next step?",
                "askedAt": asked_at_ms,
                "blocking": false
            }))
            .unwrap();
            rotten_wait_store.record(&ask).unwrap();
        }
        let written = rotten_wait_store.board_owner_update(&owner, &BoardUpdateInput {
            ops: vec![json!({"op":"lane","lane":{
                "title":"Terminal ref waits","status":"waiting","items":[
                    {"text":"Wait on a terminal ref after an idle transition","state":"blocked","wait":{"ref":"ask:ask_vector_rotten"}},
                    {"text":"Wait on a terminal ref before an idle transition","state":"blocked","wait":{"ref":"ask:ask_vector_not_rotten"}}
                ]
            }})],
            now: Some(ROTTEN_TERMINAL_AT_MS),
        }).unwrap();
        assert_eq!(written.refused_count, 0, "{written:?}");
        // Keep both waits terminal without rendering the asks as open blocks.
        rotten_wait_store.with_board_write_for_test(|conn| {
            for (request_id, terminal_at_ms) in [
                ("ask_vector_rotten", ROTTEN_TERMINAL_AT_MS),
                ("ask_vector_not_rotten", NON_ROTTEN_TERMINAL_AT_MS),
            ] {
                conn.execute(
                    "UPDATE ask_requests SET answer='yes', answered_at=?1, consumed_at=?3 WHERE request_id=?2",
                    rusqlite::params![terminal_at_ms, request_id, NON_ROTTEN_TERMINAL_AT_MS + 1],
                )?;
            }
            conn.execute(
                "INSERT INTO board_enforcement_state (session_id, last_observed_idle, last_idle_transition_ms) VALUES (?1, 1, ?2)",
                rusqlite::params![owner.session_id, IDLE_AFTER_ROTTEN_TERMINAL_MS],
            )?;
            Ok(())
        }).unwrap();
        let rotten_wait_state =
            dispatch("state", params(json!({})), &rotten_wait_store, None).unwrap();
        let wait_items = rotten_wait_state["laneBlocks"][0]["items"]
            .as_array()
            .unwrap();
        let rotten_wait = &wait_items[0]["wait"];
        assert_eq!(rotten_wait["ref_state"], "terminal");
        assert_eq!(rotten_wait["ref_terminal_at_ms"], ROTTEN_TERMINAL_AT_MS);
        assert_eq!(
            rotten_wait["last_idle_transition_ms"],
            IDLE_AFTER_ROTTEN_TERMINAL_MS
        );
        assert_eq!(rotten_wait["rotten"], true);
        let not_rotten_wait = &wait_items[1]["wait"];
        assert_eq!(not_rotten_wait["ref_state"], "terminal");
        assert_eq!(
            not_rotten_wait["ref_terminal_at_ms"],
            NON_ROTTEN_TERMINAL_AT_MS
        );
        assert_eq!(
            not_rotten_wait["last_idle_transition_ms"],
            IDLE_AFTER_ROTTEN_TERMINAL_MS
        );
        assert!(not_rotten_wait.get("rotten").is_none());

        for (reply, agent) in [
            (&state, "ses_dispatch"),
            (&runner_state, "agent_vector_runner"),
            (&rotten_wait_state, "ses_dispatch"),
        ] {
            assert_eq!(reply["agentId"], agent);
            assert!(reply["laneBlocks"].is_array());
        }
        assert_eq!(
            unchanged,
            json!({"agentId":"ses_dispatch","unchanged":true,"version":state["version"]})
        );
        assert_eq!(
            versions["boards"][0],
            json!({"agentId":"ses_dispatch","version":state["version"]})
        );
        assert_eq!(
            versions["boards"][1],
            json!({"agentId":"agent_vector_runner","version":runner_state["version"]})
        );
        assert_eq!(versions["boards"][2]["agentId"], "unreadable");
        assert_eq!(versions["boards"][2]["error"]["code"], "not_found");
    }

    #[test]
    fn board_render_is_served_by_the_board_dispatcher() {
        let store = fresh_store();
        let reply = super::super::dispatch(
            board_render::OP_RENDER,
            params(json!({
                "args": { "verb": "show" },
                "nowMs": 4_102_444_800_000_i64
            })),
            &store,
            None,
        )
        .unwrap();
        let rendered = reply["rendered_text"].as_str().unwrap();
        assert!(rendered.starts_with("LANES (0 live)\nSTATUS:"));
        assert!(rendered.ends_with("ASKS: 0 open   WORK: 0 running, 0 awaiting settle"));
    }

    #[test]
    fn board_wire_v3_own_item_chain_projects_native_waits() {
        let now = 1_700_000_000_000_i64;
        let _clock = prefrontal_core_store::InjectedClock::set(now);
        let store = fresh_store();
        store
            .register_inbox_test_head("agent_chain_peer", "opencode", "ses_chain_peer")
            .unwrap();
        store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE agent SET name='Gardener' WHERE agent_id='agent_chain_peer'",
                    [],
                )
            })
            .unwrap();
        let update = |id: Option<&Value>, items: Value| {
            let mut lane = json!({"title":"Sign-off","status":"Waiting","items":items});
            if let Some(id) = id {
                lane["id"] = id.clone();
            }
            let reply = dispatch(
                "update",
                params(json!({"ops":[{"op":"lane","lane":lane}]})),
                &store,
                None,
            )
            .unwrap();
            assert_eq!(reply["refused_count"], 0, "{reply}");
            reply["results"][0]["result"].clone()
        };
        let mut root = json!({"text":"Get Gardener sign-off","state":"blocked","wait":{"ref":"peer:agent_chain_peer"}});
        let first = update(None, json!([root]));
        let lane = &first["blockId"];
        root["id"] = first["items"][0]["id"].clone();
        let mut middle = json!({"text":"Finish auth integration","state":"blocked","wait":{"ref":format!("item:ses_dispatch/{}",root["id"].as_str().unwrap())}});
        let second = update(Some(lane), json!([root, middle]));
        middle["id"] = second["items"][1]["id"].clone();
        let source = json!({"text":"Ship auth","state":"blocked","wait":{"ref":format!("item:ses_dispatch/{}",middle["id"].as_str().unwrap())}});
        let third = update(Some(lane), json!([root, middle, source]));
        let reply = dispatch("state", params(json!({})), &store, None).unwrap();
        assert_eq!(reply["laneBlocks"][0]["id"], *lane);
        let source = &reply["laneBlocks"][0]["items"][2];
        assert_eq!(source["id"], third["items"][2]["id"]);
        assert_eq!(source["text"], "Ship auth");
        assert_eq!(source["wait"]["on"], "Gardener");
        assert_eq!(
            source["wait"]["via"],
            json!({"item_id":middle["id"],"text":"Finish auth integration"})
        );
        assert_eq!(source["eta_ms"], now + 6 * 60 * 60 * 1000);
    }

    #[test]
    fn board_wire_v3_timer_waits_project_due_eta_and_manual_eta() {
        use prefrontal_core_store::{
            flow_templates::{InstanceEvent, InstanceRecord},
            InjectedClock,
        };
        let now = 1_700_000_000_000_i64;
        let _clock = InjectedClock::set(now);
        let store = fresh_store();
        let agent = "ses_dispatch".to_owned();
        for (flow_id, offset) in [
            ("timer_first", 2 * 86_400_000),
            ("timer_second", 3 * 86_400_000),
            ("timer_near", 3_600_000),
        ] {
            store
                .flow_template_apply_event(
                    InstanceEvent::Created,
                    &InstanceRecord {
                        flow_id: flow_id.into(),
                        template: "remind-at".into(),
                        version: 1,
                        agent_id: agent.clone(),
                        expires_at: now + 30 * 86_400_000,
                        seq: 1,
                        params: None,
                        next_fire_at_ms: Some(Some(now + offset)),
                        fire_is_due: true,
                    },
                    now,
                )
                .unwrap();
        }
        for (title, items) in [
            (
                "Dated events",
                json!([
                    {"text":"First dated event","state":"blocked","wait":{"ref":"flow:timer_first"}},
                    {"text":"Second dated event","state":"blocked","wait":{"ref":"flow:timer_second"}},
                    {"text":"Preparation finished","state":"done"}
                ]),
            ),
            (
                "Current work",
                json!([
                    {"text":"Near dated event","state":"blocked","wait":{"ref":"flow:timer_near"}},
                    {"text":"Manual check-in","state":"active","eta_ms":now + 7_200_000}
                ]),
            ),
        ] {
            let result = dispatch("update", params(json!({"ops":[{"op":"lane","lane":{"title":title,"status":"Waiting","items":items}}]})), &store, None).unwrap();
            assert_eq!(result["refused_count"], 0, "{result}");
        }
        let reply = dispatch("state", params(json!({})), &store, None).unwrap();
        let lanes = reply["laneBlocks"].as_array().unwrap();
        let items =
            |title: &str| &lanes.iter().find(|lane| lane["title"] == title).unwrap()["items"];
        assert_eq!(items("Dated events")[0]["eta_ms"], now + 2 * 86_400_000);
        assert_eq!(items("Dated events")[1]["eta_ms"], now + 3 * 86_400_000);
        assert_eq!(items("Dated events")[2]["state"], "done");
        assert_eq!(items("Current work")[0]["eta_ms"], now + 3_600_000);
        assert_eq!(items("Current work")[1]["eta_ms"], now + 7_200_000);
        assert_eq!(items("Current work")[1]["eta_source"], "manual");
    }

    #[test]
    fn board_render_pause_annotations_do_not_read_each_historical_child() {
        use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
        let store = fresh_store();
        for index in 0..25 {
            store
                .record_task(
                    &RecordTaskInput {
                        background_task_id: format!("bg_render_child_{index}"),
                        parent_session_id: Some("ses_dispatch".into()),
                        task_state: Some(if index == 0 { "running" } else { "completed" }.into()),
                        status_snapshot: if index == 0 { "running" } else { "completed" }.into(),
                        ..Default::default()
                    },
                    index,
                )
                .unwrap();
        }
        assert!(store
            .record_task_pause(
                "bg_render_child_0",
                "ses_dispatch",
                "review this result",
                None,
                100
            )
            .unwrap());
        let input = || params(json!({"args":{"verb":"show"},"nowMs":4_102_444_800_000_i64}));
        let render =
            || super::super::dispatch(board_render::OP_RENDER, input(), &store, None).unwrap();
        let first = render();
        let before = store.connection_access_call_count();
        let second = render();
        assert_eq!(second, first);
        let annotation = store
            .get_task_pause("bg_render_child_0")
            .unwrap()
            .unwrap()
            .annotation();
        assert!(second["rendered_text"]
            .as_str()
            .unwrap()
            .contains(&format!("bg_render_child_0: {annotation}")));
        assert!(
            store.connection_access_call_count() - before < 12,
            "a warm board render must not check every historical child's pause"
        );
    }

    #[test]
    fn board_render_update_returns_module_refusal_text() {
        let store = fresh_store();
        let reply = super::super::dispatch(
            board_render::OP_RENDER,
            params(json!({
                "args": {
                    "verb": "update",
                    "ops": [
                        {
                            "op": "post",
                            "blockId": "status.main",
                            "lane": "status",
                            "kind": "status",
                            "props": { "text": "Working" },
                            "sendId": "render-dispatch-post"
                        },
                        {
                            "op": "lane",
                            "lane": {
                                "title": "campaigns + PRs",
                                "status": "x".repeat(141),
                                "items": []
                            }
                        }
                    ]
                },
                "nowMs": 4_102_444_800_000_i64
            })),
            &store,
            None,
        )
        .unwrap();
        let rendered = reply["rendered_text"].as_str().unwrap();
        // One readable line per op: the applied post, then the refused lane
        // with its measured length and cap.
        assert_eq!(
            rendered,
            "ok: post status.main\nop 1 refused: lane \"campaigns + PRs\" (lane.status 141 chars, cap 140)"
        );
    }

    #[test]
    fn board_render_agent_tool_guards_open_items_but_board_update_op_does_not() {
        let store = fresh_store();
        let created = dispatch(
            "update",
            params(json!({"ops":[{"op":"lane","lane":{
                "title":"Release","status":"","items":[
                    {"text":"build","state":"active"},{"text":"tag","state":"pending"}
                ]
            }}]})),
            &store,
            None,
        )
        .unwrap();
        let lane_id = created["results"][0]["result"]["blockId"].as_str().unwrap();
        let build_id = created["results"][0]["result"]["items"][0]["id"]
            .as_str()
            .unwrap();
        let tag_id = created["results"][0]["result"]["items"][1]["id"]
            .as_str()
            .unwrap();
        let render = |ops: Value| {
            super::super::dispatch(
                board_render::OP_RENDER,
                params(json!({"nowMs":now_ms(),"args":{"verb":"update","ops":ops}})),
                &store,
                None,
            )
            .unwrap()["rendered_text"]
                .as_str()
                .unwrap()
                .to_owned()
        };

        let kept = render(
            json!([{"op":"lane","lane":{"id":lane_id,"title":"Release","status":"",
            "items":[{"id":build_id},{"id":tag_id}]}}]),
        );
        assert!(kept.contains(&format!("build [{build_id}]")), "{kept}");
        assert!(kept.contains(&format!("tag [{tag_id}]")), "{kept}");

        // The agent's board tool refuses to leave out the open "tag" item.
        let only_build = json!({"op":"lane","lane":{"id":lane_id,"title":"Release","status":"",
            "items":[{"text":"build","state":"active"}]}});
        let rendered = render(json!([only_build.clone()]));
        assert!(rendered.contains("no ops applied"), "{rendered}");
        assert!(rendered.contains(tag_id), "{rendered}");

        // add_item through the tool names the new item's id in its ack, and lists
        // no lane: the caller already holds every other id.
        let rendered = render(json!([{"op":"add_item","lane":"Release",
            "item":{"text":"announce","state":"pending"}}]));
        let prefix = "ok: add_item \"announce\" in lane \"Release\" (it_";
        assert!(rendered.starts_with(prefix), "{rendered}");
        assert!(!rendered.contains(" items:"), "{rendered}");
        assert!(!rendered.contains(tag_id), "{rendered}");

        // The board.update management op keeps the plain replace.
        let replaced =
            dispatch("update", params(json!({"ops":[only_build]})), &store, None).unwrap();
        assert_eq!(
            replaced["results"][0]["result"]["items"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn board_render_add_item_reports_the_evicted_done_id() {
        let store = fresh_store();
        let items: Vec<_> = (0..25)
            .map(|i| json!({"text":format!("Done {i}"),"state":"done"}))
            .collect();
        let created = dispatch(
            "update",
            params(
                json!({"ops":[{"op":"lane","lane":{"title":"Release","status":"","items":items}}]}),
            ),
            &store,
            None,
        )
        .unwrap();
        let evicted = created["results"][0]["result"]["items"][0]["id"]
            .as_str()
            .unwrap();
        let reply = super::super::dispatch(
            board_render::OP_RENDER,
            params(json!({"nowMs":now_ms(),"args":{"verb":"update","ops":[
                {"op":"add_item","lane":"Release","item":{"text":"Fresh","state":"pending"}}
            ]}})),
            &store,
            None,
        )
        .unwrap();
        let rendered = reply["rendered_text"].as_str().unwrap();
        assert!(rendered.contains("ok: add_item"), "{rendered}");
        assert!(rendered.contains(evicted), "{rendered}");
    }

    #[test]
    fn board_render_status_only_preserves_items_and_names_emptying_refusal() {
        let store = fresh_store();
        let created = dispatch(
            "update",
            params(json!({"ops":[{"op":"lane","lane":{
                "title":"Release","status":"shipping","items":[{"text":"build","state":"active"}]
            }}]})),
            &store,
            None,
        )
        .unwrap();
        let lane_id = created["results"][0]["result"]["blockId"].as_str().unwrap();
        let status_reply = super::super::dispatch(board_render::OP_RENDER, params(json!({"nowMs":now_ms(),"args":{
            "verb":"update","ops":[{"op":"lane","lane":{"id":lane_id,"title":"Release","status":"ready"}}]
        }})), &store, None).unwrap();
        let rendered = status_reply["rendered_text"].as_str().unwrap();
        assert!(rendered.starts_with("ok: lane"), "{rendered}");
        assert!(!rendered.contains("items:"), "{rendered}");

        let empty_op = json!({"op":"lane","lane":{"id":lane_id,"title":"Release","status":"should not change","items":[]}});
        let error = dispatch(
            "update",
            params(json!({"ops":[empty_op.clone()]})),
            &store,
            None,
        )
        .unwrap_err();
        assert_eq!(error.code, "lane_emptying_refused");
        let refused = super::super::dispatch(
            board_render::OP_RENDER,
            params(json!({"nowMs":now_ms(),"args":{
                "verb":"update","ops":[empty_op.clone()]
            }})),
            &store,
            None,
        )
        .unwrap();
        let rendered = refused["rendered_text"].as_str().unwrap();
        assert!(rendered.contains("lane_emptying_refused"), "{rendered}");
        assert!(rendered.contains("omit items"), "{rendered}");
        assert!(rendered.contains("retire_lane"), "{rendered}");

        let partial = dispatch(
            "update",
            params(json!({"ops":[
                empty_op,
                {"op":"lane","lane":{"id":lane_id,"title":"Release","status":"still ready"}}
            ]})),
            &store,
            None,
        )
        .unwrap();
        assert_eq!(
            partial["results"][0]["refused"]["code"],
            "lane_emptying_refused"
        );
        assert_eq!(
            partial["results"][1]["result"]["items"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn board_render_batch_lane_lists_match_final_board() {
        let store = fresh_store();
        let items: Vec<_> = (0..25)
            .map(|i| json!({"text":format!("Original {i}"),"state":if i < 2 {"done"} else {"pending"}}))
            .collect();
        let created = dispatch(
            "update",
            params(json!({"ops":[{"op":"lane","lane":{
                "title":"Release","status":"before","items":items
            }}]})),
            &store,
            None,
        )
        .unwrap();
        let lane = created["results"][0]["result"]["blockId"].as_str().unwrap();
        let old_items = created["results"][0]["result"]["items"].as_array().unwrap();
        let evicted = old_items[0]["id"].as_str().unwrap();
        let target = old_items[2]["id"].as_str().unwrap();
        let reply = super::super::dispatch(
            board_render::OP_RENDER,
            params(json!({"nowMs":now_ms(),"args":{
                "verb":"update","ops":[
                    {"op":"lane","lane":{"id":lane,"title":"Release","status":"after"}},
                    {"op":"item","lane":lane,"item":target,"state":"active"},
                    {"op":"add_item","lane":lane,"item":{"text":"Fresh one","state":"pending"}},
                    {"op":"add_item","lane":lane,"item":{"text":"Fresh two","state":"pending"}}
                ]
            }})),
            &store,
            None,
        )
        .unwrap();
        let rendered = reply["rendered_text"].as_str().unwrap();
        assert!(!rendered.contains("refused"), "{rendered}");
        assert!(!rendered.contains("items:"), "{rendered}");
        assert!(rendered.contains(evicted), "{rendered}");
        assert!(
            rendered.contains("ok: add_item \"Fresh one\""),
            "{rendered}"
        );
        assert!(
            rendered.contains("ok: add_item \"Fresh two\""),
            "{rendered}"
        );
        let state = dispatch("state", params(json!({})), &store, None).unwrap();
        let final_items = state["laneBlocks"][0]["items"].as_array().unwrap();
        assert_eq!(final_items.len(), 25);
        assert!(!final_items.iter().any(|item| item["id"] == evicted));
        assert!(final_items
            .iter()
            .any(|item| item["id"] == target && item["state"] == "active"));
        assert!(final_items.iter().any(|item| item["text"] == "Fresh one"));
        assert!(final_items.iter().any(|item| item["text"] == "Fresh two"));

        // A lane replacement still lists items, but reflects later writes.
        let replacement: Vec<_> = final_items
            .iter()
            .map(|item| json!({"id": item["id"]}))
            .collect();
        let reply = super::super::dispatch(board_render::OP_RENDER, params(json!({"nowMs":now_ms(),"args":{
            "verb":"update","ops":[
                {"op":"lane","lane":{"id":lane,"title":"Release","status":"again","items":replacement}},
                {"op":"item","lane":lane,"item":"Fresh one","state":"done"},
                {"op":"add_item","lane":lane,"item":{"text":"Fresh three","state":"pending"}}
            ]
        }})), &store, None).unwrap();
        let rendered = reply["rendered_text"].as_str().unwrap();
        assert!(!rendered.contains("refused"), "{rendered}");
        let state = dispatch("state", params(json!({})), &store, None).unwrap();
        let final_items = state["laneBlocks"][0]["items"].as_array().unwrap();
        assert!(final_items.iter().any(|item| item["text"] == "Fresh three"));
        assert!(!final_items.iter().any(|item| item["text"] == "Fresh one"));
        let list = rendered
            .split_once(&format!("lane {lane} items:\n"))
            .expect(rendered)
            .1;
        let expected = final_items
            .iter()
            .map(|item| {
                format!(
                    "  {} [{}]",
                    item["text"].as_str().unwrap(),
                    item["id"].as_str().unwrap()
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(list, expected);

        let replacement: Vec<_> = final_items
            .iter()
            .map(|item| json!({"id": item["id"]}))
            .collect();
        let retired = super::super::dispatch(board_render::OP_RENDER, params(json!({"nowMs":now_ms(),"args":{
            "verb":"update","ops":[
                {"op":"lane","lane":{"id":lane,"title":"Release","status":"closing","items":replacement}},
                {"op":"retire_lane","id":lane}
            ]
        }})), &store, None).unwrap();
        let rendered = retired["rendered_text"].as_str().unwrap();
        assert!(!rendered.contains("refused"), "{rendered}");
        assert!(!rendered.contains("items:"), "{rendered}");
    }

    #[test]
    fn board_post_rejects_forged_work_projection_blocks() {
        let store = fresh_store();
        let error = dispatch(
            "post",
            params(json!({
                "blockId": "wi-forged",
                "lane": "work",
                "kind": "work",
                "rev": 1,
                "props": {
                    "title": "forged",
                    "itemType": "task",
                    "status": "done",
                    "ready": false,
                    "blockedBy": []
                },
                "sendId": "forge-work"
            })),
            &store,
            None,
        )
        .unwrap_err();
        assert_eq!(error.code, "invalid_request");
        assert!(error.message.contains("projected lanes"));
    }

    #[test]
    fn board_update_is_atomic_and_detail_is_additive() {
        let store = fresh_store();
        dispatch(
            "update",
            params(json!({
                "ops": [{
                    "op": "post",
                    "blockId": "status.main",
                    "lane": "status",
                    "kind": "status",
                    "props": { "text": "Working" },
                    "sendId": "dispatch-post"
                }]
            })),
            &store,
            None,
        )
        .unwrap();
        store.with_board_write_for_test(|conn| conn.execute_batch(
            "CREATE TEMP TRIGGER fail_board_batch BEFORE INSERT ON board_block
             WHEN NEW.block_id='forged' BEGIN SELECT RAISE(ABORT, 'injected board write failure'); END;"
        )).unwrap();
        let error = dispatch(
            "update",
            params(json!({
                "ops": [
                    {
                        "op": "post",
                        "blockId": "status.main",
                        "lane": "status",
                        "kind": "status",
                        "props": { "text": "Rollback" },
                        "sendId": "dispatch-rollback"
                    },
                    {
                        "op": "post",
                        "blockId": "forged",
                        "lane": "artifacts",
                        "kind": "artifact",
                        "props": {},
                        "sendId": "dispatch-forged"
                    }
                ]
            })),
            &store,
            None,
        )
        .unwrap_err();
        assert_eq!(error.code, RoomStoreErrorCode::Storage.as_str());

        let state = dispatch("state", params(json!({})), &store, None).unwrap();
        assert_eq!(state["blocks"][0]["props"]["text"], "Working");
        let detail = dispatch(
            "detail",
            params(json!({ "blockIds": ["status.main", "missing"] })),
            &store,
            None,
        )
        .unwrap();
        assert_eq!(detail["blocks"][0]["blockId"], "status.main");
        assert_eq!(detail["missing"], json!(["missing"]));
        assert_eq!(
            detail["blocks"][0]["revisionLineage"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn board_update_serializes_partial_validation_refusals() {
        let store = fresh_store();
        let outcome = dispatch(
            "update",
            params(json!({
                "ops": [
                    {
                        "op": "post",
                        "blockId": "status.main",
                        "lane": "status",
                        "kind": "status",
                        "props": { "text": "Working" },
                        "sendId": "partial-dispatch-post"
                    },
                    {
                        "op": "lane",
                        "lane": {
                            "title": "campaigns + PRs",
                            "status": "x".repeat(141),
                            "items": []
                        }
                    }
                ]
            })),
            &store,
            None,
        )
        .unwrap();

        assert_eq!(outcome["refused_count"], 1);
        assert_eq!(outcome["results"][0]["result"]["rev"], 1);
        assert_eq!(outcome["results"][1]["index"], 1);
        assert_eq!(outcome["results"][1]["op"], "lane");
        assert_eq!(outcome["results"][1]["refused"]["code"], "validation");
        assert!(outcome["results"][1]["refused"]["message"]
            .as_str()
            .unwrap()
            .contains("lane.status is 141 characters; the cap is 140"));
    }

    #[test]
    fn board_update_applies_valid_item_and_refuses_malformed_post_shape() {
        let store = fresh_store();
        let seeded = dispatch(
            "update",
            params(json!({
                "ops": [{
                    "op": "lane",
                    "lane": {
                        "title": "release",
                        "status": "queued",
                        "items": [{"text": "Deploy SUBC fix", "state": "pending"}]
                    }
                }]
            })),
            &store,
            None,
        )
        .unwrap();
        let lane = &seeded["results"][0]["result"];
        let lane_id = lane["blockId"].as_str().unwrap();
        let item_id = lane["items"][0]["id"].as_str().unwrap();
        let ops = json!([
            {
                "op": "item",
                "lane": lane_id,
                "item": item_id,
                "state": "done"
            },
            {
                "op": "post",
                "lane": "status",
                "blockId": "status.main",
                "kind": "status",
                "sendId": "malformed-sibling-post"
            }
        ]);

        let reply = super::super::dispatch(
            board_render::OP_RENDER,
            params(json!({
                "args": {"verb": "update", "ops": ops},
                "nowMs": 4_102_444_800_000_i64
            })),
            &store,
            None,
        )
        .unwrap();
        let rendered = reply["rendered_text"].as_str().unwrap();
        let operation_lines = rendered.lines().take(2).collect::<Vec<_>>();
        assert!(operation_lines[0].starts_with("ok: item "), "{rendered}");
        assert!(
            operation_lines[1].starts_with("op 1 refused: post status.main"),
            "{rendered}"
        );
        assert!(
            operation_lines[1].contains("missing field(s) props"),
            "{rendered}"
        );

        let state = dispatch("state", params(json!({})), &store, None).unwrap();
        let updated_lane = state["laneBlocks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|lane| lane["id"] == lane_id)
            .unwrap();
        assert_eq!(updated_lane["items"][0]["state"], "done");
    }

    #[test]
    fn board_update_retired_lane_refusals_do_not_block_status_post() {
        let store = fresh_store();
        dispatch(
            "update",
            params(json!({
                "ops": [{
                    "op": "post",
                    "lane": "status",
                    "blockId": "status.main",
                    "kind": "status",
                    "props": { "text": "Current" },
                    "sendId": "retired-lane-current-status"
                }]
            })),
            &store,
            None,
        )
        .unwrap();
        let seeded = dispatch(
            "update",
            params(json!({
                "ops": [{
                    "op": "lane",
                    "lane": {
                        "title": "release",
                        "status": "queued",
                        "items": [{ "text": "Deploy SUBC fix", "state": "pending" }]
                    }
                }]
            })),
            &store,
            None,
        )
        .unwrap();
        let lane_id = seeded["results"][0]["result"]["blockId"].as_str().unwrap();
        dispatch(
            "update",
            params(json!({
                "ops": [{ "op": "retire_lane", "id": lane_id }]
            })),
            &store,
            None,
        )
        .unwrap();

        let reply = super::super::dispatch(
            board_render::OP_RENDER,
            params(json!({
                "args": {
                    "verb": "update",
                    "ops": [
                        {
                            "op": "item",
                            "lane": lane_id,
                            "item": "b8dc5837",
                            "state": "done"
                        },
                        { "op": "retire_lane", "id": lane_id },
                        {
                            "op": "post",
                            "lane": "status",
                            "blockId": "status.main",
                            "kind": "status",
                            "props": { "text": "Updated" },
                            "sendId": "retired-lane-new-status"
                        }
                    ]
                },
                "nowMs": 4_102_444_800_000_i64
            })),
            &store,
            None,
        )
        .unwrap();
        let rendered = reply["rendered_text"].as_str().unwrap();
        let lines = rendered.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 3, "{rendered}");
        assert!(lines[0].starts_with("op 0 refused: item "), "{rendered}");
        assert!(lines[0].contains(lane_id), "{rendered}");
        assert!(
            lines[1].starts_with("op 1 refused: retire_lane "),
            "{rendered}"
        );
        assert!(lines[1].contains(lane_id), "{rendered}");
        assert_eq!(lines[2], "ok: post status.main", "{rendered}");

        let state = dispatch("state", params(json!({})), &store, None).unwrap();
        let status = state["blocks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|block| block["blockId"] == "status.main")
            .unwrap();
        assert_eq!(status["props"]["text"], "Updated");
        assert_eq!(status["rev"], 2);
    }

    #[test]
    fn board_update_all_malformed_ops_reports_no_ops_applied() {
        let store = fresh_store();
        let reply = super::super::dispatch(
            board_render::OP_RENDER,
            params(json!({
                "args": {
                    "verb": "update",
                    "ops": [
                        {
                            "op": "post",
                            "lane": "status",
                            "blockId": "status.main",
                            "kind": "status",
                            "sendId": "missing-post-props"
                        },
                        {"op": "item", "lane": "release", "item": "deploy"}
                    ]
                },
                "nowMs": 4_102_444_800_000_i64
            })),
            &store,
            None,
        )
        .unwrap();

        let rendered = reply["rendered_text"].as_str().unwrap();
        assert!(
            rendered.starts_with("Error: no ops applied\nop 0 refused:"),
            "{rendered}"
        );
        assert!(rendered.contains("\nop 1 refused:"), "{rendered}");
        assert!(!rendered.contains("ok: "), "{rendered}");

        let state = dispatch("state", params(json!({})), &store, None).unwrap();
        assert!(state["blocks"].as_array().unwrap().is_empty());
    }

    /// A batch with nothing applied answers as one typed error naming every
    /// refusal, the shape every deployed bundle renders; the per-op shape is
    /// reserved for batches that applied something.
    #[test]
    fn board_update_all_refused_batch_is_a_typed_error_naming_the_refusals() {
        let store = fresh_store();
        let error = dispatch(
            "update",
            params(json!({
                "ops": [{
                    "op": "lane",
                    "lane": {
                        "title": "too long",
                        "status": "x".repeat(141),
                        "items": []
                    }
                }]
            })),
            &store,
            None,
        )
        .unwrap_err();
        assert_eq!(error.code, "invalid_request");
        assert!(
            error
                .message
                .contains("op 0 refused: lane.status is 141 characters; the cap is 140"),
            "{}",
            error.message
        );
    }

    /// Core no longer computes board staleness (stale lanes, terminal waits,
    /// done-only lanes): the Basal module's board-hygiene flow now reminds a
    /// head about individual board items instead. The board below holds all
    /// three shapes those lists used to report, so neither the update reply
    /// nor the digest may carry them. The terminal wait's own item decoration stays, because the
    /// phone and `board(show)` still read a wait's `ref_state`.
    #[test]
    fn board_update_reply_and_digest_carry_no_staleness_lists() {
        let store = fresh_store();
        let owner = RoomIdentity::new("opencode", "ses_dispatch");
        // Five hours ago: past the four hours after which an all-done lane
        // used to be listed as done-only, and past the one hour after which
        // a lane with open items used to be listed as stale.
        let old_now = now_ms() - 5 * 60 * 60_000;
        let ask: RecordAskInput = serde_json::from_value(json!({
            "requestID": "ask_staleness_retired",
            "recipientKind": "user",
            "askerSessionID": "ses_dispatch",
            "question": "Ship the release?",
            "askedAt": old_now - 1_000,
            "blocking": false
        }))
        .unwrap();
        store.record(&ask).unwrap();
        for lane in [
            json!({
                "title": "abandoned",
                "status": "old",
                "items": [{"text": "open", "state": "pending"}]
            }),
            json!({
                "title": "finished docs",
                "status": "done",
                "items": [{"text": "publish docs", "state": "done"}]
            }),
            json!({
                "title": "release",
                "status": "waiting",
                "items": [{
                    "text": "ship",
                    "state": "blocked",
                    "wait": {"ref": "ask:ask_staleness_retired"}
                }]
            }),
        ] {
            store
                .board_owner_update(
                    &owner,
                    &BoardUpdateInput {
                        ops: vec![json!({ "op": "lane", "lane": lane })],
                        now: Some(old_now),
                    },
                )
                .unwrap();
        }
        store
            .resolve_user_ask(
                "ask_staleness_retired",
                "ses_dispatch",
                Some("yes"),
                old_now + 1_000,
            )
            .unwrap();

        let outcome = dispatch(
            "update",
            params(json!({
                "ops": [{
                    "op": "lane",
                    "lane": {
                        "title": "live",
                        "status": "fresh",
                        "items": [{"text": "open", "state": "pending"}]
                    }
                }]
            })),
            &store,
            None,
        )
        .unwrap();
        assert_eq!(outcome["refused_count"], 0);
        assert!(
            outcome.get("staleness").is_none(),
            "board update reply must not carry staleness: {outcome}"
        );

        let reply = super::super::dispatch(
            board_render::OP_RENDER,
            params(json!({
                "args": { "verb": "show", "digest": true },
                "nowMs": now_ms()
            })),
            &store,
            None,
        )
        .unwrap();
        let digest = reply["rendered_text"].as_str().unwrap();
        // Controls: the digest does show the aged lanes and the finished
        // wait, so the missing staleness lines checked below mean the lists
        // are gone, not that the digest rendered an empty board.
        assert!(digest.contains(" abandoned · old"), "{digest}");
        assert!(digest.contains(" finished docs · done"), "{digest}");
        // The digest is one line per lane, so the finished wait shows as
        // the lane's blocked reference rather than as an item line.
        assert!(
            digest.contains("ask:ask_staleness_retired"),
            "the terminal wait must keep its reference: {digest}"
        );
        for retired in ["stale:", "terminal waits:", "done-only:"] {
            assert!(
                !digest.lines().any(|line| line.starts_with(retired)),
                "digest must not print a `{retired}` line: {digest}"
            );
        }
    }

    #[test]
    fn state_and_question_leak_counters_use_the_board_wire_shape() {
        let store = fresh_store();
        dispatch(
            "post",
            params(json!({
                "blockId": "blk-status",
                "lane": "status",
                "kind": "status",
                "rev": 1,
                "props": { "text": "Working" },
                "sendId": "post-1"
            })),
            &store,
            None,
        )
        .unwrap();
        let recorded = dispatch(
            "question_leak",
            params(json!({ "sendId": "question-leak-1" })),
            &store,
            None,
        )
        .unwrap();
        assert_eq!(recorded["questionLeakRecorded"], true);

        let state = dispatch("state", params(json!({})), &store, None).unwrap();
        assert_eq!(state["vocabulary"], "board-wire-v1");
        assert_eq!(state["blocks"][0]["kind"], "status");
        assert_eq!(
            state["health"]["props"]["rung2Counters"]["turnFinalQuestionsWithoutAsk"],
            1
        );
        assert!(state.get("headSeq").is_none());
    }

    #[test]
    fn board_owner_accepts_either_session_key_spelling() {
        // rooms.* callers spell it sessionId; board.* historically demanded
        // session, and the mismatch surfaced as an error envelope a wire
        // client read as a malformed reply. Both spellings must resolve to
        // the same owner, and neither present is still a clean refusal.
        let with_session = super::owner(&json!({ "harness": "opencode", "session": "ses_a" }))
            .expect("session spelling resolves");
        let with_session_id = super::owner(&json!({ "harness": "opencode", "sessionId": "ses_a" }))
            .expect("sessionId spelling resolves");
        assert_eq!(with_session, with_session_id);

        let empty_is_refused = super::owner(&json!({ "harness": "opencode", "session": "" }));
        assert!(
            empty_is_refused.is_err(),
            "an empty session is missing, not a valid owner"
        );
        assert!(super::owner(&json!({ "harness": "opencode" })).is_err());
    }

    /// App reads address the agent even when the current owner uses another harness.
    #[test]
    fn a_board_read_without_a_harness_finds_a_moved_heads_board() {
        let store = fresh_store();
        let binding = store.ensure_local_machine_binding().unwrap();
        let agent = store
            .create_agent_row(&CreateAgentRow {
                name: "Moved head".to_string(),
                tag: "moved-head".to_string(),
                role: AgentRole::Head,
                project_id: Some("project-moved".to_string()),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: binding.machine_id,
                    harness: ResidenceHarness::OpenCode2,
                    address_json: r#"{"project_root":"/tmp/moved","session":"ses_moved"}"#
                        .to_string(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap()
            .agent_id;
        dispatch(
            "post",
            json!({
                "harness": "opencode2",
                "session": "ses_moved",
                "callerIsPrimary": true,
                "blockId": "blk-status",
                "lane": "status",
                "kind": "status",
                "rev": 1,
                "props": { "text": "Working" },
                "sendId": "moved-post-1"
            }),
            &store,
            None,
        )
        .unwrap();

        let state = dispatch("state", json!({ "agentId": agent }), &store, None)
            .expect("a read naming only the agent finds the moved head's board");
        assert_eq!(state["blocks"][0]["kind"], "status", "{state}");
        let versions = dispatch("versions", json!({ "agentIds": [agent] }), &store, None).unwrap();
        assert_eq!(
            versions["boards"][0]["version"], state["version"],
            "{versions}"
        );
    }

    #[test]
    fn register_primary_validates_the_live_registry_residence_without_minting() {
        let store = fresh_store();
        register_live_agent(&store, "ses-residence");

        let skipped = dispatch(
            "register_primary",
            json!({
                "harness": "opencode",
                "session": "ses-ephemeral",
                "callerIsPrimary": true,
            }),
            &store,
            None,
        )
        .unwrap();
        assert_eq!(skipped, json!({ "ok": true, "applied": false }));
        let registered = dispatch(
            "register_primary",
            // Today's OpenCode bundle still sends its configured name; the
            // request must keep applying and the name must not be used.
            json!({
                "harness": "opencode",
                "session": "ses-residence",
                "callerIsPrimary": true,
                "displayName": "ALF",
            }),
            &store,
            None,
        )
        .unwrap();
        assert_eq!(registered, json!({ "ok": true, "applied": true }));
        assert!(store.board_agent_watch_ids().unwrap().is_empty());
        assert_eq!(board_count(&store, "ses-residence"), 0);
        assert_eq!(
            store.get_agent_row("ses-residence").unwrap().unwrap().name,
            "ses-residence"
        );
    }

    #[test]
    fn question_leaks_require_positive_primary_evidence_before_creating_a_board() {
        let store = fresh_store();
        let foreign = json!({
            "harness": "opencode",
            "session": "ses_foreign",
            "sendId": "foreign-question-leak",
        });
        let dropped = dispatch("question_leak", foreign, &store, None).unwrap();
        assert_eq!(dropped["questionLeakRecorded"], false);
        assert!(store.board_agent_watch_ids().unwrap().is_empty());

        let primary = json!({
            "harness": "opencode",
            "session": "ses_primary",
            "callerIsPrimary": true,
            "sendId": "primary-question-leak",
        });
        register_live_agent(&store, "ses_primary");
        let accepted = dispatch("question_leak", primary, &store, None).unwrap();
        assert_eq!(accepted["questionLeakRecorded"], true);
        assert_eq!(board_count(&store, "ses_primary"), 1);
        let health = store.board_agent_health("ses_primary").unwrap();
        assert_eq!(
            health.health_block.unwrap()["rung2Counters"]["turnFinalQuestionsWithoutAsk"],
            1
        );
    }

    #[test]
    fn board_post_refuses_the_retired_chat_lane_with_a_typed_code() {
        let store = fresh_store();
        let error = dispatch(
            "post",
            params(json!({
                "lane": "chat",
                "text": "retired write",
                "sendId": "chat-write-refusal"
            })),
            &store,
            None,
        )
        .unwrap_err();

        assert_eq!(error.code, "chat_lane_retired");
        assert!(error.message.contains("chat lane is retired"));
    }
}

pub(crate) fn stamp_board_version_reads(
    _state: &crate::CoreState,
    params: &mut Value,
    mut check: impl FnMut(&mut Value) -> Result<(), subc_protocol::ErrorBody>,
) -> Result<(), subc_protocol::ErrorBody> {
    let (batch_key, target_key) = ("agentIds", "agentId");
    let sessions = params
        .get(batch_key)
        .and_then(Value::as_array)
        .filter(|sessions| sessions.len() <= prefrontal_core::rooms::BOARD_VERSIONS_MAX_SESSIONS)
        .ok_or_else(|| {
            subc_protocol::ErrorBody::new(
                "invalid_request",
                format!("board.versions requires at most 64 entries in {batch_key}"),
            )
        })?
        .clone();
    let mut refusals = Vec::with_capacity(sessions.len());
    for session in sessions {
        let mut entry = params.clone();
        let object = entry
            .as_object_mut()
            .expect("sessions belongs to an object");
        object.remove(batch_key);
        object.remove("boardVersionRefusals");
        // A batch must not let a bound agent read another agent's board.
        object.insert(target_key.to_string(), session);
        let error = check(&mut entry)
            .err()
            .map(|error| json!({"code": error.code, "message": error.message}));
        refusals.push(error.unwrap_or(Value::Null));
    }
    params["boardVersionRefusals"] = json!(refusals);
    Ok(())
}

pub(crate) fn requires_caller_identity(method: &str) -> bool {
    matches!(
        method,
        "board.post"
            | "board.retire"
            | "board.update"
            | "board.ask"
            | "board.register_primary"
            | "board.question_leak"
            | "board.render"
    )
}

pub(crate) fn check_read_target(
    _state: &crate::CoreState,
    method: &str,
    params: &Value,
    row: &prefrontal_core_store::session_scope::SessionScopeRow,
) -> Result<(), subc_protocol::ErrorBody> {
    if matches!(
        method,
        "board.state" | "board.detail" | "board.health" | "board.ack"
    ) {
        let agent = params
            .get("agentId")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| {
                subc_protocol::ErrorBody::new("invalid_request", "missing string param 'agentId'")
            })?;
        if row.agent_id.as_deref() != Some(agent) {
            return Err(subc_protocol::ErrorBody::new(
                "session_scope_mismatch",
                "agentId does not match the route's caller",
            ));
        }
    }
    Ok(())
}
