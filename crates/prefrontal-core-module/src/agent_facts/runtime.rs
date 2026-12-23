use super::*;
use crate::agent_facts::{
    error, fact, store_error, stored, unknown, validate_request, Request, GROUPS,
};
use prefrontal_core::manager::store::NonterminalChildRow;
use prefrontal_core_store::agent_facts::BoardObservation;

fn child_activity_watermark(task: &NonterminalChildRow, candidacy_at: Option<i64>) -> i64 {
    silent_stall_state(task.progress_json.as_deref())
        .last_generated_at
        .filter(|ms| *ms > 0)
        .or_else(|| candidacy_at.filter(|ms| *ms > 0))
        .unwrap_or(task.time_updated)
}

impl ManagerRuntime {
    async fn agent_facts(&self, request: Request, now: i64) -> Result<Value, ManagerOpError> {
        let agent_id = match self
            .store
            .get_agent_row(&request.agent)
            .map_err(store_error)?
        {
            Some(row) => row.agent_id,
            None => self
                .store
                .flow_install_find_agent(&request.agent)
                .map_err(store_error)?
                .ok_or_else(|| error("facts_target_not_granted", "target is not granted"))?,
        };
        let agent = self
            .store
            .get_agent_row(&agent_id)
            .map_err(store_error)?
            .ok_or_else(|| error("facts_target_not_granted", "target is unavailable"))?;
        let local = self
            .store
            .get_local_machine_binding()
            .map_err(store_error)?;
        let is_local = agent
            .residence
            .as_ref()
            .zip(local.as_ref())
            .is_some_and(|(r, m)| r.machine_id == m.machine_id);
        let digest =
            crate::agent_registry_ops::encode_agent_digest_for_store(self.store.as_ref(), &agent)
                .map_err(|e| error(e.code, e.message))?;
        let session = digest
            .pointer("/residence/address_json/session")
            .and_then(Value::as_str);
        // Session-keyed caches cannot distinguish agents that share a session id,
        // even across harnesses. A grant must not expose another identity's state.
        let session_owner_matches = if is_local && agent.terminal.is_none() {
            if let Some(session) = session {
                matches!(self.store.resolve_live_agent_id_by_session_id(session).map_err(store_error)?, prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(id) if id == agent_id)
            } else {
                false
            }
        } else {
            false
        };
        let mut reply = json!({"agent_id": agent_id, "as_of": now, "home": if is_local {"local"} else {"remote"}, "core_boot_at": self.facts_boot_at});
        let groups: Vec<&str> = if request.fields.is_empty() {
            GROUPS.to_vec()
        } else {
            let mut groups = Vec::new();
            for field in &request.fields {
                let group = field.split('.').next().expect("validated field");
                if !groups.contains(&group) {
                    groups.push(group);
                }
            }
            groups
        };
        for group in groups {
            let mut fields = serde_json::Map::new();
            if (!is_local || agent.terminal.is_some() || !session_owner_matches)
                && !matches!(group, "identity" | "residence")
            {
                reply[group] = fact(
                    Value::Null,
                    "unsupported",
                    None,
                    now,
                    "derived",
                    if agent.terminal.is_some() {
                        "terminal_agent"
                    } else if !is_local {
                        "remote_residence"
                    } else {
                        "session_identity_unknown"
                    },
                    false,
                    "public",
                );
                continue;
            }
            match group {
                "identity" => {
                    for name in [
                        "name",
                        "tag",
                        "role",
                        "labels",
                        "project_id",
                        "workspace_id",
                        "persona_ref",
                        "created_at",
                    ] {
                        fields.insert(
                            name.into(),
                            stored(
                                digest.get(name).cloned().unwrap_or(Value::Null),
                                agent.updated_at_ms,
                                now,
                                &format!("agent.{name}"),
                                "public",
                            ),
                        );
                    }
                    fields.insert(
                        "terminal".into(),
                        stored(
                            match &agent.terminal {
                                Some(
                                    prefrontal_core_store::agent_registry::AgentTerminal::Deleted {
                                        at,
                                    },
                                ) => json!({"reason":"deleted", "at":at, "merged_into":null}),
                                Some(
                                    prefrontal_core_store::agent_registry::AgentTerminal::Merged {
                                        at,
                                        into_agent_id,
                                    },
                                ) => {
                                    json!({"reason":"merged", "at":at, "merged_into":into_agent_id})
                                }
                                None => Value::Null,
                            },
                            agent.updated_at_ms,
                            now,
                            "agent.terminal",
                            "public",
                        ),
                    );
                }
                "residence" => {
                    for name in ["harness", "residence_state", "residence_epoch"] {
                        fields.insert(
                            name.into(),
                            stored(
                                digest
                                    .pointer(&format!("/residence/{name}"))
                                    .cloned()
                                    .unwrap_or(Value::Null),
                                agent.updated_at_ms,
                                now,
                                &format!("agent.{name}"),
                                "public",
                            ),
                        );
                    }
                    fields.insert(
                        "generation".into(),
                        stored(
                            json!(agent.generation),
                            agent.updated_at_ms,
                            now,
                            "agent.generation",
                            "public",
                        ),
                    );
                    fields.insert(
                        "reachability".into(),
                        stored(
                            digest["reachability"].clone(),
                            now,
                            now,
                            "machine_binding",
                            "public",
                        ),
                    );
                    if is_local {
                        fields.insert(
                            "machine_id".into(),
                            stored(
                                json!(agent.residence.as_ref().map(|r| &r.machine_id)),
                                agent.updated_at_ms,
                                now,
                                "agent.residence",
                                "operator",
                            ),
                        );
                        fields.insert(
                            "session_id".into(),
                            stored(
                                json!(session),
                                agent.updated_at_ms,
                                now,
                                "agent.residence",
                                "operator",
                            ),
                        );
                        fields.insert(
                            "harness_instance".into(),
                            json!({"observed_state": crate::agent_facts::unknown_store(now, "harness_instance.observed_state", "operator"), "generation": crate::agent_facts::unknown_store(now, "harness_instance.generation", "operator"), "last_failure_at": crate::agent_facts::unknown_store(now, "harness_instance.last_failure_at", "operator")}),
                        );
                    }
                }
                "activity" => {
                    let reading = session
                        .and_then(|s| self.session_activity_reading(s))
                        .filter(|(_, at)| {
                            request
                                .max_age_ms
                                .is_none_or(|age| now.saturating_sub(*at) <= age)
                        });
                    let state = match reading {
                        Some((state, at)) => fact(
                            json!(state),
                            "ok",
                            Some(at),
                            now,
                            "memory",
                            "session_activity_states",
                            false,
                            "public",
                        ),
                        None => unknown(now, "session_activity_states", "public"),
                    };
                    fields.insert("state".into(), state);
                    fields.insert(
                        "state_since".into(),
                        unknown(now, "activity_transition", "public"),
                    );
                    fields.insert(
                        "last_activity_at".into(),
                        unknown(now, "session_activity_observation", "public"),
                    );
                    let candidate = self
                        .store
                        .list_primary_session_evidence()
                        .map_err(store_error)?
                        .into_iter()
                        .find(|c| Some(c.session_id.as_str()) == session);
                    let activity_at = {
                        let candidates = crate::session_lock!(self.work.candidacy, Candidacy);
                        session.and_then(|session| {
                            candidates
                                .get(session)
                                .filter(|c| c.has_observed_activity)
                                .map(|c| c.last_activity_ms)
                        })
                    };
                    if let Some(at) = activity_at {
                        fields.insert(
                            "last_activity_at".into(),
                            fact(
                                json!(at),
                                "ok",
                                Some(at),
                                now,
                                "memory",
                                "candidacy.last_activity_ms",
                                false,
                                "public",
                            ),
                        );
                    }
                    fields.insert(
                        "primary_turn_end_at".into(),
                        candidate
                            .as_ref()
                            .map(|c| {
                                stored(
                                    json!(c.last_activity_ms),
                                    c.last_activity_ms,
                                    now,
                                    "primary_session_evidence.last_activity_ms",
                                    "public",
                                )
                            })
                            .unwrap_or_else(|| {
                                crate::agent_facts::unknown_store(
                                    now,
                                    "primary_session_evidence",
                                    "public",
                                )
                            }),
                    );
                    fields.insert(
                        "pending_tool".into(),
                        unknown(now, "pending_tool_busy", "public"),
                    );
                    let text_status = if request.include.iter().any(|i| i == "text") {
                        "unknown"
                    } else {
                        "denied"
                    };
                    fields.insert("last_turn_end".into(), json!({"at": unknown(now, "session_activity_observation", "public"), "stop_reason": unknown(now, "session_activity_observation", "public")}));
                    fields.insert("last_tool_call".into(), json!({"name": unknown(now, "session_activity_observation", "operator"), "at": unknown(now, "session_activity_observation", "public")}));
                    fields.insert("last_assistant".into(), json!({"message_id": unknown(now, "session_activity_observation", "public"), "at": unknown(now, "session_activity_observation", "public"), "text": fact(Value::Null, text_status, None, now, "memory", "last_assistant.text", false, "private-text")}));
                }
                "attention" => {
                    fields.insert("quiet_window".into(), Self::facts_quiet_window(now));
                    fields.insert(
                        "last_nudge".into(),
                        {
                            let nudge = session.map(|s| self.store.facts_last_nudge(s)).transpose().map_err(store_error)?.flatten();
                            let at = nudge.as_ref().map(|(_, at)| *at);
                            let status = if session.is_none() {"unknown"} else if at.is_some() {"ok"} else {"absent"};
                            json!({"kind": fact(json!(nudge.as_ref().map(|(kind, _)| kind)), status, at, now, "derived", "durable_nudge_timestamps", true, "public"), "at": fact(json!(at), status, at, now, "derived", "durable_nudge_timestamps", true, "public")})
                        },
                    );
                    let fires = self
                        .store
                        .list_pending_wake_fires(&agent_id)
                        .map_err(store_error)?;
                    fields.insert("pending_fires".into(), json!({"count": stored(json!(fires.len()), now, now, "wake_fire.pending", "public"), "oldest_due_at": stored(json!(fires.iter().map(|f| f.due_at).min()), now, now, "wake_fire.pending", "public")}));
                }
                "model" => {
                    // What the head runs, as its runner last reported it
                    // (`session.model_changed`); unknown until a report arrives.
                    let reported = self.store.head_model(&agent_id).map_err(store_error)?;
                    let observed = match &reported {
                        Some(record) => {
                            let at = record.changed_at_ms;
                            let source = "head_model";
                            json!({
                                "provider_id": stored(json!(record.model.provider), at, now, source, "public"),
                                "model_id": stored(json!(record.model.model_id), at, now, source, "public"),
                                "variant": stored(json!(record.model.variant), at, now, source, "public"),
                                "changed_at": stored(json!(at), at, now, source, "public"),
                            })
                        }
                        None => json!({
                            "provider_id": unknown(now, "session_activity_observation", "public"),
                            "model_id": unknown(now, "session_activity_observation", "public"),
                            "variant": unknown(now, "session_activity_observation", "public"),
                            "changed_at": unknown(now, "head_model", "public"),
                        }),
                    };
                    fields.insert("observed".into(), observed);
                    fields.insert(
                        "requested".into(),
                        json!({"provider_id": crate::agent_facts::unknown_store(now, "manager_task.model_json", "public"), "model_id": crate::agent_facts::unknown_store(now, "manager_task.model_json", "public"), "variant": crate::agent_facts::unknown_store(now, "manager_task.model_json", "public"), "source": crate::agent_facts::unknown_store(now, "manager_task.model_json", "public")}),
                    );
                    if let Some(session) = session {
                        if let Some(task) = self
                            .store
                            .get_task_by_session(session)
                            .map_err(store_error)?
                        {
                            if let Some(raw) = task.model_json.as_deref() {
                                if let Ok(model) = serde_json::from_str::<Value>(raw) {
                                    let value = json!({"provider_id": model.get("providerID").or_else(|| model.get("provider_id")).and_then(Value::as_str), "model_id": model.get("modelID").or_else(|| model.get("model_id")).and_then(Value::as_str), "variant": model.get("variant").and_then(Value::as_str), "source": "manager_task.model_json"});
                                    let values = value
                                        .as_object()
                                        .expect("structured model")
                                        .iter()
                                        .map(|(key, value)| {
                                            (
                                                key.clone(),
                                                if value.is_null() {
                                                    crate::agent_facts::unknown_store(
                                                        now,
                                                        "manager_task.model_json",
                                                        "public",
                                                    )
                                                } else {
                                                    stored(
                                                        value.clone(),
                                                        task.time_updated,
                                                        now,
                                                        "manager_task.model_json",
                                                        "public",
                                                    )
                                                },
                                            )
                                        })
                                        .collect();
                                    fields.insert("requested".into(), Value::Object(values));
                                }
                            }
                        }
                    }
                }
                "board" => {
                    for name in [
                        "last_update_at",
                        "last_busy_transition_at",
                        "last_idle_transition_at",
                        "last_staleness_wake_at",
                    ] {
                        fields.insert(
                            name.into(),
                            crate::agent_facts::unknown_store(
                                now,
                                "board_enforcement_state",
                                "public",
                            ),
                        );
                    }
                    if let Some(session) = session {
                        let clocks: Option<BoardObservation> = self
                            .store
                            .facts_board_observation(session)
                            .map_err(store_error)?;
                        if let Some(clocks) = clocks {
                            for (name, at) in [
                                ("last_busy_transition_at", clocks.last_busy_transition_at),
                                ("last_idle_transition_at", clocks.last_idle_transition_at),
                                ("last_staleness_wake_at", clocks.last_staleness_wake_at),
                            ] {
                                fields.insert(
                                    name.into(),
                                    fact(
                                        json!(at),
                                        if at.is_some() { "ok" } else { "absent" },
                                        at,
                                        now,
                                        "store",
                                        "board_enforcement_state",
                                        true,
                                        "public",
                                    ),
                                );
                            }
                        }
                    }
                    let at = self
                        .store
                        .facts_board_last_update(&agent_id)
                        .map_err(store_error)?;
                    fields.insert(
                        "last_update_at".into(),
                        fact(
                            json!(at),
                            if at.is_some() { "ok" } else { "absent" },
                            at,
                            now,
                            "store",
                            "board",
                            true,
                            "public",
                        ),
                    );
                }
                "inbox" => {
                    for name in [
                        "peer_unread",
                        "asks_pending",
                        "asks_answered_undelivered",
                        "room_unread",
                        "queued_deliveries",
                    ] {
                        fields.insert(name.into(), unknown(now, "inbox", "public"));
                    }
                    fields.insert(
                        "queued_deliveries".into(),
                        stored(
                            json!(self
                                .store
                                .facts_queued_deliveries(&agent_id)
                                .map_err(store_error)?),
                            now,
                            now,
                            "agent_delivery.accepted_queued",
                            "public",
                        ),
                    );
                    if let Some(session) = session {
                        fields.insert(
                            "asks_answered_undelivered".into(),
                            stored(
                                json!(self
                                    .store
                                    .facts_answered_undelivered(session)
                                    .map_err(store_error)?),
                                now,
                                now,
                                "ask_requests.answered_unconsumed",
                                "public",
                            ),
                        );
                        let harness = digest
                            .pointer("/residence/harness")
                            .and_then(Value::as_str)
                            .unwrap_or(DEFAULT_HARNESS);
                        let rooms = self
                            .store
                            .list_rooms_for_member_kind(&RoomIdentity::new(harness, session), None)
                            .map_err(store_error)?;
                        fields.insert(
                            "room_unread".into(),
                            stored(
                                json!(rooms.iter().map(|room| room.unread_count).sum::<i64>()),
                                now,
                                now,
                                "room_members.ack_cursor",
                                "public",
                            ),
                        );
                        let asks =
                            AskStore::list_pending_for_parent(self.store.as_ref(), Some(session))
                                .map_err(store_error)?;
                        let user_asks =
                            AskStore::list_pending_for_user(self.store.as_ref(), Some(session))
                                .map_err(store_error)?;
                        fields.insert(
                            "asks_pending".into(),
                            stored(
                                json!(asks.len() + user_asks.len()),
                                now,
                                now,
                                "ask.pending",
                                "public",
                            ),
                        );
                        if let Some(project) = &agent.project_id {
                            let recipient = prefrontal_core_store::PeerInboxRecipient {
                                agent_id: agent_id.clone(),
                                name: agent.name.clone(),
                            };
                            let unread = self
                                .store
                                .count_inbox_for_recipient_state(
                                    session, project, &recipient, "unread",
                                )
                                .map_err(store_error)?;
                            fields.insert(
                                "peer_unread".into(),
                                stored(json!(unread), now, now, "peer_messages.unread", "public"),
                            );
                        }
                    }
                }
                "work" => {
                    fields.insert(
                        "claimed_items".into(),
                        if let Some(session) = session {
                            stored(
                                json!(self
                                    .store
                                    .facts_claimed_item_count(session)
                                    .map_err(store_error)?),
                                now,
                                now,
                                "work_items.claimed_by",
                                "public",
                            )
                        } else {
                            crate::agent_facts::unknown_store(
                                now,
                                "work_items.claimed_by",
                                "public",
                            )
                        },
                    );
                    fields.insert(
                        "running_workers".into(),
                        unknown(now, "manager_task", "public"),
                    );
                    let children = if let Some(session) = session {
                        self.store
                            .list_nonterminal_children(session)
                            .map_err(store_error)?
                    } else {
                        Vec::new()
                    };
                    let at = {
                        let candidates = crate::session_lock!(self.work.candidacy, Candidacy);
                        children
                            .iter()
                            .map(|task| {
                                let candidacy_at = task
                                    .session_id
                                    .as_deref()
                                    .and_then(|s| candidates.get(s).map(|c| c.last_activity_ms));
                                child_activity_watermark(task, candidacy_at)
                            })
                            .max()
                    };
                    fields.insert(
                        "last_child_activity_at".into(),
                        fact(
                            json!(at),
                            "ok",
                            Some(now),
                            now,
                            "derived",
                            "child_activity_watermark",
                            false,
                            "public",
                        ),
                    );
                    fields.insert(
                        "running_workers".into(),
                        stored(
                            json!(children.len()),
                            now,
                            now,
                            "manager_task.nonterminal_children",
                            "public",
                        ),
                    );
                }
                _ => unreachable!(),
            }
            reply[group] =
                crate::agent_facts::select_group(group, Value::Object(fields), &request.fields)?;
        }
        Ok(reply)
    }

    fn facts_quiet_window(now: i64) -> Value {
        let config = || {
            fact(
                Value::Null,
                "absent",
                Some(now),
                now,
                "derived",
                "quiet_window",
                true,
                "public",
            )
        };
        json!({
            "start_local": config(),
            "end_local": config(),
            "zone": config(),
            "break_through": fact(json!(false), "ok", Some(now), now, "derived", "quiet_window", true, "public"),
            "active_now": fact(json!(false), "ok", Some(now), now, "derived", "quiet_window", false, "public")
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manager_runtime::facts_runtime::dispatch;

    pub(super) fn seed_head(rt: &ManagerRuntime, session: &str) {
        use prefrontal_core_store::agent_registry::{
            AgentResidence, CreateAgentRow, ResidenceState,
        };

        let binding = rt.store.ensure_local_machine_binding().unwrap();
        rt.store
            .create_agent_row(&CreateAgentRow {
                name: "Facts Head".into(),
                tag: format!("facts-{session}"),
                role: AgentRole::Head,
                project_id: Some(format!("project-{session}")),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: binding.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json: json!({"server":"facts-server","session":session,"version":1})
                        .to_string(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap();
    }
    pub(super) fn seeded() -> (Arc<ManagerRuntime>, String) {
        let rt = super::super::tests::runtime();
        seed_head(&rt, "ses_facts");
        let agent = rt
            .store
            .find_live_agent_id_by_residence_session(DEFAULT_HARNESS, "ses_facts")
            .unwrap()
            .unwrap();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("INSERT INTO agent_name_claim(agent_id,namespace_kind,namespace_key,normalized_name,display_name,claimed_at_ms) VALUES (?1,'workspace','facts-workspace','facts head','Facts Head',1)", [&agent]).unwrap();
        (rt, agent)
    }
    pub(super) fn params(agent: &str, fields: &[&str]) -> Value {
        json!({"flow_id":"facts-flow","flow_version":1,"agent":agent,"fields":fields})
    }
    pub(super) async fn read(
        rt: &Arc<ManagerRuntime>,
        agent: &str,
        fields: &[&str],
        now: i64,
    ) -> Value {
        dispatch(rt, Some("reserved:basal"), None, params(agent, fields), now)
            .await
            .unwrap()
    }
    fn insert_other_agent(rt: &ManagerRuntime) -> String {
        let agent = "ag_facts_other";
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES(?1,'Other','other','assistant',1,1)",
            [agent],
        )
        .unwrap();
        agent.into()
    }

    /// A reported model change (`session.model_changed`) is the head's
    /// observed model, with the time it changed.
    #[tokio::test]
    async fn facts_observed_model_is_the_heads_last_reported_model() {
        let (rt, agent) = seeded();
        let before = read(&rt, &agent, &["model"], 100).await;
        assert_eq!(before["model"]["observed"]["model_id"]["status"], "unknown");
        rt.store
            .record_head_model_change(
                &agent,
                r#"{"id":"claude-opus-5","provider":"anthropic"}"#,
                &prefrontal_core_store::session_scope::HeadModel {
                    provider: "anthropic".into(),
                    model_id: "claude-sonnet-5".into(),
                    variant: Some("high".into()),
                },
                90,
            )
            .unwrap();
        let after = read(&rt, &agent, &["model"], 100).await;
        let observed = &after["model"]["observed"];
        assert_eq!(observed["provider_id"]["value"], "anthropic");
        assert_eq!(observed["model_id"]["value"], "claude-sonnet-5");
        assert_eq!(observed["variant"]["value"], "high");
        assert_eq!(observed["changed_at"]["value"], 90);
        assert_eq!(observed["model_id"]["status"], "ok");
        assert_eq!(observed["model_id"]["observed_at"], 90);
    }

    #[tokio::test]
    async fn facts_non_basal_caller_is_refused_before_decoding() {
        let (rt, _) = seeded();
        for caller in [
            None,
            Some("direct"),
            Some("unverified"),
            Some("reserved:aft"),
        ] {
            assert_eq!(
                dispatch(
                    &rt,
                    caller,
                    None,
                    json!({"principal":"reserved:basal"}),
                    100
                )
                .await
                .unwrap_err()
                .code,
                "facts_caller_refused"
            );
        }
        let mut spoof = params("Facts Head", &["identity"]);
        spoof["principal"] = json!("reserved:basal");
        assert_eq!(
            dispatch(&rt, Some("reserved:basal"), None, spoof, 100)
                .await
                .unwrap_err()
                .code,
            "facts_invalid_request"
        );
    }

    #[tokio::test]
    async fn facts_flow_scope_answers_without_local_install() {
        let (rt, agent) = seeded();
        let stamp = serde_json::from_value(json!({
            "owner": {"kind": "reserved", "module_id": "basal"},
            "ref": "0123456789abcdef0123456789abcdef",
            "scope_epoch": 1,
            "kind": "head",
            "owner_authorized": true,
            "attributes": {"flow_id": "facts-flow", "flow_version": 1,
                "flow_install_id": "basal-facts-only", "flow_code_hash": "a".repeat(64),
                "agent_id": agent},
        }))
        .unwrap();
        assert!(crate::flow_scope_gate::admits(crate::agent_facts::OP));
        let request = params("Facts Head", &["identity"]);
        let reply = dispatch(
            &rt,
            Some("reserved:basal"),
            Some(&stamp),
            request.clone(),
            100,
        )
        .await
        .unwrap();
        assert_eq!(reply["agent_id"], agent);
        assert_eq!(reply["identity"]["name"]["value"], "Facts Head");

        let mut mismatch = request.clone();
        mismatch["flow_version"] = json!(2);
        assert_eq!(
            dispatch(&rt, Some("reserved:basal"), Some(&stamp), mismatch, 100)
                .await
                .unwrap_err()
                .code,
            "facts_caller_refused"
        );

        let overlap = dispatch(&rt, Some("reserved:basal"), None, request, 100)
            .await
            .unwrap();
        assert_eq!(reply, overlap);
    }

    #[tokio::test]
    async fn facts_target_resolution_preserves_store_failure_provenance() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        static DENIED: AtomicUsize = AtomicUsize::new(0);
        let (rt, _) = seeded();
        read(&rt, "Facts Head", &["identity"], 100).await;
        rt.store.deny_sql_table_read("agent_name_claim", &DENIED);
        assert!(rt.store.get_agent_row("Facts Head").unwrap().is_none());

        let err = dispatch(
            &rt,
            Some("reserved:basal"),
            None,
            params("Facts Head", &["identity"]),
            100,
        )
        .await
        .unwrap_err();
        assert!(
            DENIED.load(Ordering::SeqCst) > 0,
            "resolver read was denied"
        );
        assert_eq!(err.code, "facts_store_error");
        assert!(err.message.contains("agent_name_claim"), "{err:?}");
    }

    #[tokio::test]
    async fn facts_target_resolution_keeps_absence_and_ambiguity_opaque() {
        let (rt, _) = seeded();
        for reference in ["Missing", " "] {
            let err = dispatch(
                &rt,
                Some("reserved:basal"),
                None,
                params(reference, &[]),
                100,
            )
            .await
            .unwrap_err();
            assert_eq!(err.code, "facts_target_not_granted");
            assert_eq!(err.message, "target is not granted");
        }

        let other = insert_other_agent(&rt);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("INSERT INTO agent_name_claim(agent_id,namespace_kind,namespace_key,normalized_name,display_name,claimed_at_ms) VALUES (?1,'workspace','other-workspace','facts head','Facts Head',1)", [&other]).unwrap();
        let err = dispatch(
            &rt,
            Some("reserved:basal"),
            None,
            params("Facts Head", &[]),
            100,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code, "facts_target_not_granted");
        assert_eq!(err.message, "target is not granted");
    }

    #[tokio::test]
    async fn facts_text_requires_an_explicit_request_but_never_leaks_prose() {
        let (rt, agent) = seeded();
        let mut request = params(&agent, &[]);
        request["include"] = json!(["text"]);
        let reply = dispatch(&rt, Some("reserved:basal"), None, request, 100)
            .await
            .unwrap();
        assert_eq!(
            reply["activity"]["last_assistant"]["text"]["status"],
            "unknown"
        );
        assert!(reply["activity"]["last_assistant"]["text"]["value"].is_null());
        let (rt, agent) = seeded();
        let reply = read(&rt, &agent, &["activity"], 100).await;
        assert_eq!(
            reply["activity"]["last_assistant"]["text"]["status"], "denied",
            "Basal admission alone is not a request for text"
        );
    }

    #[tokio::test]
    async fn facts_never_report_unknown_activity_as_idle() {
        let (rt, agent) = seeded();
        rt.store
            .upsert_primary_session_evidence_with_project_identity(
                "ses_facts",
                &rt.core_ctx.project_root.to_string_lossy(),
                &prefrontal_core_store::ProjectIdentitySnapshot::new(
                    (&rt.core_ctx.project_root.to_string_lossy()).to_string(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
                1,
            )
            .unwrap();
        rt.core_ctx
            .session_activity_states
            .lock()
            .unwrap()
            .insert("ses_facts".into(), ("idle", 50));
        assert_eq!(
            read(&rt, &agent, &["activity"], 100).await["activity"]["state"]["value"],
            "idle"
        );
        rt.core_ctx.session_activity_states.lock().unwrap().clear();
        let reply = read(&rt, &agent, &["activity", "attention"], 100_000).await;
        assert_eq!(reply["activity"]["state"]["status"], "unknown");
        assert!(reply["activity"]["state"]["value"].is_null());
        assert_eq!(reply["activity"]["state"]["observed_at"], Value::Null);
        assert_eq!(
            reply["activity"]["state"]["source"]["survives_restart"],
            false
        );
    }

    #[tokio::test]
    async fn facts_remote_residence_exposes_no_operator_or_local_groups() {
        let (rt, agent) = seeded();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let mut remote = rt.store.ensure_local_machine_binding().unwrap();
        remote.machine_id = "remote-fixture".into();
        remote.binding_kind = "remote".into();
        remote.pairing_state = "never_paired".into();
        rt.store.insert_machine_binding_fixture(&remote).unwrap();
        conn.execute(
            "UPDATE agent SET residence_machine_id='remote-fixture' WHERE agent_id=?1",
            [&agent],
        )
        .unwrap();
        let reply = read(&rt, &agent, &[], 100).await;
        assert_eq!(reply["home"], "remote");
        assert!(reply["identity"].is_object());
        assert!(reply["residence"].get("machine_id").is_none());
        assert!(reply["residence"].get("session_id").is_none());
        for group in ["activity", "model", "attention", "board", "inbox", "work"] {
            assert_eq!(reply[group]["status"], "unsupported");
            assert!(reply[group]["value"].is_null());
        }
    }

    #[tokio::test]
    async fn facts_activity_max_age_refuses_an_old_reading_without_erasing_it() {
        let (rt, agent) = seeded();
        let now = 1_000_000;
        rt.store
            .upsert_primary_session_evidence_with_project_identity(
                "ses_facts",
                &rt.core_ctx.project_root.to_string_lossy(),
                &prefrontal_core_store::ProjectIdentitySnapshot::new(
                    (&rt.core_ctx.project_root.to_string_lossy()).to_string(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
                1,
            )
            .unwrap();
        rt.core_ctx
            .session_activity_states
            .lock()
            .unwrap()
            .insert("ses_facts".into(), ("busy", 1));
        let mut request = params(&agent, &["activity"]);
        request["max_age_ms"] = json!(10);
        let reply = dispatch(&rt, Some("reserved:basal"), None, request, now)
            .await
            .unwrap();
        assert!(
            reply["activity"]["state"]["value"].is_null(),
            "unavailable host is unknown, not idle"
        );
        assert_eq!(
            read(&rt, &agent, &["activity"], now).await["activity"]["state"]["value"],
            "busy",
            "a request for fresh evidence does not erase the prior observation"
        );
    }
}

#[cfg(test)]
mod projection_tests {
    use super::*;

    #[tokio::test]
    async fn facts_dotted_selection_preserves_complete_freshness_envelopes() {
        let (rt, agent) = super::tests::seeded();
        let reply = super::tests::read(
            &rt,
            &agent,
            &["identity.name", "activity.state", "identity.name"],
            100,
        )
        .await;
        assert_eq!(reply["identity"].as_object().unwrap().len(), 1);
        assert_eq!(reply["activity"].as_object().unwrap().len(), 1);
        assert_eq!(reply["identity"]["name"]["as_of"], 100);
        assert_eq!(
            reply["identity"]["name"]["source"]["survives_restart"],
            true
        );
        assert_eq!(reply["activity"]["state"]["as_of"], 100);
        assert!(reply["activity"]["state"]["value"].is_null());
        let nested = super::tests::read(
            &rt,
            &agent,
            &[
                "activity.last_tool_call.name",
                "model.observed.model_id",
                "attention.quiet_window.active_now",
            ],
            100,
        )
        .await;
        assert_eq!(
            nested["activity"]["last_tool_call"]["name"]["privacy"],
            "operator"
        );
        assert_eq!(nested["model"]["observed"]["model_id"]["status"], "unknown");
        assert_eq!(
            nested["attention"]["quiet_window"]["active_now"]["value"],
            false
        );
        let invalid = crate::manager_runtime::facts_runtime::dispatch(
            &rt,
            Some("reserved:basal"),
            None,
            super::tests::params(&agent, &["identity.name.value"]),
            100,
        )
        .await
        .unwrap_err();
        assert_eq!(invalid.code, "facts_invalid_request");
    }

    #[tokio::test]
    async fn facts_store_clocks_counts_and_memory_are_not_transcript_text() {
        let (rt, agent) = super::tests::seeded();
        rt.store.observe_board_idle("ses_facts", false, 10).unwrap();
        rt.store.observe_board_idle("ses_facts", true, 20).unwrap();
        let reply =
            super::tests::read(&rt, &agent, &["board", "work", "inbox", "attention"], 100).await;
        assert_eq!(reply["board"]["last_idle_transition_at"]["value"], 20);
        assert_eq!(reply["work"]["running_workers"]["value"], 0);
        assert_eq!(reply["work"]["claimed_items"]["value"], 0);
        assert!(reply["work"]["last_child_activity_at"]["value"].is_null());
        assert_eq!(reply["inbox"]["asks_pending"]["value"], 0);
        assert_eq!(reply["attention"]["pending_fires"]["count"]["value"], 0);
    }
}

#[cfg(test)]
mod freshness_tests {
    use super::*;
    #[tokio::test]
    async fn facts_every_leaf_carries_freshness_source_and_privacy() {
        fn check(value: &Value, now: i64) -> usize {
            if value.get("status").is_some() {
                assert_eq!(value["as_of"], now);
                assert!(value.get("observed_at").is_some());
                assert!(value["source"]["kind"].is_string());
                assert!(value["source"]["ref"].is_string());
                assert!(value["source"]["survives_restart"].is_boolean());
                assert!(value["privacy"].is_string());
                if value["status"] == "unknown" || value["status"] == "denied" {
                    assert!(value["value"].is_null());
                }
                return 1;
            }
            value
                .as_object()
                .expect("fact group")
                .values()
                .map(|value| check(value, now))
                .sum()
        }
        let (rt, agent) = super::tests::seeded();
        let now = 100;
        let reply = super::tests::read(&rt, &agent, &[], now).await;
        let count: usize = GROUPS.iter().map(|group| check(&reply[*group], now)).sum();
        assert!(
            count > 30,
            "the check must visit actual facts, not an empty projection"
        );
    }
}

#[cfg(test)]
mod pending_observation_tests {
    #[tokio::test]
    async fn facts_unavailable_transcript_is_not_observed_absence_of_pending_tool() {
        let (rt, agent) = super::tests::seeded();
        let now = 1_000_000;
        let reply = super::tests::read(&rt, &agent, &["activity", "attention"], now).await;
        assert_eq!(reply["activity"]["pending_tool"]["status"], "unknown");
        assert!(reply["activity"]["pending_tool"]["value"].is_null());
        assert!(reply["attention"].get("dark_wake").is_none());
        assert!(reply["attention"].get("snooze_until").is_none());
        assert_eq!(reply["attention"]["last_nudge"]["at"]["status"], "absent");
        assert_eq!(
            reply["attention"]["quiet_window"]["start_local"]["status"],
            "absent"
        );
        assert_eq!(
            reply["attention"]["quiet_window"]["active_now"]["value"],
            false
        );
    }
}

#[cfg(test)]
mod terminal_tests {
    #[tokio::test]
    async fn facts_granted_terminal_id_does_not_read_a_reused_session() {
        let (rt, agent) = super::tests::seeded();
        rt.core_ctx
            .session_activity_states
            .lock()
            .unwrap()
            .insert("ses_facts".into(), ("busy", 50));
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=60 WHERE agent_id=?1",
            [&agent],
        )
        .unwrap();
        let reply = super::tests::read(&rt, &agent, &[], 100).await;
        assert_eq!(reply["identity"]["terminal"]["value"]["reason"], "deleted");
        assert_eq!(reply["identity"]["terminal"]["value"]["at"], 60);
        assert_eq!(reply["activity"]["status"], "unsupported");
        assert!(reply["activity"]["value"].is_null());
        assert_eq!(reply["attention"]["status"], "unsupported");
    }
}

#[cfg(test)]
mod session_scope_tests {
    use super::*;
    #[tokio::test]
    async fn facts_ambiguous_session_identity_exposes_no_session_backed_facts() {
        let (rt, agent) = super::tests::seeded();
        super::tests::seed_head(&rt, "ses_collision");
        let other = rt
            .store
            .find_live_agent_id_by_residence_session(DEFAULT_HARNESS, "ses_collision")
            .unwrap()
            .unwrap();
        let mut remote = rt.store.ensure_local_machine_binding().unwrap();
        remote.machine_id = "remote-collision".into();
        remote.binding_kind = "remote".into();
        remote.pairing_state = "never_paired".into();
        rt.store.insert_machine_binding_fixture(&remote).unwrap();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE agent SET residence_machine_id=?2,residence_address_json=?3 WHERE agent_id=?1",
            rusqlite::params![
                other,
                remote.machine_id,
                r#"{"server":"other-server","session":"ses_facts","version":1}"#
            ],
        )
        .unwrap();
        rt.core_ctx
            .session_activity_states
            .lock()
            .unwrap()
            .insert("ses_facts".into(), ("busy", 50));
        let reply = super::tests::read(&rt, &agent, &[], 100).await;
        assert_eq!(reply["identity"]["name"]["value"], "Facts Head");
        for group in ["activity", "attention", "board", "inbox", "model", "work"] {
            assert_eq!(reply[group]["status"], "unsupported");
            assert!(reply[group]["value"].is_null());
            assert_eq!(reply[group]["source"]["ref"], "session_identity_unknown");
        }
    }
}

/// The principal is supplied separately by the daemon-bound route, never decoded from the body.
pub async fn dispatch(
    runtime: &Arc<ManagerRuntime>,
    principal: Option<&str>,
    stamp: Option<&subc_protocol::scope::ScopeStamp>,
    params: Value,
    now: i64,
) -> Result<Value, ManagerOpError> {
    if principal != Some("reserved:basal") {
        return Err(error(
            "facts_caller_refused",
            "only the daemon-attested basal route may read facts",
        ));
    }
    let request: Request = serde_json::from_value(params)
        .map_err(|e| error("facts_invalid_request", e.to_string()))?;
    validate_request(&request)?;
    if let Some(stamp) = stamp {
        let attrs = &stamp.attributes;
        if !stamp.owner_authorized
            || stamp.owner != crate::scope_owner::reserved("basal")
            || attrs.flow_id.as_deref() != Some(request.flow_id.as_str())
            || attrs.flow_version != Some(request.flow_version as u64)
            || attrs.flow_install_id.as_deref().is_none_or(str::is_empty)
            || attrs.flow_code_hash.as_deref().is_none_or(str::is_empty)
        {
            return Err(error(
                "facts_caller_refused",
                "the flow scope does not match this facts request: the scope must come from Basal for an approved flow, and its flow id and version must equal the request's",
            ));
        }
    }
    // Remove the unstamped management route once Basal sends facts on the flow scope.
    runtime.agent_facts(request, now).await
}
