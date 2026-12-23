use super::*;
use crate::flow_approvals::RevokedInstalls;
use prefrontal_core_store::flow_install::FlowSinkAuthority;
use subc_protocol::scope::ScopeStamp;

pub(super) struct Metadata {
    install_id: Option<String>,
    code_hash: Option<String>,
    agent_id: Option<String>,
    nested: bool,
    pub(super) audience: Option<BoardAudience>,
}

pub(super) struct FlowIdentity {
    pub(super) basal_owned_scope: bool,
    install_id: String,
    code_hash: String,
    pub(super) agent_id: Option<String>,
}

pub(super) enum BoardAudience {
    Agents(Vec<String>),
    All,
}

pub(super) fn typed(code: &'static str) -> SinkError {
    if code == "sink_revocations_unavailable" {
        // Basal retries this code as a sink request that committed no write.
        return SinkError {
            code: "sink_store_failed",
            message: "prefrontal has not loaded the list of revoked flow installs yet; nothing was written, retry".into(),
            detail: Some(json!({"reason":code})),
        };
    }
    let message = match code {
        "sink_identity_invalid" => "flow_install_id, code_hash and agent_id must be strings",
        "sink_board_audience_invalid" => "audience must be {\"agents\": [agent ids]} or {\"all\": true}",
        "sink_board_audience_required" => "after the switch to Basal, board.read must name its audience",
        "sink_flow_stamp_required" => "this call must arrive under the run's flow scope, with flow id, version and code hash on the stamp",
        "sink_flow_stamp_mismatch" => "the body's flow identity differs from the flow scope's stamp",
        "sink_install_id_required" => "the flow scope's stamp carries no install id",
        "sink_install_revoked" => "this flow install is revoked; nothing was written",
        "board_read_target_not_granted" => "that agent's board is outside this flow's audience",
        "sink_flow_retired" => "This built-in flow copy was replaced by its catalog edition and can no longer act for this Fonso.",
        _ => "the flow call was refused",
    };
    SinkError {
        code,
        message: message.into(),
        detail: None,
    }
}

impl Metadata {
    /// Remove only the newly supported members before decoding the old strict
    /// bodies. Leaving them out of the receipt hash lets Basal retry a sink
    /// call with the extra identity fields without changing its receipt key.
    pub(super) fn take(method: &str, params: &mut Value) -> Result<Self, SinkError> {
        let parse = |value: Option<Value>| -> Result<Option<String>, SinkError> {
            match value {
                None => Ok(None),
                Some(Value::String(text)) => Ok(Some(text)),
                _ => Err(typed("sink_identity_invalid")),
            }
        };
        let take = |value: &mut Value, key| value.as_object_mut().and_then(|obj| obj.remove(key));
        let audience = if method == BOARD_READ_OP {
            match take(params, "audience") {
                None | Some(Value::Null) => None,
                Some(Value::Object(mut object)) if object.len() == 1 => {
                    if object.remove("all") == Some(Value::Bool(true)) {
                        Some(BoardAudience::All)
                    } else if let Some(agents) = object.remove("agents") {
                        let agents: Vec<String> = serde_json::from_value(agents)
                            .map_err(|_| typed("sink_board_audience_invalid"))?;
                        if agents.iter().any(|agent| agent.is_empty()) {
                            return Err(typed("sink_board_audience_invalid"));
                        }
                        Some(BoardAudience::Agents(agents))
                    } else {
                        return Err(typed("sink_board_audience_invalid"));
                    }
                }
                _ => return Err(typed("sink_board_audience_invalid")),
            }
        } else {
            None
        };
        let nested = handles_board(method)
            || method == ROOM_POST_OP
            || method == crate::flow_wait_resolve::OP
            || method == crate::work_unsettled::OP
            || crate::flow_notice::handles(method);
        let scope = if nested {
            params.get_mut("stamp")
        } else {
            Some(params)
        };
        let (install_id, code_hash, agent_id) = if let Some(scope) = scope {
            let code_hash = if nested {
                scope.get("code_hash").cloned()
            } else {
                take(scope, "code_hash")
            };
            (
                parse(take(scope, "flow_install_id"))?,
                parse(code_hash)?,
                parse(take(scope, "agent_id"))?,
            )
        } else {
            (None, None, None)
        };
        Ok(Self {
            install_id,
            code_hash,
            agent_id,
            nested,
            audience,
        })
    }

    pub(super) fn bind(
        &self,
        stamp: Option<&ScopeStamp>,
        params: &mut Value,
    ) -> Result<FlowIdentity, SinkError> {
        let mismatch = || typed("sink_flow_stamp_mismatch");
        let (identity, flow, version) = FlowIdentity::from_stamp(stamp)?;
        if self
            .install_id
            .as_deref()
            .is_some_and(|id| id != identity.install_id)
            || self
                .code_hash
                .as_deref()
                .is_some_and(|body_hash| body_hash != identity.code_hash)
            || self.agent_id != identity.agent_id
        {
            return Err(mismatch());
        }
        let body = if self.nested {
            let fields = params.as_object_mut().ok_or_else(mismatch)?;
            fields.entry("stamp").or_insert_with(|| json!({}))
        } else {
            params
        };
        let fields = body.as_object_mut().ok_or_else(mismatch)?;
        if fields
            .get("flow_id")
            .is_some_and(|value| value.as_str() != Some(flow))
            || fields
                .get("flow_version")
                .is_some_and(|value| value.as_u64() != Some(version))
        {
            return Err(mismatch());
        }
        fields.insert("flow_id".into(), json!(flow));
        fields.insert("flow_version".into(), json!(version));
        if self.nested {
            fields.insert("code_hash".into(), json!(identity.code_hash));
        }
        Ok(identity)
    }
}

impl FlowIdentity {
    pub(super) fn from_stamp(stamp: Option<&ScopeStamp>) -> Result<(Self, &str, u64), SinkError> {
        let missing = || typed("sink_flow_stamp_required");
        let stamp = stamp.ok_or_else(missing)?;
        let attrs = &stamp.attributes;
        let flow = attrs
            .flow_id
            .as_deref()
            .filter(|id| !id.is_empty())
            .ok_or_else(missing)?;
        let version = attrs
            .flow_version
            .filter(|v| *v > 0 && *v <= i64::MAX as u64)
            .ok_or_else(missing)?;
        let install_id = attrs
            .flow_install_id
            .as_deref()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| typed("sink_install_id_required"))?;
        let hash = attrs
            .flow_code_hash
            .as_deref()
            .filter(|hash| {
                hash.len() == 64
                    && hash
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
            .ok_or_else(missing)?;
        let identity = Self {
            basal_owned_scope: stamp.owner_authorized
                && stamp.owner == crate::scope_owner::reserved("basal"),
            install_id: install_id.into(),
            code_hash: hash.into(),
            agent_id: attrs.agent_id.clone(),
        };
        Ok((identity, flow, version))
    }

    pub(super) fn with_authority<T>(
        &self,
        revoked: &RevokedInstalls,
        is_write: bool,
        write: impl FnOnce(FlowSinkAuthority<'_>) -> Result<T, SinkError>,
    ) -> Result<T, SinkError> {
        revoked
            .while_unrevoked(Some(&self.install_id), is_write, || {
                write(FlowSinkAuthority::Basal {
                    agent_id: self.agent_id.as_deref(),
                    code_hash: Some(&self.code_hash),
                    basal_owned_scope: self.basal_owned_scope,
                })
            })
            .map_err(typed)?
    }
}

pub(super) fn read_board(
    store: &AlfonsoCoreStore,
    params: Value,
    audience: Option<&BoardAudience>,
    authority: FlowSinkAuthority<'_>,
    now: u64,
) -> Result<Value, SinkError> {
    let audience = audience.ok_or_else(|| typed("sink_board_audience_required"))?;
    let request: BoardReadRequest = decode(params)?;
    request.validate()?;
    let FlowSinkAuthority::Basal { agent_id, .. } = authority;
    if let Some(agent) = agent_id {
        if store
            .is_retired_swe_head_board_reader(agent, &request.stamp.flow_id)
            .map_err(board_storage_error)?
        {
            return Err(typed("sink_flow_retired"));
        }
    }
    if let Some(agent) = &request.agent {
        let agent = store
            .flow_install_resolve_agent(agent)
            .map_err(|_| typed("board_read_target_not_granted"))?;
        if matches!(audience, BoardAudience::Agents(ids) if !ids.contains(&agent)) {
            return Err(typed("board_read_target_not_granted"));
        }
        return store
            .read_flow_board_with_authority(
                &request.stamp,
                &agent,
                now.min(i64::MAX as u64) as i64,
                authority,
            )
            .map(|(board, _)| board)
            .map_err(Into::into);
    }
    let agents = match audience {
        BoardAudience::Agents(ids) => ids.iter().cloned().collect(),
        BoardAudience::All => store
            .flow_board_agents()
            .map_err(board_storage_error)?
            .into_iter()
            .collect(),
    };
    render_board_page(store, request, now, agents, authority, |_, _| false)
}
