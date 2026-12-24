use super::*;

pub fn is_identity_read(method: &str) -> bool {
    matches!(
        method,
        OP_RESOLVE
            | OP_RESOLVE_NAME
            | OP_LIST
            | OP_AVATAR_READ
            | OP_GITHUB_IDENTITY
            | OP_PEER_ROSTER
    )
}

pub fn dispatch_identity_read(
    method: &str,
    params: Value,
    store: &AlfonsoCoreStore,
) -> Result<Value, RegistryOpError> {
    store
        .with_agent_registry_read(|read| {
            let state = read
                .cutover_state()
                .map_err(|error| store_error(error.to_string()))?;
            // Before activation the roster predicate and activated-only list must
            // not present an applied checkpoint as evidence of readiness.
            let activation_predicate = state != Some(CutoverState::Active)
                && (method == OP_PEER_ROSTER
                    || method == OP_LIST && params.get("activated_only") == Some(&json!(true)));
            if state.is_none() || activation_predicate {
                return project(method, params, read, false);
            }
            if matches!(
                state,
                Some(CutoverState::AwaitingImport | CutoverState::ImportCommitted)
            ) {
                return Err(RegistryOpError::new(
                    "registry_not_activated",
                    format!(
                        "agent registry replica not ready: {}",
                        serde_json::to_value(state)
                            .unwrap()
                            .as_str()
                            .unwrap_or("unknown")
                    ),
                ));
            }

            let mut reply = project(method, params, read, true).map_err(|error| {
                if error.code == "transient_storage_failure" {
                    store_error(error.message)
                } else {
                    error
                }
            })?;
            let pair = read
                .applied_pair()
                .map_err(|error| store_error(error.to_string()))?
                .ok_or_else(|| store_error("committed replica has no checkpoint"))?;
            reply["incarnation"] = json!(pair.incarnation);
            reply["generation"] = json!(pair.generation);
            Ok(reply)
        })
        .map_err(|error| store_error(error.to_string()))?
}

/// A storage failure while reading the replica's state, or while building a
/// reply that is paired with the replica's applied checkpoint (it carries that
/// checkpoint's `incarnation` and `generation`). Callers of these reads, Basal
/// among them, recognize a storage failure by the `store_error` code, so these
/// reads keep it rather than `transient_storage_failure`, which the registry's
/// other operations use. Replies served before the replica is active carry no
/// checkpoint and keep the codes the registry gives them.
fn store_error(message: impl Into<String>) -> RegistryOpError {
    RegistryOpError::new("store_error", message)
}

pub(super) fn dispatch_unpaired(
    method: &str,
    params: Value,
    store: &AlfonsoCoreStore,
) -> Result<Value, RegistryOpError> {
    store
        .with_agent_registry_read(|read| project(method, params, read, false))
        .map_err(|error| RegistryOpError::storage(error.to_string()))?
}

pub(super) fn encode_digest(
    read: &AgentRegistryRead<'_>,
    row: &AgentRow,
    paired: bool,
) -> Result<Value, RegistryOpError> {
    let mut digest = encode_agent_digest_with_reachability(
        row,
        reachability(row, |id| read.get_machine_binding(id))?,
    )?;
    if paired {
        digest["agent_generation"] = json!(row.generation);
    }
    Ok(digest)
}

fn project(
    method: &str,
    params: Value,
    read: &AgentRegistryRead<'_>,
    paired: bool,
) -> Result<Value, RegistryOpError> {
    match method {
        OP_RESOLVE_NAME => {
            let request: ResolveNameRequest = decode(params, method, &[])?;
            resolve_name(read, &request, paired)
        }
        OP_RESOLVE => {
            let request: ResolveRequest = decode(params, method, &[])?;
            match read
                .resolve_agent(&request.agent_id)
                .map_err(registry_error)?
            {
                ResolveAgent::Live(row) => {
                    Ok(json!({ "agent": encode_digest(read, &row, paired)? }))
                }
                ResolveAgent::Gone(gone) => Ok(json!({ "gone": encode_gone(&gone) })),
                ResolveAgent::NotFound => Err(RegistryOpError::new(
                    "unknown_agent",
                    format!("unknown agent {}", request.agent_id),
                )),
            }
        }
        OP_LIST => list(params, read, paired),
        OP_AVATAR_READ => avatars(params, read),
        OP_GITHUB_IDENTITY => {
            let request: GithubIdentityRequest = decode(params, method, &[])?;
            let row = require_live_agent(
                read.resolve_agent(&request.agent_id)
                    .map_err(registry_error)?,
                &request.agent_id,
            )?;
            // Reading the stored GitHub identity is allowed for roster, phone, and peer
            // displays. Changing it is privileged, so read and write use different access rules.
            let mut reply = Map::new();
            reply.insert("github_identity".to_owned(), json!(row.github_identity));
            if let Some(project_id) = row.project_id {
                reply.insert("projectId".to_owned(), json!(project_id));
            }
            if paired {
                reply.insert("agent_generation".to_owned(), json!(row.generation));
            }
            Ok(Value::Object(reply))
        }
        OP_PEER_ROSTER => peer_roster(params, read),
        _ => unreachable!("not an identity read: {method}"),
    }
}

fn list(
    params: Value,
    read: &AgentRegistryRead<'_>,
    paired: bool,
) -> Result<Value, RegistryOpError> {
    let request: ListRequest = decode(
        params,
        OP_LIST,
        &["/role", "/project_id", "/workspace_id", "/cursor", "/limit"],
    )?;
    let limit = request.limit.unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(RegistryOpError::new(
            "invalid_cursor",
            "limit must be an integer from 1 through 200",
        ));
    }
    if request.cursor.as_deref() == Some("") {
        return Err(RegistryOpError::new(
            "invalid_cursor",
            "cursor must not be empty",
        ));
    }
    let project_id = request
        .project_id
        .as_deref()
        .map(validate_project_id)
        .transpose()
        .map_err(|_| RegistryOpError::invalid("invalid project_id filter"))?;
    let workspace_id = request
        .workspace_id
        .as_deref()
        .map(validate_workspace_id)
        .transpose()
        .map_err(|_| RegistryOpError::invalid("invalid workspace_id filter"))?;
    if request.activated_only && !read.activation_marker_exists().map_err(registry_error)? {
        return Ok(json!({ "agents": [] }));
    }
    let page = read
        .list_agents(&AgentListFilter {
            role: request.role.map(Into::into),
            project_id,
            workspace_id,
            include_gone: request.include_gone,
            after_agent_id: request.cursor,
            limit: limit as usize,
        })
        .map_err(registry_error)?;
    let (agents, gone) = agent_list::encode_rows(read, page.rows, paired)?;
    let mut reply = Map::new();
    reply.insert("agents".to_owned(), Value::Array(agents));
    if !gone.is_empty() {
        reply.insert("gone".to_owned(), Value::Array(gone));
    }
    if let Some(next_cursor) = page.next_cursor {
        reply.insert("next_cursor".to_owned(), json!(next_cursor));
    }
    Ok(Value::Object(reply))
}

fn avatars(params: Value, read: &AgentRegistryRead<'_>) -> Result<Value, RegistryOpError> {
    let request: AvatarReadRequest = decode(params, OP_AVATAR_READ, &[])?;
    if !(1..=64).contains(&request.agent_ids.len()) {
        return Err(RegistryOpError::invalid(
            "agent.avatar_read agentIds must contain 1..=64 entries",
        ));
    }
    if let Some((index, _)) = request
        .agent_ids
        .iter()
        .enumerate()
        .find(|(_, id)| id.is_empty())
    {
        return Err(RegistryOpError::invalid(format!(
            "agent.avatar_read agentIds[{index}] must be non-empty"
        )));
    }
    let mut avatars = Vec::new();
    for agent_id in request.agent_ids {
        if let Some(avatar) = read.get_agent_avatar(&agent_id).map_err(registry_error)? {
            avatars.push(AvatarReadRow {
                agent_id,
                genome: avatar.genome,
                avatar_type: avatar.avatar_type,
                version: avatar.version,
            });
        }
    }
    Ok(json!({ "avatars": avatars }))
}

fn peer_roster(params: Value, read: &AgentRegistryRead<'_>) -> Result<Value, RegistryOpError> {
    let request: PeerRosterRequest = decode(params, OP_PEER_ROSTER, &[])?;
    let workspace_id = validate_workspace_id(&request.workspace_id)
        .map_err(|_| RegistryOpError::invalid("invalid workspace_id"))?;
    if !read.activation_marker_exists().map_err(registry_error)? {
        let state = read
            .cutover_state()
            .map_err(|error| RegistryOpError::storage(error.to_string()))?;
        return Err(registry_inactive(state));
    }
    let placement = read
        .agent_placement_snapshot()
        .map_err(|error| unavailable_workspace_membership(error.to_string()))?
        .ok_or_else(|| unavailable_workspace_membership("placement has never been populated"))?;
    let enumeration = crate::projects_consumer::placement_enumeration(placement);
    let roster = workspace_roster_from_enumeration(
        |filter| read.list_agents(filter),
        workspace_id,
        &enumeration,
    )?;
    let peers = roster
        .agents
        .iter()
        .map(|row| encode_peer(read, row))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(json!({ "peers": peers }))
}
