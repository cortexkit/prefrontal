use super::*;

pub(super) fn encode_rows(
    store: &AgentRegistryRead<'_>,
    rows: Vec<AgentRow>,
    paired: bool,
) -> Result<(Vec<Value>, Vec<Value>), RegistryOpError> {
    let probes = store
        .probe_agent_ids()
        .map_err(|error| RegistryOpError::storage(error.to_string()))?;
    let mut agents = Vec::new();
    let mut gone = Vec::new();
    for row in rows {
        if let Some(terminal) = &row.terminal {
            gone.push(json!({
                "agent_id": row.agent_id,
                "gone": encode_gone(&terminal_gone(terminal)),
            }));
        } else {
            let mut agent = read::encode_digest(store, &row, paired)?;
            if probes.contains(&row.agent_id) {
                agent["probe"] = json!(true);
            }
            agents.push(agent);
        }
    }
    Ok((agents, gone))
}
