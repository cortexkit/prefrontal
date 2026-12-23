use super::{store_err, OpError, SharedStore, Value};

pub(super) fn attach_inbox_sender_names(
    store: &SharedStore,
    messages: &mut Value,
) -> Result<(), OpError> {
    let messages = messages.as_array_mut().unwrap();
    let ids: Vec<_> = messages
        .iter()
        .map(|message| message["id"].as_str().unwrap_or_default())
        .collect();
    let names = store
        .inbox_sender_names(&ids)
        .map_err(|error| store_err(error.to_string()))?;
    for message in messages {
        if let Some((agent_id, name)) = names.get(message["id"].as_str().unwrap_or_default()) {
            message["fromAgentID"] = Value::from(agent_id.as_str());
            message["fromRegistryName"] = Value::from(name.as_str());
            message["fromName"] = Value::from(name.as_str());
        }
    }
    Ok(())
}
