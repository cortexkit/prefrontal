use super::{verified_inline_params, EventCursor, ReadFailure};
use serde::Deserialize;
use serde_json::Value;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum PluginAccessState {
    Granted,
    #[serde(alias = "revoked", alias = "off")]
    None,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum PluginAccessCause {
    Granted,
    Revoked,
    ToolsChanged,
}

#[derive(Debug, Deserialize)]
struct Body {
    agent_id: String,
    package: String,
    state: PluginAccessState,
    cause: Option<PluginAccessCause>,
    grant_instance: Option<String>,
    title: Option<String>,
    summary: Option<String>,
}

#[derive(Debug)]
pub struct PluginAccessChange {
    pub agent_id: String,
    pub package: String,
    pub state: PluginAccessState,
    pub cause: Option<PluginAccessCause>,
    pub grant_instance: Option<String>,
    pub title: Option<String>,
    pub summary: Option<String>,
    pub message_id: String,
}

pub(super) fn read<C: EventCursor>(cursor: &C) -> Result<PluginAccessChange, ReadFailure> {
    let required = |key| {
        cursor
            .single_header(key)
            .filter(|value| {
                !value.is_empty() && !value.contains(|c: char| c.is_whitespace() || c.is_control())
            })
            .ok_or(ReadFailure::Permanent)
    };
    let agent = required("agent")?;
    let package = required("package")?;
    let message_id = required("Nats-Msg-Id")?;
    if super::super::tokens::validate_agent(agent).is_err() || !valid_package(package) {
        return Err(ReadFailure::Permanent);
    }
    let params =
        verified_inline_params(cursor.payload(), cursor.single_header("Ck-Content-Digest"))?;
    if params
        .get("grant_instance")
        .is_some_and(|value| !value.as_str().is_some_and(|value| !value.is_empty()))
    {
        return Err(ReadFailure::Permanent);
    }
    if params.get("cause").is_some_and(Value::is_null) {
        return Err(ReadFailure::Permanent);
    }
    let body: Body = serde_json::from_value(params).map_err(|_| ReadFailure::Permanent)?;
    let consistent = match (body.cause, body.state, body.grant_instance.is_some()) {
        (None, _, false) => true,
        (
            Some(PluginAccessCause::Granted | PluginAccessCause::ToolsChanged),
            PluginAccessState::Granted,
            true,
        )
        | (Some(PluginAccessCause::Revoked), PluginAccessState::None, true) => true,
        _ => false,
    };
    if body.agent_id != agent || body.package != package || !consistent {
        return Err(ReadFailure::Permanent);
    }
    Ok(PluginAccessChange {
        agent_id: body.agent_id,
        package: body.package,
        state: body.state,
        cause: body.cause,
        grant_instance: body.grant_instance,
        title: body.title,
        summary: body.summary,
        message_id: message_id.to_owned(),
    })
}

fn valid_package(package: &str) -> bool {
    let component = |value: &str| {
        !value.is_empty()
            && !value.starts_with(['.', '_'])
            && value
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"-_.".contains(&b))
    };
    if let Some(scoped) = package.strip_prefix('@') {
        scoped
            .split_once('/')
            .is_some_and(|(scope, name)| component(scope) && component(name))
    } else {
        component(package)
    }
}
