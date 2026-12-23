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
    /// The person added the access a refused call of the agent's needed.
    AccessAdded,
    /// The person decided against adding that access.
    AccessDeclined,
}

/// The request for more access that the person answered.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PluginAccessRequest {
    pub id: String,
    /// The names of the permissions, without unusable ones.
    pub permissions: Vec<String>,
}

const MAX_REQUEST_ID_BYTES: usize = 200;
const MAX_PERMISSIONS: usize = 20;
const MAX_PERMISSION_BYTES: usize = 128;

#[derive(Debug, Deserialize)]
struct Body {
    agent_id: String,
    package: String,
    state: PluginAccessState,
    cause: Option<PluginAccessCause>,
    grant_instance: Option<String>,
    title: Option<String>,
    summary: Option<String>,
    // Kept as raw values because the causes that don't use them ignore them,
    // whatever they hold.
    request_id: Option<Value>,
    permissions: Option<Value>,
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
    /// Set exactly for `AccessAdded` and `AccessDeclined`.
    pub request: Option<PluginAccessRequest>,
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
            Some(
                PluginAccessCause::Granted
                | PluginAccessCause::ToolsChanged
                | PluginAccessCause::AccessAdded
                | PluginAccessCause::AccessDeclined,
            ),
            PluginAccessState::Granted,
            true,
        )
        | (Some(PluginAccessCause::Revoked), PluginAccessState::None, true) => true,
        _ => false,
    };
    if body.agent_id != agent || body.package != package || !consistent {
        return Err(ReadFailure::Permanent);
    }
    let request = match body.cause {
        Some(PluginAccessCause::AccessAdded | PluginAccessCause::AccessDeclined) => {
            Some(PluginAccessRequest {
                id: body
                    .request_id
                    .as_ref()
                    .and_then(Value::as_str)
                    .filter(|id| valid_request_id(id))
                    .ok_or(ReadFailure::Permanent)?
                    .to_owned(),
                permissions: usable_permissions(body.permissions.as_ref()),
            })
        }
        _ => None,
    };
    Ok(PluginAccessChange {
        agent_id: body.agent_id,
        package: body.package,
        state: body.state,
        cause: body.cause,
        grant_instance: body.grant_instance,
        title: body.title,
        summary: body.summary,
        request,
        message_id: message_id.to_owned(),
    })
}

fn valid_request_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_REQUEST_ID_BYTES
        && !id.contains(|c: char| c.is_whitespace() || c.is_control())
}

/// A name is an OAuth scope, or the words of a choice on the service's own page,
/// such as "Triage Issues". Service Connections takes such words from its own
/// list and vouches for them. The names are shown to a model between backticks,
/// so this rule keeps a name from closing them or starting a new line: it allows
/// the characters of an OAuth `scope-token` (RFC 6749, section 3.3) except the
/// backtick, and single spaces inside the name. An unusable name doesn't make
/// the person's answer unusable.
fn usable_permissions(permissions: Option<&Value>) -> Vec<String> {
    let usable = |name: &&str| {
        (1..=MAX_PERMISSION_BYTES).contains(&name.len())
            && name.split(' ').all(|word| !word.is_empty())
            && name
                .bytes()
                .all(|b| matches!(b, b' ' | 0x21 | 0x23..=0x5b | 0x5d..=0x7e) && b != b'`')
    };
    permissions
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .take(MAX_PERMISSIONS)
        .filter_map(Value::as_str)
        .filter(usable)
        .map(str::to_owned)
        .collect()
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
