//! Flow-only reads of immutable digest delivery notices.
use prefrontal_core_store::{digest_events::EVENT_NAME, AlfonsoCoreStore};
use serde::Deserialize;
use serde_json::Value;
use subc_protocol::{scope::ScopeStamp, ErrorBody, Principal};

pub const OP: &str = "events_get";
pub const REFUSED: &str = "events_get_carrier_refused";

fn refused() -> ErrorBody {
    ErrorBody::new(
        REFUSED,
        "event is available only to Basal acting for its named flow",
    )
}

pub fn reader_flow<'a>(
    principal: Option<&Principal>,
    scope: Option<&'a ScopeStamp>,
) -> Result<&'a str, ErrorBody> {
    if !matches!(principal, Some(Principal::Reserved { module_id }) if module_id == "basal") {
        return Err(refused());
    }
    scope
        .and_then(|scope| scope.attributes.flow_id.as_deref())
        .filter(|flow| !flow.is_empty())
        .ok_or_else(refused)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    event_key: String,
    event_name: String,
}

pub fn dispatch(
    store: &AlfonsoCoreStore,
    principal: Option<&Principal>,
    scope: Option<&ScopeStamp>,
    params: Value,
) -> Result<Value, ErrorBody> {
    let flow_id = reader_flow(principal, scope)?;
    let request: Request = serde_json::from_value(params)
        .map_err(|error| ErrorBody::new("invalid_request", error.to_string()))?;
    if request.event_key.len() != 64
        || !request
            .event_key
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(ErrorBody::new(
            "invalid_request",
            "event_key must be 64 lowercase hex characters",
        ));
    }
    if request.event_name != EVENT_NAME {
        return Err(refused());
    }
    let event = store
        .digest_delivered_event(&request.event_key, flow_id)
        .map_err(|error| ErrorBody::new("store_error", error.to_string()))?
        .ok_or_else(refused)?;
    serde_json::to_value(event).map_err(|error| ErrorBody::new("store_error", error.to_string()))
}
