//! Add refusal causes after dispatch so early services and ordinary handlers
//! use the same mapping, without changing the model-facing replies.

use super::{operations::Op, DecodedRequest, HandlerOutcome, RouteContext};
use prefrontal_base::{cause_answer, flow_relay::BASAL_MODULE_ID};
use prefrontal_core::causes::{refusals, Causes, StaticCauseDefinition};
use serde_json::Value;
use subc_protocol::manifest::ManagementOperationKind;

mod rows;
#[cfg(test)]
mod tests;

/// Named by an app in the `clientFeatures` of a request: it reads causes in the refusal.
const CLIENT_FEATURE: &str = "causes/v1";

/// The operation whose refusals get causes, if this request's do. The app's word that it
/// reads them is taken off the request here, so it is never a parameter of the operation:
/// strict requests stay strict, and a retry is the same request with or without it.
pub(crate) fn app_operation(
    request: &mut DecodedRequest,
    route: Option<&RouteContext>,
) -> Option<&'static str> {
    let DecodedRequest::Management(Ok(envelope)) = request else {
        return None;
    };
    if !crate::operator_app_authority::operator_app(route) {
        return None;
    }
    let row = Op::from_name(&envelope.method)?.row();
    if !row.published || !matches!(row.kind, ManagementOperationKind::Mutate) {
        return None;
    }
    let reads = take_client_feature(&mut envelope.params);
    (reads || !only_when_asked(row.name)).then_some(row.name)
}

/// Alfonso 0.2.1 and 0.2.2 read the refusals of these operations by their exact members
/// and take one with an addition for damaged.
fn only_when_asked(operation: &str) -> bool {
    operation.starts_with("persona.")
}

fn take_client_feature(params: &mut Value) -> bool {
    let Some(features) = params
        .get_mut("clientFeatures")
        .and_then(Value::as_array_mut)
    else {
        return false;
    };
    let before = features.len();
    features.retain(|feature| feature != CLIENT_FEATURE);
    let named = features.len() < before;
    if named && features.is_empty() {
        if let Some(params) = params.as_object_mut() {
            params.remove("clientFeatures");
        }
    }
    named
}

#[cfg(test)]
pub(crate) fn is_changing(operation: &str) -> bool {
    Op::from_name(operation).is_some_and(|op| {
        op.row().published && matches!(op.row().kind, ManagementOperationKind::Mutate)
    })
}

fn row(operation: &str, code: &str) -> Option<(StaticCauseDefinition, &'static str)> {
    fn find(key: &str) -> Option<(StaticCauseDefinition, &'static str)> {
        let index = rows::ROWS.binary_search_by(|row| row.0.cmp(key)).ok()?;
        let (_, definition, started) = rows::ROWS[index];
        Some((definition, started))
    }
    find(&format!("{operation}:{code}"))
        .or_else(|| {
            let (family, _) = operation.split_once('.')?;
            find(&format!("{family}:{code}"))
        })
        .or_else(|| {
            (operation.starts_with("review.") && code == "too_large")
                .then(|| find("review_note:too_large"))
                .flatten()
        })
        .or_else(|| find(code))
}

fn detail_causes(operation: &str, code: &str, detail: &Value) -> Option<Causes> {
    if operation.starts_with("rooms.") && detail["reason"] == "probe_room_mix" {
        return None;
    }
    let (definition, started) = if code == "placement_taken" && detail["holder_unfinished"] == true
    {
        row("placement_taken", "unfinished")?
    } else if code == "persona_capability_unserved" && detail["capability_source"] == "persona_part"
    {
        (refusals::personas::PERSONA_PART_MISSING, "no")
    } else {
        row(operation, code)?
    };
    use refusals::rooms::*;
    let definition = match definition.code {
        "meeting_not_started"
            if !matches!(detail["room_state"].as_str(), Some("convened" | "starting")) =>
        {
            ROOM_BUSY
        }
        "room_member_stays" if detail["who"].is_null() => ROOM_MEMBERS_ONLY_HERE,
        "room_fonso_place_unknown" if detail["delivery_code"] == "residence_unavailable" => {
            ROOM_FONSO_HAS_NO_CHAT
        }
        _ => definition,
    };
    // The detail of a missing persona dependency names it as `package`.
    let package = detail["package"]
        .as_str()
        .filter(|_| code == "persona_dependency_missing")
        .map(|package| serde_json::json!({ "part": package }));
    let facts = package.as_ref().unwrap_or(detail);
    let local =
        cause_answer::for_answer([refusals::from_facts(definition, started.into(), facts)])?;
    let origin_module = if code == "flow_change_refused" {
        Some(BASAL_MODULE_ID)
    } else {
        detail["refusing_module"].as_str()
    };
    if let Some(module) = origin_module {
        let origin = Causes::from_detail(detail);
        Some(Causes::pass_on(
            local.first().clone(),
            origin.as_ref(),
            module,
        ))
    } else {
        Some(local)
    }
}

fn decorate(operation: &str, code: &str, detail: &mut Value) -> bool {
    // A non-object legacy detail has no slot for causes; keep it verbatim.
    if !detail.is_null() && !detail.is_object() {
        return false;
    }
    let Some(causes) = detail_causes(operation, code, detail) else {
        return false;
    };
    *detail = causes.add_to_detail(Some(std::mem::take(detail)));
    true
}

pub(crate) fn add(operation: &str, outcome: HandlerOutcome) -> HandlerOutcome {
    match outcome {
        HandlerOutcome::Error { code, message } => {
            let mut detail = Value::Null;
            if decorate(operation, &code, &mut detail) {
                HandlerOutcome::ErrorWithDetail {
                    code,
                    message,
                    detail,
                }
            } else {
                HandlerOutcome::Error { code, message }
            }
        }
        HandlerOutcome::ErrorWithDetail {
            code,
            message,
            mut detail,
        } => {
            decorate(operation, &code, &mut detail);
            HandlerOutcome::ErrorWithDetail {
                code,
                message,
                detail,
            }
        }
        HandlerOutcome::Response(body) => {
            let decorated = decorate_result(operation, &body);
            HandlerOutcome::Response(decorated.unwrap_or(body))
        }
        outcome => outcome,
    }
}

fn decorate_result(operation: &str, body: &[u8]) -> Option<Vec<u8>> {
    let mut envelope: Value = serde_json::from_slice(body).ok()?;
    let result = envelope.get_mut("result")?;
    // Older actions, such as answering an ask, return a refusal inside their
    // result rather than in a management error frame.
    let error = if result["error"].is_object() {
        result.get_mut("error")?
    } else if result["ok"] == false
        || result["state"] == "refused"
        || result["status"] == "refused"
        || (operation == "agent.hire" && result["state"] == "failed")
    {
        result
    } else {
        return None;
    };
    let code = error["code"].as_str()?;
    if operation == "agent.hire"
        && error["state"] == "failed"
        && matches!(error["step"].as_str(), Some("d" | "e"))
    {
        let cause = prefrontal_base::agent_hire::start_status::start_cause(
            code,
            false,
            error["program"]["id"].as_str(),
        );
        error["causes"] = serde_json::to_value(cause_answer::for_answer([cause])?).ok()?;
    } else if error["detail"].is_object() {
        let mut detail = error["detail"].clone();
        if !decorate(operation, code, &mut detail) {
            return None;
        }
        error["detail"] = detail;
    } else {
        let causes = detail_causes(operation, code, error)?;
        error["causes"] = serde_json::to_value(causes).ok()?;
    }
    serde_json::to_vec(&envelope).ok()
}
