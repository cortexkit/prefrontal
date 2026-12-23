use std::path::Path;

use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::{operator_app_authority, RouteContext};

/// Releasing a held room skips its damaged message for everyone; the person using the apps decides.
pub(crate) const RELEASE_HELD_OPERATOR_ONLY: &str =
    "Only the person, from the Alfonso apps, can release a room held on a damaged message.";
pub(crate) const REPAIR_OPERATOR_ONLY: &str =
    "Only the person, from the Alfonso apps, can repair a damaged room.";
pub(crate) const DISMISS_REJECTED_OPERATOR_ONLY: &str =
    "Only the person, from the Alfonso apps, can dismiss a refused room write.";
pub(crate) const DISMISS_REJECTED_INVALID_PARAMS: &str =
    "rooms.dismiss_rejected needs roomId and sendId, both non-empty strings.";

pub(super) fn is_observer_op(method: &str) -> bool {
    matches!(
        method,
        "rooms.read_for_user"
            | "rooms.list_for_user"
            | "rooms.mark_read"
            | "rooms.release_held"
            | "rooms.repair"
            | "rooms.dismiss_rejected"
    )
}

/// Stamp only route-attested operator identity. Returns whether the caller is
/// the operator and whether dispatch must also take the caller's session from the route.
pub(super) fn stamp_operator_caller(
    method: &str,
    params: &mut Value,
    route: Option<&RouteContext>,
) -> Result<(bool, bool), ErrorBody> {
    let observer = is_observer_op(method);
    let operator = operator_app_authority::operator_route(route);
    // Room participation trusts the route's attestation, not identity fields
    // supplied by the caller. Strip those fields before stamping the operator.
    if let Some(object) = params.as_object_mut() {
        object.remove("callerOperatorAuthenticated");
        object.remove("callerOperatorDevice");
        object.remove("callerOperatorName");
        if operator
            && (observer
                || matches!(
                    method,
                    "rooms.post"
                        | "rooms.create"
                        | "rooms.join"
                        | "rooms.leave"
                        | "rooms.adjourn"
                        | "rooms.signal"
                        | "rooms.ack"
                        | "rooms.invite"
                        | "rooms.remove"
                        | "rooms.list"
                ))
        {
            let route = route.expect("operator route");
            object.insert("callerOperatorAuthenticated".into(), json!(true));
            object.insert(
                "callerDirectory".into(),
                // An empty directory leaves the room member with no saved route.
                json!(route
                    .caller_project_from_stamp_or_unstamped_route()
                    .folder
                    .unwrap_or(Path::new(""))),
            );
            // Audit rows record the attested device, never its claimed harness.
            let device_harness = if route.fed_operator {
                route.harness.as_str()
            } else {
                operator_app_authority::LOCAL_DESKTOP_OPERATOR
            };
            object.insert(
                "callerOperatorDevice".into(),
                json!({"harness": device_harness, "sessionId": route.session}),
            );
        }
    }
    if observer && !operator {
        return Err(match method {
            "rooms.release_held" => {
                ErrorBody::new("operator_route_required", RELEASE_HELD_OPERATOR_ONLY)
            }
            "rooms.repair" => ErrorBody::new("operator_route_required", REPAIR_OPERATOR_ONLY),
            "rooms.dismiss_rejected" => {
                ErrorBody::new("operator_route_required", DISMISS_REJECTED_OPERATOR_ONLY)
            }
            _ => ErrorBody::new(
                "observer_carrier_required",
                "room observer reads require the daemon-attested operator carrier",
            ),
        });
    }
    if method == "rooms.dismiss_rejected" && !params.is_object() {
        return Err(ErrorBody::new(
            "invalid_params",
            DISMISS_REJECTED_INVALID_PARAMS,
        ));
    }
    Ok((operator, observer))
}
