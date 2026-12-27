//! User DND controls and the shared phone/peer projection of committed layers.

use prefrontal_core_store::inbox::{
    DndLayer, DndLayerKey, DndRefusal, MoveHoldClaim, MoveHoldOwner,
};
use prefrontal_core_store::{AlfonsoCoreStore, FleetDndLayer};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

use crate::op_error::ManagerOpError;

pub const OP_SET: &str = "dnd.set";
pub const OP_CLEAR: &str = "dnd.clear";

pub fn handles(method: &str) -> bool {
    matches!(method, OP_SET | OP_CLEAR)
}

pub fn operations() -> Vec<ManagementOperation> {
    [OP_SET, OP_CLEAR]
        .into_iter()
        .map(|name| ManagementOperation {
            name: name.into(),
            kind: ManagementOperationKind::Mutate,
            description: None,
        })
        .collect()
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Scope {
    Fleet {},
    Agent { agent_id: String },
    AgentMove { agent_id: String },
}

impl Scope {
    fn key(self) -> Result<DndLayerKey, ManagerOpError> {
        match self {
            Self::Fleet {} => Ok(DndLayerKey::UserFleet),
            Self::Agent { agent_id } if !agent_id.trim().is_empty() => {
                Ok(DndLayerKey::UserAgent(agent_id))
            }
            Self::AgentMove { agent_id } if !agent_id.trim().is_empty() => {
                Ok(DndLayerKey::MoveHold(agent_id))
            }
            _ => Err(error("invalid_request", "agent_id must not be blank")),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SetRequest {
    scope: Scope,
    #[serde(default, deserialize_with = "deadline")]
    until_ms: Option<i64>,
}

fn deadline<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Option<i64>, D::Error> {
    i64::deserialize(de).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClearRequest {
    scope: Scope,
}

fn set_target(params: &Value) -> Result<(DndLayerKey, Option<i64>), ManagerOpError> {
    let request = SetRequest::deserialize(params).map_err(|e| error("invalid_request", e))?;
    Ok((request.scope.key()?, request.until_ms))
}

fn clear_target(params: &Value) -> Result<DndLayerKey, ManagerOpError> {
    ClearRequest::deserialize(params)
        .map_err(|e| error("invalid_request", e))?
        .scope
        .key()
}

/// A terminal restart hold needs a future deadline. Refuse invalid requests
/// before asking the operator; dispatch checks the deadline again when writing.
pub fn validate_restart_move_hold(
    method: &str,
    params: &Value,
    now: i64,
) -> Result<(), ManagerOpError> {
    match method {
        OP_SET => match set_target(params)?.1 {
            None => Err(move_hold_deadline_required()),
            Some(until) if until <= now => Err(until_not_in_future()),
            Some(_) => Ok(()),
        },
        OP_CLEAR => clear_target(params).map(|_| ()),
        _ => Err(error("unknown_op", "unknown DND operation")),
    }
}

pub fn move_hold_target(params: &Value, now: i64, owner: MoveHoldOwner) -> Option<String> {
    let request: SetRequest = serde_json::from_value(params.clone()).ok()?;
    match request.scope {
        Scope::AgentMove { agent_id }
            if !agent_id.trim().is_empty()
                && request
                    .until_ms
                    .map_or(owner != MoveHoldOwner::Restart, |until| until > now) =>
        {
            Some(agent_id)
        }
        _ => None,
    }
}

pub fn person_sleep_target(method: &str, params: &Value) -> Option<String> {
    let key = match method {
        OP_SET => set_target(params).ok()?.0,
        OP_CLEAR => clear_target(params).ok()?,
        _ => return None,
    };
    match key {
        DndLayerKey::MoveHold(agent) => Some(agent),
        _ => None,
    }
}

fn error(code: &'static str, message: impl ToString) -> ManagerOpError {
    ManagerOpError {
        code,
        message: message.to_string(),
    }
}

fn store_error(failed: prefrontal_core_store::CoreStoreError) -> ManagerOpError {
    ManagerOpError::agent_move(&failed.to_string())
        .unwrap_or_else(|| error("storage_error", failed))
}

pub fn user_dnd_person_route_required() -> ManagerOpError {
    error(
        "person_route_required",
        "Only the person can keep Do not disturb on until it's turned off, from the desktop app or the phone. From here, send until_ms with a time in the future.",
    )
}

fn move_hold_deadline_required() -> ManagerOpError {
    error("person_route_required", "A Sleep with no end time needs your trusted Alfonso app. This caller isn't trusted as you on this computer, so its hold needs until_ms. If this is the Alfonso app, it isn't trusted here yet: quit and reopen it once it is.")
}

fn until_not_in_future() -> ManagerOpError {
    error("until_not_in_future", "until_ms must be in the future")
}

/// `user` comes only from the daemon-attested operator route. A request cannot
/// select the agent-self layer, even when its agent id matches the caller.
pub fn dispatch(
    method: &str,
    params: Value,
    store: &AlfonsoCoreStore,
    user: bool,
    now: i64,
) -> Result<Value, ManagerOpError> {
    dispatch_operator(
        method,
        params,
        store,
        user,
        Some(MoveHoldOwner::Restart),
        now,
    )
}

pub fn dispatch_operator(
    method: &str,
    params: Value,
    store: &AlfonsoCoreStore,
    user: bool,
    owner: Option<MoveHoldOwner>,
    now: i64,
) -> Result<Value, ManagerOpError> {
    if !user {
        return Err(error(
            "operator_required",
            "DND controls require the user's route",
        ));
    }
    let claim_owner = |key: &DndLayerKey| match (key, owner) {
        (DndLayerKey::MoveHold(_), None) => Err(error(
            "operator_required",
            "DND controls require the user's route",
        )),
        (_, owner) => Ok(owner.unwrap_or(MoveHoldOwner::Restart)),
    };
    match method {
        OP_SET => {
            let (key, until_ms) = set_target(&params)?;
            let reply = store
                .inbox_dnd_set_for(&key, until_ms, now, claim_owner(&key)?)
                .map_err(store_error)?
                .map_err(|refusal| match refusal {
                    DndRefusal::MissingDeadline if matches!(key, DndLayerKey::MoveHold(_)) => {
                        move_hold_deadline_required()
                    }
                    DndRefusal::MissingDeadline => user_dnd_person_route_required(),
                    DndRefusal::UntilNotInFuture => until_not_in_future(),
                    DndRefusal::UnknownHead => {
                        error("unknown_head", "agent_id must name a live head")
                    }
                    DndRefusal::AgentLayerTooLong { .. } => error(
                        "agent_layer_too_long",
                        "agent-self DND is limited to one hour",
                    ),
                })?;
            let mut result = json!({"ok":true, "replaced_until_ms":reply.replaced_until_ms});
            if matches!(key, DndLayerKey::MoveHold(_)) {
                result["held"] = json!(!reply.held_by.is_empty());
                result["held_by"] = json!(reply.held_by);
            }
            Ok(result)
        }
        OP_CLEAR => {
            let key = clear_target(&params)?;
            let reply = store
                .inbox_dnd_clear_for(&key, now, claim_owner(&key)?)
                .map_err(store_error)?;
            let mut result = json!({"ok":true, "cleared":reply.cleared});
            if matches!(key, DndLayerKey::MoveHold(_)) {
                result["held"] = json!(!reply.held_by.is_empty());
                result["held_by"] = json!(reply.held_by);
            }
            Ok(result)
        }
        _ => Err(error("unknown_op", "unknown DND operation")),
    }
}

#[derive(Debug, Serialize)]
pub struct PhoneDndLayer {
    pub layer: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub until_ms: Option<i64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub held_by: Vec<MoveHoldClaim>,
}

#[derive(Debug, Serialize)]
pub struct DndStatus {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dnd_until_ms: Option<i64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub dnd_layers: Vec<PhoneDndLayer>,
}

/// Expiry is a store transition, not a read-time clock filter. Keeping overdue
/// layers until their expiry commits keeps reads and watch notices consistent
/// with the scheduler's hold and release decisions.
pub fn status(layers: &[DndLayer], agent_id: &str) -> DndStatus {
    let applicable = layers
        .iter()
        .filter_map(|entry| {
            let layer = match &entry.key {
                DndLayerKey::UserFleet => "user_fleet",
                DndLayerKey::UserAgent(id) if id == agent_id => "user_agent",
                DndLayerKey::AgentSelf(id) if id == agent_id => "agent_self",
                DndLayerKey::MoveHold(id) if id == agent_id => "move_hold",
                _ => return None,
            };
            Some(FleetDndLayer {
                layer: layer.to_owned(),
                until_ms: entry.until_ms,
                held_by: entry.held_by.clone(),
            })
        })
        .collect();
    committed_status(applicable)
}

/// The fleet store read supplies only layers applicable to a head from the
/// same SQLite snapshot as its residence, board and work counts.
pub fn committed_status(layers: Vec<FleetDndLayer>) -> DndStatus {
    let mut dnd_layers: Vec<_> = layers
        .into_iter()
        .map(
            |FleetDndLayer {
                 layer,
                 until_ms,
                 held_by,
             }| PhoneDndLayer {
                layer,
                until_ms,
                held_by,
            },
        )
        .collect();
    dnd_layers.sort_by_key(|entry| match entry.layer.as_str() {
        "user_fleet" => 0,
        "user_agent" => 1,
        _ => 2,
    });
    DndStatus {
        dnd_until_ms: dnd_layers
            .iter()
            .all(|entry| entry.until_ms.is_some())
            .then(|| dnd_layers.iter().filter_map(|entry| entry.until_ms).max())
            .flatten(),
        dnd_layers,
    }
}

#[cfg(test)]
mod move_hold_tests {
    use super::*;
    use crate::inbox::{
        render::EmptyTemplateCatalog,
        tools::{InboxToolRoute, InboxTools, INBOX},
    };

    #[test]
    fn move_hold_operator_scope_cannot_be_set_or_cleared_by_a_head() {
        let dir = prefrontal_core_store::ScratchDir::new("operator-move-hold");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "operator-move-hold",
                dir.join("store.db").to_string_lossy(),
            ))
            .unwrap();
        store
            .register_inbox_test_head("head", "pi", "session")
            .unwrap();
        let scope = json!({"kind":"agent_move", "agent_id":"head"});
        // MoveHold uses the same uncapped duration as UserAgent, not AgentSelf.
        let until = 100 + 2 * prefrontal_core_store::inbox::AGENT_DND_MAX_MS;
        let set = json!({"scope":scope, "until_ms":until});
        let clear = json!({"scope":scope});
        for (method, params) in [("dnd.set", set.clone()), ("dnd.clear", clear.clone())] {
            assert_eq!(
                dispatch(method, params, &store, false, 100)
                    .unwrap_err()
                    .code,
                "operator_required"
            );
        }
        assert_eq!(
            dispatch("dnd.set", set, &store, true, 100).unwrap()["ok"],
            true
        );
        let tools = InboxTools::new(&store, &EmptyTemplateCatalog, &[]);
        let route = InboxToolRoute {
            session: "session",
            worker_route: false,
        };
        for args in [
            json!({"action":"dnd_set", "minutes":10, "scope":scope}),
            json!({"action":"dnd_end", "scope":scope}),
            json!({"action":"dnd_clear", "scope":scope}),
        ] {
            assert!(tools.call(&route, INBOX, &args, 101).is_err());
        }
        tools
            .call(
                &route,
                INBOX,
                &json!({"action":"dnd_set", "minutes":1}),
                102,
            )
            .unwrap();
        tools
            .call(&route, INBOX, &json!({"action":"dnd_end"}), 103)
            .unwrap();
        let layers = store.inbox_dnd_layers().unwrap();
        assert_eq!(layers.len(), 1);
        assert_eq!(layers[0].key, DndLayerKey::MoveHold("head".into()));
        assert_eq!(layers[0].until_ms, Some(until));
        assert_eq!(status(&layers, "head").dnd_layers[0].layer, "move_hold");
        assert!(status(&layers, "other").dnd_layers.is_empty());
        assert_eq!(
            dispatch("dnd.clear", clear, &store, true, 104).unwrap()["cleared"],
            true
        );
        assert!(store.inbox_dnd_layers().unwrap().is_empty());
    }
}
