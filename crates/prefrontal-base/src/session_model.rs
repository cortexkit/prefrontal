//! `session.model_changed`: a head's runner reports that the head now runs a
//! model core did not choose (a Claude Code head's `/model`, for one). Core
//! records it as the head's current model, so the facts routing reads and the
//! persona serve records follow what the head actually runs.
//!
//! Admission is the `system_text` scope gate
//! ([`crate::forwarding_provider::system_text::check_scope`]): the request
//! must arrive on a route under a live head scope core owns, opened with that
//! scope's current epoch and the stamp's `agent_id`, by the scope's owner or a
//! carrier core lists as a rendering carrier for it. Only the runner that
//! renders a head's persona can say which model that head runs.
//!
//! Request: `{session, from: {provider, id, variant?}, to: {provider, id,
//! variant?}}`. `session` must name the scope's own session. Answer:
//! `{agent_id, model: {provider, id, variant?}, changed_at, recorded}`;
//! `recorded` is false when the same change was already recorded, which leaves
//! the record and its `changed_at` untouched.

use prefrontal_core_store::session_scope::{HeadModel, HeadModelRecord, SessionScopeKind};
use prefrontal_core_store::AlfonsoCoreStore;
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use crate::forwarding_provider::system_text::{
    check_head_agent, check_scope, GateCodes, ScopeGate,
};

pub const OP: &str = "session.model_changed";

/// Refusal codes, one per failed condition.
pub mod codes {
    pub const SCOPE_REQUIRED: &str = "model_change_scope_required";
    pub const SCOPE_NOT_OWNED: &str = "model_change_scope_not_owned";
    pub const SCOPE_EPOCH_MISMATCH: &str = "model_change_scope_epoch_mismatch";
    pub const AGENT_REQUIRED: &str = "model_change_agent_required";
    pub const AGENT_MISMATCH: &str = "model_change_agent_mismatch";
    pub const CARRIER_NOT_PERMITTED: &str = "model_change_carrier_not_permitted";
    /// The scope is a worker's: a worker's model is the task's, chosen by core.
    pub const NOT_A_HEAD: &str = "model_change_not_a_head";
    /// `session` names a session other than the scope's own.
    pub const SESSION_MISMATCH: &str = "model_change_session_mismatch";
    pub const INVALID_REQUEST: &str = "invalid_request";
}

const GATE: GateCodes = GateCodes {
    scope_required: codes::SCOPE_REQUIRED,
    scope_not_owned: codes::SCOPE_NOT_OWNED,
    scope_epoch_mismatch: codes::SCOPE_EPOCH_MISMATCH,
    agent_required: codes::AGENT_REQUIRED,
    agent_mismatch: codes::AGENT_MISMATCH,
    carrier_not_permitted: codes::CARRIER_NOT_PERMITTED,
};

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireModel {
    provider: String,
    id: String,
    #[serde(default)]
    variant: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    session: String,
    from: WireModel,
    to: WireModel,
}

fn invalid(message: impl Into<String>) -> ErrorBody {
    ErrorBody::new(codes::INVALID_REQUEST, message)
}

fn check_model(field: &str, model: &WireModel) -> Result<(), ErrorBody> {
    let blank = |value: &str| value.trim().is_empty();
    if blank(&model.provider) || blank(&model.id) || model.variant.as_deref().is_some_and(blank) {
        return Err(invalid(format!(
            "{field} needs a non-empty provider and id, and a non-empty variant when present"
        ))
        .with_detail(json!({ "field": field })));
    }
    Ok(())
}

/// The canonical bytes of a reported model, for the record's `from`.
fn model_json(model: &WireModel) -> String {
    let mut value = json!({ "provider": model.provider, "id": model.id });
    if let Some(variant) = &model.variant {
        value["variant"] = json!(variant);
    }
    prefrontal_core::rfc8785::canonical_json(&value).expect("a model of strings canonicalizes")
}

/// Whether `session` names the scope's bound session, which core stores as
/// `<harness>:<session>`. The runner may send either form.
fn names_bound_session(bound: Option<&str>, session: &str) -> bool {
    bound.is_some_and(|bound| {
        bound == session
            || bound
                .split_once(':')
                .is_some_and(|(_, bare)| bare == session)
    })
}

fn answer(record: &HeadModelRecord, recorded: bool) -> Value {
    let mut model = json!({ "provider": record.model.provider, "id": record.model.model_id });
    if let Some(variant) = &record.model.variant {
        model["variant"] = json!(variant);
    }
    json!({
        "agent_id": record.agent_id,
        "model": model,
        "changed_at": record.changed_at_ms,
        "recorded": recorded,
    })
}

/// Admit and record one `session.model_changed`.
pub fn dispatch(
    store: &AlfonsoCoreStore,
    gate: &ScopeGate<'_>,
    params: Value,
    now_ms: i64,
) -> Result<Value, ErrorBody> {
    let (row, stamp) = check_scope(gate, &GATE)?;
    if row.kind != SessionScopeKind::Head {
        return Err(ErrorBody::new(
            codes::NOT_A_HEAD,
            "a worker's model is its task's; only a head's runner reports a model change",
        ));
    }
    let agent_id = check_head_agent(&row, stamp, &GATE)?;
    let request: Request =
        serde_json::from_value(params).map_err(|error| invalid(format!("{OP} params: {error}")))?;
    check_model("from", &request.from)?;
    check_model("to", &request.to)?;
    if !names_bound_session(row.bound_session.as_deref(), &request.session) {
        return Err(ErrorBody::new(
            codes::SESSION_MISMATCH,
            format!(
                "session {:?} is not the session of the route's scope",
                request.session
            ),
        ));
    }
    let to = HeadModel {
        provider: request.to.provider,
        model_id: request.to.id,
        variant: request.to.variant,
    };
    let (record, recorded) = store
        .record_head_model_change(&agent_id, &model_json(&request.from), &to, now_ms)
        .map_err(|error| ErrorBody::new("store_error", error.to_string()))?;
    Ok(answer(&record, recorded))
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core_store::session_scope::{ScopeHarness, SessionScopeRow};
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
    use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
    use subc_protocol::Principal;

    use crate::forwarding_provider::system_text::TextRoute;

    const CORE: &str = prefrontal_core::MODULE_ID;
    const REF: &str = "0123456789abcdef0123456789abcdef";

    fn reserved(module_id: &str) -> Principal {
        Principal::Reserved {
            module_id: module_id.to_owned(),
        }
    }

    fn head_row() -> SessionScopeRow {
        SessionScopeRow {
            scope_ref: REF.into(),
            kind: SessionScopeKind::Head,
            scope_epoch: 2,
            harness: ScopeHarness::Broca,
            agent_id: Some("agent_head".into()),
            task_id: None,
            bound_session: Some("broca:lin_head".into()),
            parent: None,
            removed_at: None,
        }
    }

    fn stamp(row: &SessionScopeRow) -> ScopeStamp {
        ScopeStamp::new(
            reserved(CORE),
            row.scope_ref.clone(),
            row.scope_epoch,
            ScopeKind::Head,
        )
        .with_attributes(
            ScopeAttributes::new()
                .with_agent_id(row.agent_id.clone())
                .with_delegates(true),
        )
        .with_owner_authorized(true)
    }

    struct Fixture {
        _scratch: ScratchDir,
        store: AlfonsoCoreStore,
        row: SessionScopeRow,
        stamp: Option<ScopeStamp>,
        carrier: Option<Principal>,
    }

    impl Fixture {
        fn new(label: &str) -> Self {
            let scratch = ScratchDir::new(&format!("prefrontal-session-model-{label}"));
            let store = open_migrated_for_tests(&dev_descriptor(
                "session-model-test",
                scratch.path().join("core.sqlite").to_string_lossy(),
            ))
            .unwrap();
            let row = head_row();
            Self {
                _scratch: scratch,
                store,
                stamp: Some(stamp(&row)),
                row,
                carrier: Some(reserved("broca")),
            }
        }

        fn send(&self, params: Value, now: i64) -> Result<Value, ErrorBody> {
            let row = self.row.clone();
            let scope =
                move |scope_ref: &str| Ok((scope_ref == row.scope_ref).then(|| row.clone()));
            let gate = ScopeGate {
                route: TextRoute {
                    carrier: self.carrier.as_ref(),
                    stamp: self.stamp.as_ref(),
                },
                core_module_id: CORE,
                scope: &scope,
                rendering_carriers: &crate::scope_owner::rendering_carriers,
            };
            dispatch(&self.store, &gate, params, now)
        }
    }

    fn change() -> Value {
        json!({
            "session": "lin_head",
            "from": {"provider": "anthropic", "id": "claude-opus-5", "variant": "max"},
            "to": {"provider": "anthropic", "id": "claude-sonnet-5"},
        })
    }

    #[test]
    fn a_rendering_carrier_records_the_heads_new_model_once() {
        let fixture = Fixture::new("admit");
        let first = fixture.send(change(), 100).unwrap();
        assert_eq!(
            first,
            json!({
                "agent_id": "agent_head",
                "model": {"provider": "anthropic", "id": "claude-sonnet-5"},
                "changed_at": 100,
                "recorded": true,
            })
        );
        let repeat = fixture.send(change(), 200).unwrap();
        assert_eq!(repeat["recorded"], false, "an identical change is a no-op");
        assert_eq!(repeat["changed_at"], 100);
        let record = fixture.store.head_model("agent_head").unwrap().unwrap();
        assert_eq!(record.model.model_id, "claude-sonnet-5");
        assert_eq!(record.model.variant, None);
        assert_eq!(record.changed_at_ms, 100);
        assert_eq!(
            record.from_json,
            r#"{"id":"claude-opus-5","provider":"anthropic","variant":"max"}"#
        );
        // The scope's owner may report too, and the bound-session form is
        // accepted for `session`.
        let mut owner = Fixture::new("owner");
        owner.carrier = Some(reserved(CORE));
        let mut params = change();
        params["session"] = json!("broca:lin_head");
        assert_eq!(owner.send(params, 5).unwrap()["recorded"], true);
    }

    #[test]
    fn an_unlisted_carrier_is_refused_and_nothing_is_recorded() {
        for carrier in [
            Some(reserved("aft")),
            Some(reserved("plexus")),
            Some(Principal::Direct),
            None,
        ] {
            let mut fixture = Fixture::new("carrier");
            fixture.carrier = carrier.clone();
            let error = fixture.send(change(), 100).unwrap_err();
            assert_eq!(error.code, codes::CARRIER_NOT_PERMITTED, "{carrier:?}");
            assert_eq!(fixture.store.head_model("agent_head").unwrap(), None);
        }
    }

    #[test]
    fn the_scope_stamp_gate_refuses_by_name() {
        let mut fixture = Fixture::new("gate");
        fixture.stamp = None;
        assert_eq!(
            fixture.send(change(), 1).unwrap_err().code,
            codes::SCOPE_REQUIRED
        );
        let mut fixture = Fixture::new("gate-epoch");
        fixture.stamp.as_mut().unwrap().scope_epoch = 1;
        assert_eq!(
            fixture.send(change(), 1).unwrap_err().code,
            codes::SCOPE_EPOCH_MISMATCH
        );
        let mut fixture = Fixture::new("gate-agent");
        fixture.stamp.as_mut().unwrap().attributes = ScopeAttributes::default();
        assert_eq!(
            fixture.send(change(), 1).unwrap_err().code,
            codes::AGENT_REQUIRED
        );
        let mut fixture = Fixture::new("gate-other-agent");
        fixture.stamp.as_mut().unwrap().attributes.agent_id = Some("agent_other".into());
        assert_eq!(
            fixture.send(change(), 1).unwrap_err().code,
            codes::AGENT_MISMATCH
        );
        let fixture = Fixture::new("gate-session");
        let mut params = change();
        params["session"] = json!("lin_other");
        assert_eq!(
            fixture.send(params, 1).unwrap_err().code,
            codes::SESSION_MISMATCH
        );
        let fixture = Fixture::new("gate-shape");
        let mut params = change();
        params["to"]["id"] = json!("");
        assert_eq!(
            fixture.send(params, 1).unwrap_err().code,
            codes::INVALID_REQUEST
        );
    }

    #[test]
    fn a_worker_scope_cannot_report_a_model_change() {
        let mut fixture = Fixture::new("worker");
        fixture.row.kind = SessionScopeKind::Worker;
        fixture.row.agent_id = None;
        fixture.row.task_id = Some("bg_task".into());
        let stamp = fixture.stamp.as_mut().unwrap();
        stamp.kind = ScopeKind::Worker;
        stamp.attributes = ScopeAttributes::default();
        assert_eq!(
            fixture.send(change(), 1).unwrap_err().code,
            codes::NOT_A_HEAD
        );
    }
}
