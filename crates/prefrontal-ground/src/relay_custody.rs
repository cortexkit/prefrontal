//! The durable send fence and scope-end withdrawal for core's onward calls.
//! Scope identities are transport/store facts, never model arguments.

use prefrontal_core_store::relay_record::{RelayContext, RelayRecord, CUSTODIAN};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
#[cfg(any(test, feature = "test-support"))]
use std::sync::Arc;
use subc_client_rs::async_trait;
use subc_client_rs::ScopeSelector;
use subc_protocol::tool_call::{
    validate_call_key, validate_call_origin, CallOrigin, MessagePosition,
};
use subc_protocol::{ErrorBody, Principal};

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Called only at dispatch, after the transport replaced caller identity.
/// The reserved members are always stripped, including on the plugin channel.
pub fn stamp_origin(params: &mut Value, carrier: Option<&Principal>, key: Option<&str>) {
    if let Some(object) = params.as_object_mut() {
        object.remove("_relayOrigin");
        if let (Some(carrier), Some(key)) = (carrier, key) {
            object.insert(
                "_relayOrigin".into(),
                serde_json::to_value(CallOrigin::new(carrier.clone(), key))
                    .expect("call origin serializes"),
            );
        }
    }
}

// Remove this wrapper when subc-protocol gains CallOrigin.schema_pin (0.37.x).
// Until then, keep the original caller's pin through typed origin round trips.
#[derive(serde::Serialize, serde::Deserialize)]
struct ForwardedCallOrigin {
    #[serde(flatten)]
    origin: CallOrigin,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    schema_pin: Option<String>,
}

/// Stamp a forwarding call after its schema pin has passed the provider checks.
/// A pin attributes an existing origin; it never creates one without a call key.
pub fn stamp_forwarding_origin(
    params: &mut Value,
    carrier: Option<&Principal>,
    key: Option<&str>,
    schema_pin: Option<&str>,
) {
    stamp_origin(params, carrier, key);
    if let (Some(origin), Some(pin)) = (params.get_mut("_relayOrigin"), schema_pin) {
        let mut forwarded: ForwardedCallOrigin =
            serde_json::from_value(origin.clone()).expect("stamped call origin decodes");
        forwarded.schema_pin = Some(pin.to_owned());
        *origin = serde_json::to_value(forwarded).expect("call origin serializes");
    }
}

/// A host tool-call ID is only an idempotency label, not permission. Core marks
/// plugin-supplied IDs as unverified; the authenticated transport principal and
/// any key it stamps remain authoritative for caller identity.
fn origin_with_message_position(params: &Value) -> Option<Value> {
    let stamped = params.get("_relayOrigin").cloned();
    let Some(caller) = params.get("callerOrigin") else {
        return stamped;
    };
    let Some(position) = caller.get("message_position") else {
        if let Some(stamped) = &stamped {
            return Some(stamped.clone());
        }
        let key = caller.get("call_key").and_then(Value::as_str)?;
        let origin = CallOrigin::new(Principal::Unverified, key);
        if validate_call_origin(&origin).is_err() {
            return None;
        }
        return Some(serde_json::to_value(origin).expect("call origin serializes"));
    };
    let Ok(position) = serde_json::from_value::<MessagePosition>(position.clone()) else {
        return stamped;
    };
    // A partial, non-ASCII or oversized position costs only its attribution.
    // Never truncate or manufacture a message identity or a missing ordinal.
    if validate_call_key(&position.message_id).is_err() {
        return stamped;
    }
    let mut origin = match &stamped {
        Some(origin) => match serde_json::from_value::<ForwardedCallOrigin>(origin.clone()) {
            Ok(origin) => origin,
            Err(_) => return stamped,
        },
        None => {
            let key = caller.get("call_key").and_then(Value::as_str)?;
            ForwardedCallOrigin {
                origin: CallOrigin::new(Principal::Unverified, key),
                schema_pin: None,
            }
        }
    };
    origin.origin = origin
        .origin
        .with_message_position(MessagePosition::new(position.message_id, position.index));
    if validate_call_origin(&origin.origin).is_err() {
        return stamped;
    }
    Some(serde_json::to_value(origin).expect("call origin serializes"))
}

pub fn context(
    store: &AlfonsoCoreStore,
    params: &Value,
    session: &str,
    harness: &str,
    root: &std::path::Path,
    facts: Value,
) -> Result<RelayContext, String> {
    context_for_owner(
        store,
        &crate::scope_record::own_module_id(),
        params,
        session,
        harness,
        root,
        facts,
    )
}

/// The relay context with the session's scope named under `core_module_id`,
/// the module id core registered its session scopes as (the daemon records
/// the publishing module as their owner).
fn context_for_owner(
    store: &AlfonsoCoreStore,
    core_module_id: &str,
    params: &Value,
    session: &str,
    harness: &str,
    root: &std::path::Path,
    facts: Value,
) -> Result<RelayContext, String> {
    let bound = format!("{harness}:{session}");
    let scope = store
        .live_session_scope_for_bound_session(&bound)
        .map_err(|e| e.to_string())?
        .map(|s| {
            json!({"owner": {"kind":"reserved", "module_id":core_module_id},
            "ref":s.scope_ref, "scope_epoch":s.scope_epoch,
            "kind": match s.kind { prefrontal_core_store::session_scope::SessionScopeKind::Head => "head", prefrontal_core_store::session_scope::SessionScopeKind::Worker => "worker" }})
        });
    Ok(RelayContext {
        session: session.into(),
        harness: harness.into(),
        project_root: root.to_string_lossy().into_owned(),
        // The caller's project as core resolved it for the route the call
        // arrived on (`relay_params` writes it), kept with the record so a
        // later reopen does not need that route again.
        project_id: params
            .get("callerProjectID")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .map(str::to_owned),
        facts,
        scope,
        origin: origin_with_message_position(params),
    })
}

pub fn stamp_provider_origin(frame: &mut Value, context: &RelayContext) {
    if let Some(origin) = &context.origin {
        frame["origin"] = origin.clone();
    }
}

pub fn selector(
    context: &RelayContext,
    target_module: &str,
) -> Result<Option<ScopeSelector>, ErrorBody> {
    crate::outbound_scope::relay_scope_selector(context, target_module)
}

pub fn scope_kind(context: &RelayContext) -> Option<subc_protocol::scope::ScopeKind> {
    serde_json::from_value(context.scope.as_ref()?["kind"].clone()).ok()
}

pub fn withdraw_frame(record: &RelayRecord) -> Vec<u8> {
    serde_json::to_vec(&json!({"name":"tool.withdraw", "arguments": {
        "call_key":record.call_key(), "carrier":CUSTODIAN
    }}))
    .expect("withdrawal frame serializes")
}

#[async_trait]
pub trait RelayWithdrawPort: Send + Sync {
    async fn withdraw(&self, record: &RelayRecord) -> Result<Value, ErrorBody>;
}

/// How long one withdrawal may take before the pass moves on. A provider that
/// doesn't answer keeps its claim and is tried again after the lease.
pub const WITHDRAW_CALL_BUDGET: std::time::Duration = std::time::Duration::from_secs(2);

/// Withdraw the calls of ended scopes, one at a time, within `budget`. Calls
/// the budget doesn't reach have their claims given back, so the next pass
/// sends them first; a call whose provider timed out is sent last next time.
pub async fn withdraw_ended(
    store: &AlfonsoCoreStore,
    port: &dyn RelayWithdrawPort,
    now: i64,
    budget: std::time::Duration,
) -> Result<usize, String> {
    let deadline = tokio::time::Instant::now() + budget;
    let records = store.claim_ended_relays(now).map_err(|e| e.to_string())?;
    let mut final_answers = 0;
    let mut records = records.into_iter();
    for record in records.by_ref() {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            store
                .release_relay_withdrawal_claims(std::slice::from_ref(&record.id), now)
                .map_err(|e| e.to_string())?;
            break;
        }
        let answer =
            match tokio::time::timeout(WITHDRAW_CALL_BUDGET.min(remaining), port.withdraw(&record))
                .await
            {
                // The claim stays, so the call is retried after its lease, behind
                // the calls that were never tried.
                Err(_) => continue,
                // Retain the whole response body, including unknown answers.
                // Unknown answers are final and unclassified, not retried.
                Ok(Ok(answer)) => answer,
                // The daemon's own verdict on its route codes: these refusals
                // mean the withdrawal was not delivered and can be sent again
                // under the record's durable lease. Every other refusal is final.
                Ok(Err(error))
                    if subc_protocol::error_codes::is_retryable_route_open(&error.code) =>
                {
                    continue
                }
                Ok(Err(error)) => json!({"answer":"not_sent", "reason":error.code, "error":error}),
            };
        store
            .record_relay_withdrawal(&record.id, &answer)
            .map_err(|e| e.to_string())?;
        final_answers += 1;
    }
    let unreached: Vec<String> = records.map(|record| record.id).collect();
    store
        .release_relay_withdrawal_claims(&unreached, now)
        .map_err(|e| e.to_string())?;
    Ok(final_answers)
}

#[cfg(any(test, feature = "test-support"))]
pub fn test_store() -> Arc<AlfonsoCoreStore> {
    let module = format!(
        "relay-custody-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let path = prefrontal_test_support::scratch_root().join(format!("{module}.sqlite"));
    Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            &module,
            path.to_string_lossy(),
        ))
        .unwrap(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selectors_guard_explicit_attributes_and_keep_legacy_core_head_worker_contexts() {
        let mut context = RelayContext {
            session: "head".into(),
            harness: "opencode".into(),
            project_root: "/tmp/project".into(),
            project_id: None,
            facts: Value::Null,
            origin: None,
            scope: Some(
                json!({"owner":{"kind":"reserved", "module_id":prefrontal_core::MODULE_ID}, "ref":"scope-ref", "scope_epoch":3, "kind":"head"}),
            ),
        };
        let selector = selector(&context, "plexus").unwrap().unwrap();
        assert_eq!(selector.scope_ref, "scope-ref");
        assert_eq!(selector.scope_epoch, Some(3));
        for flow in ["flow-selector", ""] {
            context.scope.as_mut().unwrap()["attributes"] = json!({"flow_id":flow});
            let error = super::selector(&context, "plexus").unwrap_err();
            assert_eq!(
                error.code,
                crate::outbound_scope::FLOW_SCOPE_NOT_CARRIED_BY_CORE
            );
            assert_eq!(error.detail.as_ref().unwrap()["sent"], false);
            assert_eq!(error.detail.as_ref().unwrap()["flow_id"], flow);
        }
        context.scope.as_mut().unwrap()["attributes"] = json!({"flow_id":42});
        assert_eq!(
            super::selector(&context, "plexus").unwrap_err().code,
            "invalid_relay_scope"
        );
        context.scope.as_mut().unwrap()["attributes"] = json!({"flow_id":null});
        assert!(super::selector(&context, "plexus").unwrap().is_some());
    }

    #[test]
    fn transport_origin_replaces_caller_authored_metadata_and_plugins_have_none() {
        let mut params = json!({"arguments":{"action":"click"},"_relayOrigin":{"carrier":{"kind":"reserved","module_id":"victim"},"call_key":"forged"}});
        stamp_origin(
            &mut params,
            Some(&Principal::Reserved {
                module_id: "broca".into(),
            }),
            Some("lineage:42"),
        );
        assert_eq!(
            params["_relayOrigin"],
            json!({"carrier":{"kind":"reserved","module_id":"broca"},"call_key":"lineage:42"})
        );
        stamp_origin(&mut params, None, None);
        assert!(params.get("_relayOrigin").is_none());
        assert_eq!(params["arguments"], json!({"action":"click"}));
    }

    #[test]
    fn an_unverified_host_call_key_needs_no_optional_message_ordinal() {
        let params = json!({"callerOrigin": {"call_key": "host-call"}});
        assert_eq!(
            super::origin_with_message_position(&params),
            Some(json!({
                "carrier": {"kind": "unverified"},
                "call_key": "host-call",
            }))
        );
    }

    #[test]
    fn provider_origin_preserves_transport_identity_and_message_position() {
        let store = test_store();
        let mut params = json!({"callerOrigin":{"call_key":"host-key", "message_position":{"message_id":"msg", "index":2}}});
        stamp_origin(
            &mut params,
            Some(&Principal::Reserved {
                module_id: "broca".into(),
            }),
            Some("transport-key"),
        );
        let context = context(
            &store,
            &params,
            "head",
            "opencode",
            std::path::Path::new("/project"),
            Value::Null,
        )
        .unwrap();
        let mut frame = json!({"arguments":{"unchanged":true}});
        stamp_provider_origin(&mut frame, &context);
        assert_eq!(
            frame["origin"],
            json!({"carrier":{"kind":"reserved", "module_id":"broca"}, "call_key":"transport-key", "message_position":{"message_id":"msg", "index":2}})
        );
        assert_eq!(
            context.origin.as_ref().unwrap()["message_position"],
            json!({"message_id":"msg", "index":2})
        );
        assert_eq!(frame["arguments"], json!({"unchanged":true}));
    }

    #[test]
    fn the_relay_context_reads_only_its_sessions_scope_and_names_cores_own_id_as_owner() {
        let (store, path) = store_with_heads(&[("agent-a", "ses-a"), ("agent-b", "ses-b")]);
        let wanted = store.session_scope_for_agent("agent-a").unwrap().unwrap();
        // Another live scope whose row this build cannot decode, as a harness
        // value written by a different build would be. Listing every live
        // scope fails on it; the context needs only its own session's row.
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch(
                "PRAGMA ignore_check_constraints=ON;
                 UPDATE session_scope SET harness='retired' WHERE agent_id='agent-b';",
            )
            .unwrap();
        assert!(store.list_live_session_scopes().is_err());
        let root = std::path::Path::new("/project");
        let found = context(&store, &json!({}), "ses-a", "opencode", root, Value::Null).unwrap();
        assert_eq!(
            found.scope,
            Some(json!({
                "owner": {"kind":"reserved", "module_id":crate::scope_record::own_module_id()},
                "ref": wanted.scope_ref,
                "scope_epoch": wanted.scope_epoch,
                "kind": "head",
            }))
        );
        // The owner is whatever module id core runs as, not a fixed string.
        let renamed = context_for_owner(
            &store,
            "prefrontal-core-b",
            &json!({}),
            "ses-a",
            "opencode",
            root,
            Value::Null,
        )
        .unwrap();
        assert_eq!(
            renamed.scope.unwrap()["owner"],
            json!({"kind":"reserved", "module_id":"prefrontal-core-b"})
        );
        let unbound = context(
            &store,
            &json!({}),
            "ses-none",
            "opencode",
            root,
            Value::Null,
        )
        .unwrap();
        assert_eq!(unbound.scope, None);
    }

    /// A migrated store at a known path holding one live OpenCode head scope
    /// per `(agent, session)`, so a test can also open the file directly.
    fn store_with_heads(heads: &[(&str, &str)]) -> (Arc<AlfonsoCoreStore>, std::path::PathBuf) {
        let path = prefrontal_test_support::scratch_root().join(format!(
            "relay-custody-heads-{}-{}.sqlite",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "relay-custody-heads",
                path.to_string_lossy(),
            ))
            .unwrap(),
        );
        let connection = rusqlite::Connection::open(&path).unwrap();
        connection
            .execute(
                "INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state)
                 VALUES ('machine-relay','local','local')",
                [],
            )
            .unwrap();
        for (agent, session) in heads {
            let address = json!({"version": 1, "server": "srv", "session": session}).to_string();
            connection
                .execute(
                    "INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,
                       residence_harness,residence_address_json,residence_epoch,residence_state,
                       created_at_ms,updated_at_ms)
                     VALUES (?1,?1,'t','head',?1,'machine-relay','opencode',?2,0,'live',1,1)",
                    rusqlite::params![agent, address],
                )
                .unwrap();
        }
        store.reconcile_session_scopes(10, 60_000).unwrap();
        (store, path)
    }

    #[tokio::test]
    async fn withdrawal_retries_transient_errors_but_unknown_answers_and_terminal_refusals_are_final(
    ) {
        struct Port(std::sync::Mutex<Vec<Result<Value, ErrorBody>>>);
        #[async_trait]
        impl RelayWithdrawPort for Port {
            async fn withdraw(&self, _: &RelayRecord) -> Result<Value, ErrorBody> {
                self.0.lock().unwrap().remove(0)
            }
        }
        for response in [
            Ok(json!({"answer":"future","outcome":"future","reason":"future"})),
            Err(ErrorBody::new("withdraw_not_permitted", "not ours")),
            Ok(json!({"answer":"unknown_call"})),
        ] {
            let store = test_store();
            let context = RelayContext {
                session: "worker".into(),
                harness: "opencode".into(),
                project_root: "/tmp/project".into(),
                project_id: None,
                facts: Value::Null,
                origin: None,
                scope: Some(
                    json!({"owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},"ref":"ended","scope_epoch":1}),
                ),
            };
            let (record, _) = store
                .begin_relay(
                    "plexus",
                    "web_search",
                    &context,
                    &json!({"name":"web_search","arguments":{"query":"q"}}),
                    1,
                )
                .unwrap();
            let port = Port(std::sync::Mutex::new(vec![
                Err(ErrorBody::new("scope_not_synced", "retry")),
                response,
            ]));
            assert_eq!(
                withdraw_ended(&store, &port, 10, std::time::Duration::from_secs(5))
                    .await
                    .unwrap(),
                0
            );
            assert_eq!(
                withdraw_ended(&store, &port, 11, std::time::Duration::from_secs(5))
                    .await
                    .unwrap(),
                0,
                "retry uses its durable lease"
            );
            assert_eq!(
                withdraw_ended(&store, &port, 60_010, std::time::Duration::from_secs(5))
                    .await
                    .unwrap(),
                1
            );
            assert_eq!(
                withdraw_ended(&store, &port, 120_010, std::time::Duration::from_secs(5))
                    .await
                    .unwrap(),
                0
            );
            let record = store.relay_record(&record.id).unwrap().unwrap();
            assert!(record.withdrawal.is_some());
            assert_eq!(
                record.outcome, "outcome_unknown",
                "unknown_call does not prove the original call never ran"
            );
        }
    }

    /// `scope_changed` is the daemon's pre-send refusal: nothing reached the
    /// tool's owner, so the withdrawal is sent again rather than recorded as
    /// a final `not_sent` answer.
    #[tokio::test]
    async fn a_withdrawal_the_daemon_refused_before_sending_is_sent_again() {
        struct Port(std::sync::Mutex<Vec<Result<Value, ErrorBody>>>);
        #[async_trait]
        impl RelayWithdrawPort for Port {
            async fn withdraw(&self, _: &RelayRecord) -> Result<Value, ErrorBody> {
                self.0.lock().unwrap().remove(0)
            }
        }
        let store = test_store();
        let context = RelayContext {
            session: "worker".into(),
            harness: "opencode".into(),
            project_root: "/tmp/project".into(),
            project_id: None,
            facts: Value::Null,
            origin: None,
            scope: Some(
                json!({"owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},"ref":"ended","scope_epoch":1}),
            ),
        };
        let (record, _) = store
            .begin_relay(
                "plexus",
                "web_search",
                &context,
                &json!({"name":"web_search","arguments":{"query":"q"}}),
                1,
            )
            .unwrap();
        let port = Port(std::sync::Mutex::new(vec![
            Err(ErrorBody::new(
                "scope_changed",
                "the scope record changed before the bind committed",
            )),
            Ok(json!({"answer":"withdrawn"})),
        ]));
        assert_eq!(
            withdraw_ended(&store, &port, 10, std::time::Duration::from_secs(5))
                .await
                .unwrap(),
            0
        );
        assert!(store
            .relay_record(&record.id)
            .unwrap()
            .unwrap()
            .withdrawal
            .is_none());
        assert_eq!(
            withdraw_ended(&store, &port, 60_010, std::time::Duration::from_secs(5))
                .await
                .unwrap(),
            1
        );
        let withdrawal = store
            .relay_record(&record.id)
            .unwrap()
            .unwrap()
            .withdrawal
            .unwrap();
        assert_eq!(withdrawal["answer"], "withdrawn", "{withdrawal}");
    }

    /// A provider that never answers a withdrawal holds up neither the calls
    /// behind it in the same pass nor those the pass's budget didn't reach.
    #[tokio::test(start_paused = true)]
    async fn a_withdrawal_that_never_answers_does_not_hold_up_the_others() {
        struct Port {
            stuck: std::sync::Mutex<Option<String>>,
            answered: std::sync::Mutex<Vec<String>>,
        }
        #[async_trait]
        impl RelayWithdrawPort for Port {
            async fn withdraw(&self, record: &RelayRecord) -> Result<Value, ErrorBody> {
                let stuck = self
                    .stuck
                    .lock()
                    .unwrap()
                    .get_or_insert_with(|| record.id.clone())
                    .clone();
                if stuck == record.id {
                    std::future::pending::<()>().await;
                }
                self.answered.lock().unwrap().push(record.id.clone());
                Ok(json!({"answer":"withdrawn"}))
            }
        }
        let store = test_store();
        let context = RelayContext {
            session: "worker".into(),
            harness: "opencode".into(),
            project_root: "/tmp/project".into(),
            project_id: None,
            facts: Value::Null,
            origin: None,
            scope: Some(
                json!({"owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},"ref":"ended","scope_epoch":1}),
            ),
        };
        for query in ["a", "b", "c"] {
            store
                .begin_relay(
                    "plexus",
                    "web_search",
                    &context,
                    &json!({"name":"web_search","arguments":{"query":query}}),
                    1,
                )
                .unwrap();
        }
        let port = Port {
            stuck: Default::default(),
            answered: Default::default(),
        };
        // The first call never answers and uses up the whole budget; the two
        // calls it didn't reach are given back.
        let budget = std::time::Duration::from_secs(1);
        assert_eq!(withdraw_ended(&store, &port, 10, budget).await.unwrap(), 0);
        // The next pass sends those two first; the stuck one is still leased.
        assert_eq!(withdraw_ended(&store, &port, 11, budget).await.unwrap(), 2);
        assert_eq!(port.answered.lock().unwrap().len(), 2);
        // Once its lease ends the stuck call is tried again, alone.
        assert_eq!(
            withdraw_ended(&store, &port, 60_010, budget).await.unwrap(),
            0
        );
    }
}
