//! Only the supervised harness may settle core's issued deliveries.
use prefrontal_core_store::harness_delivery::Callback;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use subc_protocol::{ErrorBody, Principal};

pub const RECEIPT: &str = "delivery.receipt";
pub fn handles(method: &str) -> bool {
    method == RECEIPT
}

pub fn dispatch(
    store: &AlfonsoCoreStore,
    principal: Option<&Principal>,
    method: &str,
    params: Value,
    now: i64,
) -> Result<Value, ErrorBody> {
    if !matches!(principal, Some(Principal::Reserved { module_id }) if module_id == crate::flow_relay::HARNESS_MODULE_ID)
    {
        return Err(ErrorBody::new(
            "unauthorized_caller",
            "only the reserved harness module may settle deliveries",
        ));
    }
    match method {
        RECEIPT => {
            let callback: Callback = serde_json::from_value(params)
                .map_err(|e| ErrorBody::new("invalid_request", e.to_string()))?;
            store
                .settle_harness_delivery(callback, now)
                .map_err(|e| ErrorBody::new(e.code, e.message))?;
            Ok(json!({"ok":true}))
        }
        _ => Err(ErrorBody::new("unknown_method", method)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::effects::{store::EffectStore, types::RecordIntentInput};

    #[test]
    fn only_reserved_harness_carrier_can_settle() {
        let dir = prefrontal_core_store::ScratchDir::new("harness-delivery-ops");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "harness-delivery-ops-test",
                dir.join("store.db").to_string_lossy(),
            ))
            .unwrap();
        store
            .record_intent(
                &RecordIntentInput {
                    effect_id: "live".into(),
                    task_id: None,
                    effect_type: "notify_parent".into(),
                    target_session: Some("session".into()),
                    owner_provider: "provider".into(),
                    intent_epoch: 1,
                    transport: Some("live_server".into()),
                    payload_json: json!({"parts":[{"type":"text","text":"notice"}]}).to_string(),
                    reconcile_deadline: None,
                },
                100,
            )
            .unwrap();
        let harness = Principal::Reserved {
            module_id: crate::flow_relay::HARNESS_MODULE_ID.into(),
        };
        let native: Value = serde_json::from_str(include_str!(
            "../../prefrontal-core-store/src/harness_delivery/fixtures/landed_native.json"
        ))
        .unwrap();
        for caller in [
            None,
            Some(Principal::Reserved {
                module_id: "basal".into(),
            }),
            Some(Principal::Unverified),
            Some(Principal::Direct),
        ] {
            let mut request = native.clone();
            request["principal"] = json!("thalamus-harness");
            assert_eq!(
                dispatch(&store, caller.as_ref(), RECEIPT, request, 200)
                    .unwrap_err()
                    .code,
                "unauthorized_caller"
            );
        }
        assert_eq!(
            dispatch(&store, Some(&harness), RECEIPT, native, 200)
                .unwrap_err()
                .code,
            "unknown_effect",
            "the reserved harness passes admission"
        );
    }
}
