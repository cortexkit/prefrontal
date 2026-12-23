//! Only the supervised harness may recheck and settle core's issued deliveries.
use prefrontal_core_store::harness_delivery::Callback;
use prefrontal_core_store::{AlfonsoCoreStore, DeliveryCurrentness};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::{ErrorBody, Principal};

pub const STILL_CURRENT: &str = "delivery.still_current";
pub const RECEIPT: &str = "delivery.receipt";
pub fn handles(method: &str) -> bool {
    matches!(method, STILL_CURRENT | RECEIPT)
}

#[derive(Deserialize)]
struct CurrentRequest {
    effect_id: String,
    session: String,
    class: CurrentClass,
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum CurrentClass {
    Steer,
    Queue,
    SystemNotice,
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
            "only the reserved harness module may recheck or settle deliveries",
        ));
    }
    match method {
        STILL_CURRENT => {
            let r: CurrentRequest = serde_json::from_value(params)
                .map_err(|e| ErrorBody::new("invalid_request", e.to_string()))?;
            let _class = r.class;
            let current = store
                .delivery_still_current(&r.effect_id, &r.session, now)
                .map_err(|e| ErrorBody::new("store_error", e))?;
            match current {
                DeliveryCurrentness::Current => Ok(json!({"current":true})),
                DeliveryCurrentness::UnknownEffect => Err(ErrorBody::new(
                    "unknown_effect",
                    "core never issued this effect id",
                )),
                DeliveryCurrentness::Withdrawn => Ok(json!({"current":false,"reason":"withdrawn"})),
                DeliveryCurrentness::Superseded => {
                    Ok(json!({"current":false,"reason":"superseded"}))
                }
                DeliveryCurrentness::SessionGone => {
                    Ok(json!({"current":false,"reason":"session_gone"}))
                }
            }
        }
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
    fn only_reserved_harness_carrier_can_recheck_or_settle() {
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
        let query = json!({"effect_id":"live","session":"session","class":"system_notice"});
        assert_eq!(
            dispatch(&store, Some(&harness), STILL_CURRENT, query.clone(), 200).unwrap(),
            json!({"current":true})
        );
        let mut unknown = query.clone();
        unknown["effect_id"] = json!("unknown");
        assert_eq!(
            dispatch(&store, Some(&harness), STILL_CURRENT, unknown, 200)
                .unwrap_err()
                .code,
            "unknown_effect"
        );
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
            for (method, mut request) in [(STILL_CURRENT, query.clone()), (RECEIPT, native.clone())]
            {
                request["principal"] = json!("thalamus-harness");
                assert_eq!(
                    dispatch(&store, caller.as_ref(), method, request, 200)
                        .unwrap_err()
                        .code,
                    "unauthorized_caller"
                );
            }
        }
        assert_eq!(
            dispatch(&store, Some(&harness), RECEIPT, native, 200)
                .unwrap_err()
                .code,
            "unknown_effect",
            "the reserved harness passes admission for callbacks too"
        );
    }
}
