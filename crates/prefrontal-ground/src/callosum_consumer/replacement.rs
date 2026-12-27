use std::{path::Path, time::Duration};

use prefrontal_core_store::{replaced_computer::Replacement, AlfonsoCoreStore};
use serde::Deserialize;
use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer, SubscribeOptions};
use subc_protocol::{BindIdentity, RouteTarget};

use super::{CALLOSUM_MODULE_ID, CALL_TIMEOUT};

const CAPABILITY: &str = "replacement/v1";
const WATCH: &str = "callosum.replacement_watch";
const READ: &str = "callosum.replacement_read";
const RETRY: Duration = Duration::from_secs(5);

#[derive(Deserialize)]
struct Reply {
    replacement: Option<Replacement>,
}

fn decode(bytes: &[u8]) -> Option<Replacement> {
    serde_json::from_slice::<Reply>(bytes)
        .ok()?
        .replacement
        .filter(|row| (1..=128).contains(&row.id.chars().count()))
}

fn advertised(modules: &[serde_json::Value]) -> bool {
    modules.iter().any(|module| {
        module["module_id"] == CALLOSUM_MODULE_ID
            && module["capabilities"]["provides"]
                .as_array()
                .is_some_and(|provides| provides.iter().any(|entry| entry == CAPABILITY))
    })
}

/// A lost watch only changes how we read the verdict. It cannot revoke one.
pub async fn follow(
    connection_file: &Path,
    catalog: &crate::catalog_follower::CatalogSlot,
    store: &AlfonsoCoreStore,
    mut observed: impl FnMut(Replacement) -> bool,
) {
    loop {
        if let Ok(modules) =
            crate::catalog_follower::read_daemon_catalog_modules(connection_file, catalog).await
        {
            let declared = advertised(&modules);
            if let Err(error) =
                store.replacement_capability_observed(declared, crate::clock::now_ms())
            {
                tracing::warn!(%error, "could not wake inbox after the replacement capability read");
            }
            if declared {
                let _ = read_or_watch(connection_file, store, &mut observed).await;
            }
        }
        tokio::time::sleep(RETRY).await;
    }
}

async fn read_or_watch(
    connection_file: &Path,
    store: &AlfonsoCoreStore,
    observed: &mut impl FnMut(Replacement) -> bool,
) -> Option<()> {
    let consumer = tokio::time::timeout(
        CALL_TIMEOUT,
        SubcConsumer::connect(connection_file, ConsumerOptions::default()),
    )
    .await
    .ok()?
    .ok()?;
    let target = RouteTarget::ManagementSurface {
        module_id: CALLOSUM_MODULE_ID.into(),
    };
    let identity = BindIdentity::new(prefrontal_core::MODULE_ID, "callosum-replacement");
    if store
        .automatic_work_wait_until(crate::clock::now_ms())
        .is_some()
    {
        let _ = read(&consumer, &target, &identity, store, observed).await;
    }
    let watch = tokio::time::timeout(
        CALL_TIMEOUT,
        crate::route_open::subscribe(
            &consumer,
            target.clone(),
            identity.clone(),
            super::remote_providers::request(WATCH),
            SubscribeOptions::default(),
        ),
    )
    .await;
    if let Ok(Ok(mut stream)) = watch {
        let mut tick = tokio::time::interval(RETRY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            let bytes = tokio::select! {
                bytes = stream.events().recv() => bytes,
                _ = tick.tick() => {
                    // A watch can survive a long computer sleep without a new
                    // event. Read rather than treating that silence as an answer.
                    if store.automatic_work_wait_until(crate::clock::now_ms()).is_some() {
                        break;
                    }
                    continue;
                }
            };
            let Some(bytes) = bytes else { break };
            if let Some(replacement) = decode(&bytes) {
                if !observed(replacement) {
                    // A fresh read can recover a storage failure even if Callosum remains quiet.
                    break;
                }
            }
        }
    }
    read(&consumer, &target, &identity, store, observed).await
}

async fn read(
    consumer: &SubcConsumer,
    target: &RouteTarget,
    identity: &BindIdentity,
    store: &AlfonsoCoreStore,
    observed: &mut impl FnMut(Replacement) -> bool,
) -> Option<()> {
    let requested_at = crate::clock::now_ms();
    store.automatic_work_wait_until(requested_at);
    let bytes = crate::route_open::call(
        consumer,
        target.clone(),
        identity.clone(),
        super::remote_providers::request(READ),
        CallOptions {
            timeout: CALL_TIMEOUT,
            ..Default::default()
        },
    )
    .await
    .ok()?;
    let wire: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    if !wire.get("replacement")?.is_null() {
        observed(decode(&bytes)?).then_some(())?;
    }
    if let Err(error) = store.replacement_read_answered(requested_at, crate::clock::now_ms()) {
        tracing::warn!(%error, "could not wake inbox after the replacement read");
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core_store::replaced_computer::ReplacementState;
    use serde_json::{json, Value};

    fn recordings() -> Value {
        serde_json::from_str(include_str!(
            "../../../../test-vectors/callosum-replacement-v1/cases.json"
        ))
        .unwrap()
    }

    fn decode_value(wire: &Value) -> Option<Replacement> {
        decode(&serde_json::to_vec(wire).unwrap())
    }

    #[test]
    fn replaced_computer_replays_the_callosum_read_and_watch_recordings() {
        let recording = recordings();
        let read = |name| {
            let case = recording["cases"]
                .as_array()
                .unwrap()
                .iter()
                .find(|case| case["name"] == name)
                .unwrap();
            assert_eq!(case["request"], json!({"method":READ,"params":{}}));
            &case["reply"]
        };
        let dir = prefrontal_core_store::ScratchDir::new("replacement-callosum");
        let path = dir.join("store.db");
        let store = prefrontal_core_store::open_migrated_for_tests(
            &prefrontal_core_store::dev_descriptor("replacement-callosum", path.to_string_lossy()),
        )
        .unwrap();
        let deliver = |wire: &Value| {
            if let Some(row) = decode_value(wire) {
                store.observe_computer_replacement(row, 99).unwrap();
            }
        };
        assert!(!advertised(&[]));
        assert!(!advertised(&[
            json!({"module_id":"callosum","capabilities":{"provides":[]}})
        ]));
        assert!(advertised(&[
            json!({"module_id":"callosum","capabilities":{"provides":["replacement/v1"]}})
        ]));
        assert!(store.replaced_computer().unwrap().is_none());
        let sent = |method| {
            serde_json::from_slice::<Value>(&super::super::remote_providers::request(method))
                .unwrap()
        };
        assert_eq!(sent(WATCH), recording["watch"]["request"]);
        assert_eq!(sent(READ), json!({"method":READ,"params":{}}));
        let watch = recording["watch"]["notices"].as_array().unwrap();
        let [initial, replaced, kept] = watch.as_slice() else {
            panic!("expected a null, replaced, kept watch")
        };
        deliver(read("read_null"));
        deliver(initial);
        assert!(store.replaced_computer().unwrap().is_none());

        deliver(replaced);
        let named = store.active_computer_replacement().unwrap().unwrap();
        assert_eq!(named.by.as_deref(), Some("Studio"));
        assert_eq!(named.at_ms, 1_798_286_400_000);
        assert_eq!(
            decode_value(read("read_replaced_named")),
            Some(named.clone())
        );
        for wire in [initial, &json!({"code":"fed_not_ready"}), &json!(false)] {
            deliver(wire);
            assert_eq!(
                store.active_computer_replacement().unwrap().as_ref(),
                Some(&named)
            );
        }
        deliver(kept);
        let kept = store.replaced_computer().unwrap().unwrap().replacement;
        assert_eq!(kept.state, ReplacementState::Kept);
        assert_eq!(kept.id, named.id);
        assert_eq!(kept.at_ms, named.at_ms);
        assert_eq!(decode_value(read("read_kept")), Some(kept));
        deliver(read("read_replaced_named"));
        assert!(store.active_computer_replacement().unwrap().is_none());

        deliver(read("read_replaced_without_name"));
        let unnamed = store.active_computer_replacement().unwrap().unwrap();
        assert!(unnamed.by.is_none());
        assert!(unnamed.at_ms > named.at_ms);
        assert_ne!(unnamed.id, named.id);
    }

    #[test]
    fn replaced_computer_reader_treats_the_id_as_opaque_and_ignores_unknown_members() {
        let mut wire = recordings()["watch"]["notices"][1].clone();
        wire["unknown"] = json!([]);
        wire["replacement"]["unknown"] = json!(true);
        let id = "é-".repeat(64);
        wire["replacement"]["id"] = json!(id);
        assert_eq!(decode_value(&wire).unwrap().id, id);
        for invalid in [String::new(), "a".repeat(129)] {
            wire["replacement"]["id"] = json!(invalid);
            assert!(decode_value(&wire).is_none());
        }
    }
}
