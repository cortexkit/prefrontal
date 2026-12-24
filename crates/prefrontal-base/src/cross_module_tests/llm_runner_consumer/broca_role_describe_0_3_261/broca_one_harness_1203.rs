use crate::llm_runner_consumer::broca_role_describe_0_3_261::broca_one_harness_1203::{
    reply, HELLO_ROUTING_SLOT, ROLE_DESCRIBE_SERVES,
};
use serde_json::{json, Value};
use std::collections::BTreeSet;

#[cfg(test)]
#[test]
fn broca_one_harness_hello_slot_reads() {
    let slot: Value = serde_json::from_slice(HELLO_ROUTING_SLOT).expect("hello slot is JSON");

    // The harness list is the member prefrontal reads: one harness, `broca`.
    // `harness_limits` rides beside it and changes nothing about this projection.
    assert_eq!(slot["runner"]["harnesses"], json!(["broca"]));
    assert!(slot["runner"]["harness_limits"]["broca"].is_object());
    let catalog = vec![json!({"module_id": "broca", "role_declarations": {"routing/v1": slot}})];
    assert_eq!(
        crate::agent_details::runner_harnesses_from_catalog(&catalog).get("broca"),
        Some(&BTreeSet::from(["broca".to_owned()])),
    );

    // The account-ownership reader checks the runner's declaration against the
    // members the pinned routing role accepts, so the routing-accepted
    // `workload` member no longer breaks the read: the slot yields its
    // declared `true`. Routing ignores a member it doesn't know, so the read
    // does too.
    assert_eq!(slot["runner"]["follows_account_choice"], json!(true));
    let broca = catalog_entry("broca", &slot);
    let follows = |modules: &[subc_control::CatalogEntry]| {
        crate::llm_runner_consumer::account_routing::declaration_follows_account_choice(
            modules, "broca",
        )
    };
    assert_eq!(follows(&[broca.clone()]), Some(true));
    let mut unknown = slot.clone();
    unknown["consumers"][0]["bogus"] = json!(1);
    assert_eq!(follows(&[catalog_entry("broca", &unknown)]), Some(true));
    // A member routing accepts beyond the original three, such as a consumer
    // `title`, keeps the read working.
    let mut titled = slot.clone();
    titled["consumers"][0]["title"] = json!("Runner work");
    assert_eq!(follows(&[catalog_entry("broca", &titled)]), Some(true));

    // With the declared flag recovered, this runner's apikey route is
    // runner-owned, so core defers to the runner's credential instead of
    // pinning its own key-pool account onto the send. `Some(true)` is also
    // exactly the case the ownership WARN skips.
    let describe = reply(ROLE_DESCRIBE_SERVES);
    assert!(crate::llm_runner_consumer::account_routing::routes_method(
        Some(&describe),
        "apikey"
    ));
    let ownership = crate::llm_runner_consumer::account_routing::AccountOwnership::from_sources(
        "broca".into(),
        Some(&describe),
        Some(true),
    );
    assert!(ownership.runner_owned());
}

#[cfg(test)]
fn catalog_entry(module: &str, slot: &Value) -> subc_control::CatalogEntry {
    let mut declarations = std::collections::BTreeMap::new();
    declarations.insert(
        cortexkit_role_routing::ROLE_DECLARATIONS_KEY.to_owned(),
        serde_json::from_value(slot.clone()).expect("slot is an object"),
    );
    subc_control::CatalogEntry::new(module, vec![], vec![])
        .with_nonce_verified(true)
        .with_role_declarations(declarations)
}
