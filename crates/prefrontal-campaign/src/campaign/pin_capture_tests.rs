use super::pin_test_support::{gather_source, INVALID_ROLE_SOURCE};
use super::role_pin_map;
use prefrontal_base::persona::role::embedded_base::TestRoleRevisions;
use prefrontal_base::persona::test_support::{role_request, Env};
use prefrontal_base::persona::wire::OP_MATERIAL;
use prefrontal_base::persona::{self, role};
use prefrontal_core::{
    campaign::CampaignStore, consult::ConsultStore,
    store::role_good_revision::RoleGoodRevisionStore,
};

#[test]
fn review_refused_fire_cannot_replace_last_served_good_source() {
    let e = Env::new("capture-good");
    let revisions = TestRoleRevisions::default();
    revisions.set("spec.gather", &gather_source("ORIGINAL", "any", "any"));
    let original = e.dispatch(
        OP_MATERIAL,
        role_request("spec.gather", "call:original"),
        "operator",
    );
    assert!(
        original["bytes_utf8"]
            .as_str()
            .unwrap_or("")
            .starts_with("ORIGINAL"),
        "{original}"
    );
    revisions.set(
        "spec.gather",
        &gather_source("NEVER_DISPATCHED", "any", "any"),
    );
    revisions.set("spec.member", INVALID_ROLE_SOURCE);
    let refusal = role_pin_map::capture_spec_campaign_role_pins(
        &e.store,
        "refused-fire",
        &e.project,
        Some("operator"),
        &persona::ToolCatalog::default(),
        "[\"openai/gpt-5\"]",
    )
    .expect_err("second role must refuse the whole fire capture");
    assert!(
        refusal
            .message
            .starts_with("could not capture `spec.member`"),
        "{refusal:?}"
    );
    assert!(e.store.get_consult("refused-fire").unwrap().is_none());
    assert!(e
        .store
        .get_campaign_role_pin("refused-fire", "spec.gather")
        .unwrap()
        .is_none());
    revisions.set("spec.gather", INVALID_ROLE_SOURCE);
    let next = e.dispatch(
        OP_MATERIAL,
        role_request("spec.gather", "call:after-refusal"),
        "operator",
    );
    assert_eq!(
        next["bytes_utf8"], original["bytes_utf8"],
        "a refused capture must not replace the last successfully served fallback"
    );
    assert_eq!(
        e.store
            .list_role_good_revisions("spec.gather", &e.scope())
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        role::good::fetch_good_revisions(None, "spec.gather", &e.scope())
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn captured_history_survives_completion_serialization_but_publishes_only_with_pins() {
    let e = Env::new("capture-publish");
    let revisions = TestRoleRevisions::default();
    revisions.set("spec.gather", &gather_source("ADMITTED", "any", "any"));
    let records = role_pin_map::capture_spec_campaign_role_pins(
        &e.store,
        "admitted-fire",
        &e.project,
        Some("operator"),
        &persona::ToolCatalog::default(),
        "[\"openai/gpt-5\"]",
    )
    .unwrap();
    assert!(e
        .store
        .list_role_good_revisions("spec.gather", &e.scope())
        .unwrap()
        .is_empty());
    assert!(
        role::good::fetch_good_revisions(None, "spec.gather", &e.scope())
            .unwrap()
            .is_empty()
    );
    assert!(e
        .store
        .get_campaign_role_pin("admitted-fire", "spec.gather")
        .unwrap()
        .is_none());
    let records: Vec<prefrontal_base::persona::ops::CapturedCampaignRoleMaterial> =
        serde_json::from_value(serde_json::to_value(records).unwrap()).unwrap();
    role_pin_map::publish_spec_campaign_role_pins(&e.store, &records).unwrap();
    assert_eq!(
        e.store
            .list_role_good_revisions("spec.gather", &e.scope())
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        role::good::fetch_good_revisions(None, "spec.gather", &e.scope())
            .unwrap()
            .len(),
        1
    );
    assert!(e
        .store
        .get_campaign_role_pin("admitted-fire", "spec.gather")
        .unwrap()
        .unwrap()
        .bytes_utf8
        .starts_with("ADMITTED"));
    revisions.set("spec.gather", INVALID_ROLE_SOURCE);
    let served = e.dispatch(
        OP_MATERIAL,
        role_request("spec.gather", "call:after-admission"),
        "operator",
    );
    assert!(served["bytes_utf8"]
        .as_str()
        .is_some_and(|bytes| bytes.starts_with("ADMITTED")));
}
