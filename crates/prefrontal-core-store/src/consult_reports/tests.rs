use super::*;
use crate::work_graph_fixtures::spec_test::{SeedSpecCampaign, SpecCampaignFixture};
use prefrontal_core::campaign::{CampaignPhase, CampaignStore, MutationOutcome, SpecFailureNotice};
use serde_json::json;

/// A campaign that fails and the notice that tells its owner are one change, so
/// a program that stops right after it leaves nobody without the news.
#[test]
fn a_campaign_fails_together_with_its_owners_notice() {
    let scratch = crate::ScratchDir::new("spec-failure-notice");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "spec-failure-notice",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store.register_inbox_test_heads_for_parents().unwrap();
    let id = "ct_failed_with_notice";
    store
        .seed_spec_campaign(
            &SpecCampaignFixture {
                campaign_id: id.into(),
                caller_kind: "primary".into(),
                caller_session: Some("parent".into()),
                caller_directory: "/tmp/project".into(),
                prompt_json: "{}".into(),
                resolved_scope_json: "{}".into(),
                roster_json: "[]".into(),
                selection_mode: "roster".into(),
                effective_config_json: None,
                available_models_json: "[]".into(),
                exclude_route_keys_json: "[]".into(),
                subscription_keys_json: "[]".into(),
                caller_provider_id: "provider".into(),
                panel_context: None,
                caller_harness: None,
                caller_identity: Some(crate::ProjectIdentitySnapshot {
                    origin_dir: "/tmp/project".into(),
                    project_id: "fixture-project".into(),
                    provisional: false,
                    provisional_since: None,
                }),
            },
            10,
        )
        .unwrap();
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE consult SET consult_kind='spec',phase='merge',round=0,phase_epoch=3 WHERE consult_id=?1",
                [id],
            )?;
            conn.execute(
                "UPDATE campaign SET phase='merge',round_cursor=0,phase_epoch=3 WHERE campaign_id=?1",
                [id],
            )
        })
        .unwrap();
    let report = "/tmp/project/consult-ct_failed_with_notice.md";
    let notice = SpecFailureNotice {
        caller_session: "parent".into(),
        payload: json!({
            "campaign_id": id,
            "path": report,
            "parts": [{"type": "text", "text": "The campaign failed."}],
        }),
    };
    let fail = |epoch| {
        store
            .cancel_spec_with_notice(id, CampaignPhase::Merge, epoch, "failed", Some(&notice), 20)
            .unwrap()
    };
    let told = || {
        store
            .with_read(|conn| {
                conn.prepare(
                    "SELECT json_extract(source_json,'$.payload.path') FROM inbox_item
                     WHERE family='spec_caller_notice' AND json_extract(source_json,'$.key')=?1",
                )?
                .query_map([crate::inbox::spec_failure_notice_key(id)], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
    };

    assert_eq!(fail(2), MutationOutcome::LostGeneration);
    assert!(told().is_empty(), "a write that lost tells nobody");
    assert_eq!(fail(3), MutationOutcome::Applied);
    assert_eq!(told(), [report]);
    let ended = store.ended_consult_reports_since(15).unwrap();
    assert_eq!(ended.failed_specs, [id]);
    assert!(store
        .ended_consult_reports_since(21)
        .unwrap()
        .failed_specs
        .is_empty());
}
