use crate::work_graph_fixtures::spec_test::{SeedSpecCampaign, SpecCampaignFixture};
use prefrontal_core::campaign::{CampaignPhase, CampaignStore, MutationOutcome, SpecFailureNotice};
use serde_json::json;

fn seed_campaign(store: &crate::AlfonsoCoreStore, id: &str) {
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
}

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
    seed_campaign(&store, id);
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
            "report_bytes": 40,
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
    let ended = store
        .ended_consult_report_page(15, &Default::default(), None, 1)
        .unwrap();
    assert_eq!(
        ended.failed_specs,
        [crate::FailedSpecReport {
            campaign_id: id.into(),
            path: Some(report.into()),
            bytes: Some(40),
        }]
    );
    let tail = store
        .ended_consult_report_page(15, &ended.next.unwrap(), None, 1)
        .unwrap();
    assert!(
        tail.failed_specs.is_empty(),
        "the next page advances past that campaign"
    );
    assert!(store
        .ended_consult_report_page(21, &Default::default(), None, 20)
        .unwrap()
        .failed_specs
        .is_empty());
}

/// Notices written before `source_json` had the report's path carry it only in the
/// payload they render from. An update can stop the program that wrote such a
/// notice right before its report is in place.
#[test]
fn a_report_announced_by_an_older_version_is_found() {
    use crate::inbox::{legacy_prompt_notice, CONSULT_COMPLETION, CONSULT_COMPLETION_TEMPLATE};

    let scratch = crate::ScratchDir::new("older-report-notice");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "older-report-notice",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store.register_inbox_test_heads_for_parents().unwrap();
    let id = "ct_older_notice";
    seed_campaign(&store, id);
    let report = "/tmp/project/consult-ct_older_notice.md";
    let post = |attempt: &str, payload: serde_json::Value| {
        let notice = legacy_prompt_notice(
            CONSULT_COMPLETION,
            CONSULT_COMPLETION_TEMPLATE,
            format!("{CONSULT_COMPLETION}:{id}:{attempt}"),
            &payload.to_string(),
            format!("the consult record {id}"),
            json!({"consult_id": id, "attempt": attempt}),
        );
        let outcome = store
            .inbox_insert_consult_notice(id, "parent", &notice, 20)
            .unwrap();
        assert!(matches!(
            outcome,
            crate::inbox::CoreNoticeOutcome::Inserted { .. }
        ));
    };
    post(
        "waiting",
        json!({"parts": [{"type": "text", "text": "The consult is waiting."}]}),
    );
    post(
        "3",
        json!({"path": report, "parts": [{"type": "text", "text": "The consult ended."}]}),
    );

    let page = store
        .ended_consult_report_page(15, &Default::default(), None, 1)
        .unwrap();
    assert_eq!(
        page.announced,
        [crate::AnnouncedConsultReport {
            consult_id: id.into(),
            path: report.into(),
            staged: None,
            bytes: None,
        }]
    );
    let tail = store
        .ended_consult_report_page(15, &page.next.unwrap(), None, 1)
        .unwrap();
    assert!(
        tail.announced.is_empty(),
        "the next page advances past that notice"
    );
}
