use super::*;

/// A validation-only campaign has no slice, check or question left that would
/// wake its owner once its rounds agree, so the step to Done must say it ended.
/// When the owner accepted a round that still had blocking findings, the notice
/// would be wrong, and that owner has just answered the question about it.
#[test]
fn a_finished_validation_only_campaign_tells_its_owner_once_unless_findings_still_block() {
    let (dir, store) = fresh_store();
    for (campaign, blocking, expected) in [
        ("ct_validation_clean", 0, 1),
        ("ct_validation_blocked", 2, 0),
    ] {
        prepare_spec_dispatch(&store, campaign);
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE consult SET phase='synthesize',round=-1 WHERE consult_id=?1",
                    [campaign],
                )?;
                c.execute(
                    "UPDATE campaign SET phase='synthesize',round_cursor=-1 WHERE campaign_id=?1",
                    [campaign],
                )?;
                c.execute(
                    "INSERT INTO spec_validation(consult_id,validation_only,requested_at) VALUES (?1,1,1)",
                    [campaign],
                )?;
                c.execute(
                    "INSERT INTO synthesis_result(consult_id,attempt_id,result_json,mechanical,created_at)
                     VALUES (?1,?1||'-aggregator','{\"slice_plan\":null}',0,1)",
                    [campaign],
                )?;
                c.execute(
                    "INSERT INTO spec_round(campaign_id,round,finding_counts_json,findings_json,
                         accepted_sections_json,validation_json,created_at)
                     VALUES (?1,7,json_object('blocking',?2),'[]','{}','{}',1)",
                    params![campaign, blocking],
                )
            })
            .unwrap();
        let row = store.get_campaign(campaign).unwrap().unwrap();
        let finish = || {
            store
                .transition_campaign(
                    campaign,
                    row.lease_generation,
                    CampaignPhase::Synthesize,
                    row.phase_epoch,
                    CampaignPhase::Done,
                    -1,
                    now_ms(),
                )
                .unwrap()
        };
        assert_eq!(finish(), MutationOutcome::Applied);
        assert_ne!(finish(), MutationOutcome::Applied);
        let texts = store
            .with_conn(|c| {
                c.prepare(
                    "SELECT json_extract(source_json,'$.payload.parts[0].text') FROM inbox_item
                     WHERE family='spec_caller_notice'
                       AND json_extract(source_json,'$.payload.campaign_id')=?1",
                )?
                .query_map([campaign], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap();
        assert_eq!(texts.len(), expected, "{campaign}: {texts:?}");
        if let Some(text) = texts.first() {
            assert!(
                text.contains(&format!(
                    "The rounds of spec campaign {campaign} are finished and found nothing that blocks it. No work was started, because the draft says validation_only. Read the result with work(action=\"show\", id=\"{campaign}\")."
                )),
                "{text}"
            );
        }
    }
    let _ = std::fs::remove_dir_all(dir);
}
