//! `work show` for parked spec campaigns: the line naming what each one waits for.

use super::*;

#[test]
fn slices_of_a_new_project_name_the_first_slice_they_wait_for() {
    let store = fresh_store("work-campaign-new-project.db");
    let id = "ct_new_project_show";
    let slice = |title: &str, dependencies: Vec<usize>| {
        prefrontal_core::work_graph::types::MintSliceInput {
            title: title.into(),
            acceptance_criteria: vec!["ready".into()],
            dependencies,
            file_fence: vec![],
            description: None,
        }
    };
    mint_graph_fixture(
        &store,
        &prefrontal_core::work_graph::types::MintGraphInput {
            campaign_id: id.into(),
            revision: 1,
            rigor: prefrontal_core::work_graph::types::RigorLevel::R1,
            epic_title: "New project".into(),
            spec_document_ref: "draft.md".into(),
            slices: vec![
                slice("alpha", vec![]),
                slice("beta", vec![]),
                slice("gamma", vec![1]),
            ],
        },
    );
    prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(
        store.as_ref(),
        &campaign_input(id),
        now_ms(),
    )
    .unwrap();
    prefrontal_base::worktree::new_project::set_first_slice_wait(id, Some("s1"));
    let view = dispatch("campaign_view", json!({"id": id}), &store).unwrap();
    let rendered = prefrontal_core_module::work_view_render::dispatch(
        prefrontal_core_module::work_view_render::OP_RENDER_SHOW,
        &json!({"value": view, "now_ms": now_ms()}),
    )
    .unwrap();
    let text = rendered["rendered_text"].as_str().unwrap();
    for line in [
        format!("wi:{id}:1:s1 · alpha · ready"),
        format!("wi:{id}:1:s2 · beta · waits for s1: this project has no source files yet, so its first slice runs alone"),
        format!("wi:{id}:1:s3 · gamma · blocked on s1"),
    ] {
        assert!(text.lines().any(|shown| shown == line), "{line}\n{text}");
    }
}

#[test]
fn owner_parked_seating_wall_names_its_wait_through_work_show() {
    let (store, database_path) = fresh_store_with_path("work-campaign-seating-park");
    let id = "ct_seating_park_show";
    let answered_at = 1_792_587_976_000_i64;
    prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(
        store.as_ref(),
        &campaign_input(id),
        answered_at,
    )
    .unwrap();
    let conn = rusqlite::Connection::open(&database_path).unwrap();
    conn.execute(
        "UPDATE consult SET phase='spec_rounds_pending',round=-1 WHERE consult_id=?1",
        [id],
    )
    .unwrap();
    conn.execute(
        "UPDATE campaign SET phase='spec_rounds_pending',round_cursor=-1,
         holding_reason='rounds_deferred_to_later_slice' WHERE campaign_id=?1",
        [id],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO ask_requests
         (request_id,recipient_kind,asker_session_id,task_id,parent_session_id,
          question,blocking,asked_at,answer,answered_at,options_json)
         VALUES (?1,'parent_session',?2,?2,'parent',?3,1,?4,?5,?6,?7)",
        rusqlite::params![
            format!("owner-loop-wall-{id}-seating"),
            id,
            format!("SPEC! {id} seating_shortfall\nCampaign {id} is parked because only 1 of 4 roster seats are live. Evidence: no selector detail. Options: continue with the seats available; keep parked."),
            answered_at - 47_000,
            "KEEP   PARKED, please.",
            answered_at,
            r#"[{"label":"continue with the seats available"},{"label":"keep parked"}]"#,
        ],
    )
    .unwrap();
    drop(conn);

    let view = dispatch("campaign_view", json!({"id": id}), &store).unwrap();
    let rendered = prefrontal_core_module::work_view_render::dispatch(
        prefrontal_core_module::work_view_render::OP_RENDER_SHOW,
        &json!({"value": view, "now_ms": now_ms()}),
    )
    .unwrap();
    let text = rendered["rendered_text"].as_str().unwrap();
    assert!(text.contains("spec_rounds_pending · round -1"), "{text}");
    let waits: Vec<_> = text
        .lines()
        .filter(|line| line.starts_with("Parked by your answer at "))
        .collect();
    assert_eq!(waits.len(), 1, "{text}");
    let line = waits[0];
    for expected in [
        "seating_shortfall",
        "1 of 4 roster seats are live",
        "\"KEEP   PARKED, please.\"",
        "2026-10-21T13:06:16Z",
        &format!("work(action=\"spec\", id=\"{id}\")"),
    ] {
        assert!(line.contains(expected), "missing {expected:?} in {line}");
    }
    let _ = std::fs::remove_file(&database_path);
}

#[test]
fn owner_parked_campaign_names_its_wait_through_work_show() {
    use prefrontal_core_store::{InsertSpecDecisionInput, SpecDecisionKind};
    let (store, database_path) = fresh_store_with_path("work-campaign-owner-park");
    let campaign_id = "ct_owner_park_show";
    prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(
        store.as_ref(),
        &campaign_input(campaign_id),
        now_ms(),
    )
    .unwrap();
    let ask_id = format!("owner-loop-{campaign_id}-r2");
    // Fixed owner-answer timestamp for the wait projection.
    let answered_at = 1_792_587_976_000_i64;
    let connection = rusqlite::Connection::open(&database_path).unwrap();
    connection
        .execute(
            "UPDATE consult SET phase='fanout', round=3, consult_kind='spec' WHERE consult_id=?1",
            [campaign_id],
        )
        .unwrap();
    connection
        .execute(
            "UPDATE campaign SET phase='fanout', round_cursor=3,
             holding_reason='escalation_parked' WHERE campaign_id=?1",
            [campaign_id],
        )
        .unwrap();
    connection
        .execute(
            "INSERT INTO ask_requests
             (request_id,recipient_kind,asker_session_id,task_id,parent_session_id,
              question,blocking,asked_at,answer,answered_at)
             VALUES (?1,'parent_session',?2,?2,'review-owner','Fold, continue or park?',
                     1,?3,'park for chair rulings',?4)",
            rusqlite::params![ask_id, campaign_id, answered_at - 47_000, answered_at],
        )
        .unwrap();
    drop(connection);
    store
        .insert_spec_decision(&InsertSpecDecisionInput {
            campaign_id: campaign_id.to_string(),
            round_index: 2,
            kind: SpecDecisionKind::OwnerAnswer,
            verdict: None,
            trigger: None,
            trajectory_json: "[]".to_string(),
            novelty_rate: None,
            chair_supply_ids_json: "[]".to_string(),
            section_citations_json: "[]".to_string(),
            payload_text: json!({"decision": "park", "answer": "park for chair rulings"})
                .to_string(),
            actor: "campaign_owner".to_string(),
            created_at_ms: answered_at,
        })
        .unwrap();

    let view = dispatch("campaign_view", json!({"id": campaign_id}), &store).unwrap();
    let expected = format!(
        "Parked by your answer to {ask_id} at 2026-10-21T13:06:16Z: \"park for chair rulings\". It waits for you to refire it with work(action=\"spec\", id=\"{campaign_id}\")."
    );
    assert_eq!(view["campaign"]["waitsFor"], json!(expected));
    let rendered = prefrontal_core_module::work_view_render::dispatch(
        prefrontal_core_module::work_view_render::OP_RENDER_SHOW,
        &json!({"value": view, "now_ms": now_ms()}),
    )
    .unwrap()["rendered_text"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(rendered.contains(&expected), "{rendered}");
    let _ = std::fs::remove_file(&database_path);
}

#[test]
fn mint_only_fire_waiting_on_owner_ask_work_show_is_not_minting() {
    use prefrontal_core_store::{InsertSpecDecisionInput, SpecDecisionKind, SpecDecisionVerdict};
    for answer in [
        None,
        Some(("fold_and_mint", SpecDecisionVerdict::FoldAndMint)),
        Some(("park", SpecDecisionVerdict::Escalate)),
    ] {
        let (store, database_path) = fresh_store_with_path("work-mint-only-owner-ask");
        let id = "ct_mint_only_owner_ask_show";
        prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(store.as_ref(), &campaign_input(id), now_ms())
            .unwrap();
        let conn = rusqlite::Connection::open(&database_path).unwrap();
        conn.execute(
            "UPDATE consult SET phase='fanout',round=1,consult_kind='spec' WHERE consult_id=?1",
            [id],
        )
        .unwrap();
        conn.execute("UPDATE campaign SET phase='fanout',round_cursor=1,holding_reason='escalation_parked' WHERE campaign_id=?1", [id]).unwrap();
        let insert = |kind, verdict, trigger, payload_text, actor: &str, created_at_ms| {
            store
                .insert_spec_decision(&InsertSpecDecisionInput {
                    campaign_id: id.into(),
                    round_index: 0,
                    kind,
                    verdict: Some(verdict),
                    trigger,
                    trajectory_json: "[]".into(),
                    novelty_rate: None,
                    chair_supply_ids_json: "[]".into(),
                    section_citations_json: "[]".into(),
                    payload_text,
                    actor: actor.into(),
                    created_at_ms,
                })
                .unwrap();
        };
        insert(
            SpecDecisionKind::OwnerAnswer,
            SpecDecisionVerdict::FoldAndMint,
            Some("mint_only_fire:ct_source".into()),
            json!({"decision": "fold_and_mint", "answer": "mint-only refire of ct_source"})
                .to_string(),
            "campaign_owner",
            1,
        );
        insert(SpecDecisionKind::Assessment, SpecDecisionVerdict::Escalate, None,
            json!({"trajectory": [], "novelty_rate": 0.0, "verdict": "ESCALATE", "continue_rounds": 1, "read": "The candidate is ready for owner inspection before mint."}).to_string(), "aggregator", 287_001);
        insert(
            SpecDecisionKind::Verdict,
            SpecDecisionVerdict::Escalate,
            None,
            "ESCALATE".into(),
            "module",
            287_001,
        );
        let ask_id = format!("owner-loop-{id}-mint-r0");
        conn.execute("INSERT INTO ask_requests (request_id,recipient_kind,asker_session_id,question,blocking,asked_at)
            VALUES (?1,'user',?2,'Fold, continue or park?',1,287001)", rusqlite::params![ask_id, id]).unwrap();
        if let Some((decision, verdict)) = answer {
            let text = if decision == "park" {
                "park for chair rulings"
            } else {
                "fold and mint as-is"
            };
            insert(
                SpecDecisionKind::OwnerAnswer,
                verdict,
                None,
                json!({"decision": decision, "answer": text}).to_string(),
                "campaign_owner",
                347_001,
            );
            conn.execute("UPDATE ask_requests SET answer=?2,answered_at=347001,consumed_at=347001 WHERE request_id=?1",
                rusqlite::params![ask_id, text]).unwrap();
        }
        let mint = answer.is_some_and(|(_, verdict)| verdict == SpecDecisionVerdict::FoldAndMint);
        let view = dispatch("campaign_view", json!({"id": id}), &store).unwrap();
        assert_eq!(
            view["campaign"]["phase"],
            if mint { "minting" } else { "escalation_parked" },
            "{view}"
        );
        let rendered = prefrontal_core_module::work_view_render::dispatch(
            prefrontal_core_module::work_view_render::OP_RENDER_SHOW,
            &json!({"value": view, "now_ms": 347_002}),
        )
        .unwrap()["rendered_text"]
            .as_str()
            .unwrap()
            .to_string();
        assert_eq!(
            rendered.contains("Minting: the owner chose to mint the current fold"),
            mint,
            "{rendered}"
        );
        drop(conn);
        let _ = std::fs::remove_file(&database_path);
    }
}
