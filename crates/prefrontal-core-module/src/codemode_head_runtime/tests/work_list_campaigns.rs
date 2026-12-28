use super::*;
use prefrontal_core::campaign::SpecRefireParkAsk;
use rusqlite::{params, Connection};

const START: i64 = 1_767_225_600_000;
const HEADER: &str = "Your spec campaigns that have no work items yet, newest first. Read one with work(action=\"show\", id=\"ct_…\"):";

fn insert_consult(
    conn: &Connection,
    directory: &Path,
    id: &str,
    kind: &str,
    phase: &str,
    caller: (&str, &str),
    started_at: i64,
) -> rusqlite::Result<()> {
    let (session, agent) = caller;
    conn.execute(
        "INSERT INTO consult (consult_id,consult_kind,phase,caller_kind,caller_session,
         caller_directory,prompt_json,resolved_scope_json,created_at,updated_at,
         caller_origin_dir,caller_project_id,caller_project_id_provisional)
         VALUES (?1,?2,?3,'primary',?4,?5,'{}','{}',?6,?6,?5,'pj-caller',0)",
        params![
            id,
            kind,
            phase,
            session,
            directory.to_string_lossy(),
            started_at
        ],
    )?;
    conn.execute(
        "INSERT OR REPLACE INTO work_owner (kind,id,agent_id,created_at) VALUES ('consult',?1,?2,?3)",
        params![id, agent, started_at],
    )?;
    if kind == "spec" {
        conn.execute(
            "INSERT INTO campaign (campaign_id,phase,created_at,updated_at) VALUES (?1,?2,?3,?3)",
            params![id, phase, started_at],
        )?;
    }
    Ok(())
}

fn caller(f: &Fixture) -> (&str, &str) {
    let agent = f
        .head
        .scope
        .as_ref()
        .unwrap()
        .attributes
        .agent_id
        .as_deref()
        .unwrap();
    (&f.head.session, agent)
}

async fn list(f: &Fixture, args: Value) -> ProgramReply {
    let reply = crate::work_tool_runtime::execute(
        &f.state,
        &f.head,
        &args,
        "list-campaigns",
        START + 60_000,
    )
    .await
    .unwrap_or_else(|error| panic!("work({args}): {error:?}"));
    assert!(reply.error_code().is_none(), "work({args}): {}", reply.text);
    reply
}

#[tokio::test]
async fn work_list_campaigns_follow_the_owner_across_sessions_and_exclude_other_owners() {
    let f = Fixture::new().await;
    let owner = caller(&f);
    let wait = "Choose an aggregator account with credit.";
    f.state.store.with_board_write_for_test(|conn| {
        for (i, (id, kind, phase, caller)) in [
            ("ct_parked", "spec", "merge", owner),
            ("ct_review", "spec", "fanout", ("previous-session", owner.1)),
            ("ct_gathering", "spec", "spec_rounds_pending", owner),
            ("ct_ruling", "spec", "mint", owner),
            ("ct_done", "spec", "done", owner),
            ("ct_failed", "spec", "failed", owner),
            ("ct_superseded", "spec", "superseded", owner),
            ("ct_verdict", "verdict", "fanout", owner),
            ("ct_other_head", "spec", "fanout", ("other-session", "other-agent")),
            ("ct_dispatch", "spec", "dispatch", owner),
            ("ct_plain_mint", "spec", "mint", owner),
            ("ct_plain_close", "spec", "close", owner),
        ].into_iter().enumerate() {
            insert_consult(conn, &f.head.route_origin_path, id, kind, phase, caller,
                START - i as i64 * 1_000)?;
        }
        conn.execute(
            "INSERT INTO spec_draft_snapshot (consult_id,draft_path,draft_digest,draft_bytes,created_at)
             VALUES ('ct_review','/saved.md',?1,?2,?3)",
            params!["0".repeat(64), b"---\ntitle: Stored draft title\n---\n# Not the title".as_slice(), START],
        )?;
        for (kind, id, question) in [
            (SpecRefireParkAsk::AggregatorCredit, "ct_parked", wait),
            (SpecRefireParkAsk::RulingApplication, "ct_ruling", "Do not include this question."),
        ] {
            conn.execute(
                "INSERT INTO ask_requests (request_id,recipient_kind,asker_session_id,question,asked_at)
                 VALUES (?1,'parent_session',?2,?3,?4)",
                params![kind.request_id(id), id, question, START],
            )?;
        }
        Ok(())
    }).unwrap();

    let expected = json!({"hasMore": false, "rows": [
        {"id":"ct_parked","title":"untitled campaign","startedAt":START,"state":"waiting for you","waitsFor":wait},
        {"id":"ct_review","title":"Stored draft title","startedAt":START - 1_000,"state":"in review"},
        {"id":"ct_gathering","title":"untitled campaign","startedAt":START - 2_000,"state":"gathering evidence"},
        {"id":"ct_ruling","title":"untitled campaign","startedAt":START - 3_000,"state":"waiting for you"},
    ]});
    for args in [
        json!({"action":"list"}),
        json!({"action":"list","all":true}),
        json!({"action":"list","all":false,"waiting":false}),
    ] {
        let reply = list(&f, args).await;
        assert_eq!(reply.structured.unwrap()["campaignsInReview"], expected);
        assert_eq!(reply.text, format!(
            "{HEADER}\n2026-01-01T00:00:00Z · ct_parked · waiting for you · untitled campaign · {wait}\n\
             2025-12-31T23:59:59Z · ct_review · in review · Stored draft title\n\
             2025-12-31T23:59:58Z · ct_gathering · gathering evidence · untitled campaign\n\
             2025-12-31T23:59:57Z · ct_ruling · waiting for you · untitled campaign"
        ));
    }
}

#[tokio::test]
async fn work_list_campaigns_names_a_model_wait_without_asking_for_owner_action() {
    let f = Fixture::new().await;
    let id = "ct_model_wait";
    let title = format!("Spec campaign {id} is waiting for a free model.");
    f.state
        .store
        .with_board_write_for_test(|conn| {
            insert_consult(
                conn,
                &f.head.route_origin_path,
                id,
                "spec",
                "mint",
                caller(&f),
                START,
            )?;
            conn.execute(
                "UPDATE consult SET routing_wait_json=?2, routing_retry_at=?3 WHERE consult_id=?1",
                params![
                    id,
                    json!({"message":title, "routingWait":{"review_hold":{}}}).to_string(),
                    START + 900_000
                ],
            )?;
            Ok(())
        })
        .unwrap();
    let reply = list(&f, json!({"action":"list"})).await;
    let row = &reply.structured.unwrap()["campaignsInReview"]["rows"][0];
    assert_eq!(row["id"], id);
    assert_eq!(row["state"], "in review");
    assert_eq!(row["waitsFor"], title);
    assert!(reply.text.contains(&title));
}

#[tokio::test]
async fn work_list_campaigns_omit_section_from_filtered_and_continuation_pages() {
    let f = Fixture::new().await;
    let directory = &f.head.route_origin_path;
    f.state.store.with_board_write_for_test(|conn| {
        insert_consult(conn, directory, "ct_review", "spec", "fanout", caller(&f), START)?;
        let current_dir = prefrontal_core::directory_key(&directory.to_string_lossy());
        for i in 0..=prefrontal_core_store::work_list::PAGE_SIZE {
            let item = format!("wi_list_{i}");
            conn.execute(
                "INSERT INTO work_items (id,type,title,status,origin_directory,created_at,updated_at)
                 VALUES (?1,'task',?1,'open',?2,?3,?3)",
                params![item, current_dir, START],
            )?;
        }
        Ok(())
    }).unwrap();

    let first = list(&f, json!({"action":"list"})).await.structured.unwrap();
    assert_eq!(first["campaignsInReview"]["rows"][0]["id"], "ct_review");
    let after = first["continuation"].as_str().expect("second page of work");
    for args in [
        json!({"action":"list","after":after}),
        json!({"action":"list","waiting":true}),
        json!({"action":"list","id":"ct_review"}),
    ] {
        let reply = list(&f, args).await;
        assert!(reply.structured.unwrap().get("campaignsInReview").is_none());
        assert!(!reply.text.contains(HEADER), "{}", reply.text);
    }
}

#[tokio::test]
async fn work_list_of_one_campaign_says_whether_it_is_unknown_or_has_no_items_yet() {
    let f = Fixture::new().await;
    f.state
        .store
        .with_board_write_for_test(|conn| {
            let directory = &f.head.route_origin_path;
            insert_consult(
                conn,
                directory,
                "ct_review",
                "spec",
                "fanout",
                caller(&f),
                START,
            )
        })
        .unwrap();
    let reply = list(&f, json!({"action":"list","id":"ct_review"})).await;
    assert!(
        reply
            .text
            .starts_with("Campaign ct_review has no work items yet."),
        "{}",
        reply.text
    );
    // A filter can hide items that do exist.
    let reply = list(&f, json!({"action":"list","id":"ct_review","waiting":true})).await;
    assert_eq!(reply.text, "Nothing to list.");

    let error = crate::work_tool_runtime::execute(
        &f.state,
        &f.head,
        &json!({"action":"list","id":"ct_unknown"}),
        "list-campaigns",
        START + 60_000,
    )
    .await;
    let shown = match error {
        Ok(reply) => reply.text,
        Err(error) => error.message,
    };
    assert!(shown.contains("no campaign ct_unknown"), "{shown}");
}

#[tokio::test]
async fn work_list_campaigns_leave_empty_head_reply_identical() {
    let f = Fixture::new().await;
    let legacy_value = core_op(
        &f.state,
        &f.head,
        crate::operations::Op::WorkListScoped,
        json!({
            "callerSessionID": f.head.session,
            "callerSession": f.head.session,
            "callerDirectory": f.head.caller_project_from_stamp_or_unstamped_route().folder,
        }),
    )
    .await
    .unwrap();
    let reply = list(&f, json!({"action":"list"})).await;
    assert_eq!(reply.text, "Nothing to list.");
    assert_eq!(
        reply.structured.unwrap().to_string(),
        legacy_value.to_string()
    );
}

#[tokio::test]
async fn work_list_campaigns_cap_at_twenty_and_report_older_campaigns() {
    let f = Fixture::new().await;
    f.state
        .store
        .with_board_write_for_test(|conn| {
            for i in (0..21).rev() {
                insert_consult(
                    conn,
                    &f.head.route_origin_path,
                    &format!("ct_{i:02}"),
                    "spec",
                    "gather",
                    caller(&f),
                    START + i * 1_000,
                )?;
            }
            Ok(())
        })
        .unwrap();
    let reply = list(&f, json!({"action":"list"})).await;
    let section = &reply.structured.unwrap()["campaignsInReview"];
    let ids = section["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        ids,
        (1..=20)
            .rev()
            .map(|i| format!("ct_{i:02}"))
            .collect::<Vec<_>>()
    );
    assert_eq!(section["hasMore"], true);
    assert_eq!(
        reply.text.lines().last(),
        Some("Older campaigns aren't shown.")
    );
}
