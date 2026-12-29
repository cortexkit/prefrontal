use super::*;
use crate::ask::tests::{fresh_store, refs_input};
use crate::inbox::{ActivityObservation, ClaimReply, ClaimTrigger, InboxClaim};
use cortexkit_role_agent_inbox::read::ItemState;

fn store(name: &str) -> AlfonsoCoreStore {
    let store = fresh_store(name);
    store
        .register_inbox_test_head("head", "opencode", "session-a")
        .unwrap();
    store
}

fn file(store: &AlfonsoCoreStore, id: &str) {
    store.record(&refs_input(id)).unwrap();
}

fn row(store: &AlfonsoCoreStore, id: &str) -> Value {
    store
        .ask_wire_projection(&store.get(id).unwrap().unwrap())
        .unwrap()
}

fn write_fixture(
    store: &AlfonsoCoreStore,
    write: impl FnOnce(&Connection) -> rusqlite::Result<usize>,
) {
    store
        .with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            write(&tx)?;
            tx.commit()
        })
        .unwrap();
}

fn refusal(error: AskWriteError, code: &str) -> AskRefusal {
    let AskWriteError::Refused(refusal) = error else {
        panic!("expected {code}, got {error:?}")
    };
    assert_eq!(refusal.code, code, "{refusal}");
    refusal
}

#[test]
fn open_again_clears_the_current_answer_but_keeps_history_after_the_next_close() {
    let store = store("open-again-history");
    let id = "ask-history";
    file(&store, id);
    store.persist_answer(id, "first answer", 2000).unwrap();
    write_fixture(&store, |conn| {
        conn.execute(
        "UPDATE ask_requests SET answer_source='chat',chat_answer_message_key='m',delivered_at=2100,
           claimed_at=2100,claimed_by='owner',consumed_by='owner',consumed_at=2200,parent_delivered_at=2200,
           resolution_at=2200,resolution='answered',operator_dismissed=1,owner_seen_at_ms=1900,
           inbox_answer_retired_reason='target_missing',inbox_answer_retired_at_ms=2100,
           inbox_resolution_retired_reason='target_terminal',inbox_resolution_retired_at_ms=2200 WHERE request_id=?1",
        [id],
    )
    });
    let reopened = store
        .reopen_user_ask(id, 1, Some("wrong button"), 3000)
        .unwrap();
    assert_eq!(reopened.revision, 2);
    let fields_cleared = store.with_read(|conn| conn.query_row(
        "SELECT answer IS NULL AND answer_source IS NULL AND chat_answer_message_key IS NULL
            AND answered_at IS NULL AND canceled_at IS NULL AND operator_dismissed=0
            AND resolution IS NULL AND resolution_at IS NULL AND owner_seen_at_ms IS NULL
            AND delivered_at IS NULL AND parent_delivered_at IS NULL AND consumed_at IS NULL AND consumed_by IS NULL
            AND claimed_at IS NULL AND claimed_by IS NULL AND inbox_answer_retired_reason IS NULL
            AND inbox_answer_retired_at_ms IS NULL AND inbox_resolution_retired_reason IS NULL
            AND inbox_resolution_retired_at_ms IS NULL FROM ask_requests WHERE request_id=?1",
        [id], |r| r.get::<_, bool>(0),
    )).unwrap();
    assert!(fields_cleared);
    let previous = json!({"outcome":"answered","answer":"first answer","at_ms":2000,"note":"wrong button",
        "reopened_by":"person","reopened_at_ms":3000});
    assert_eq!(row(&store, id)["previous"], previous);
    store.persist_answer(id, "second answer", 4000).unwrap();
    let closed = row(&store, id);
    assert!(closed.get("previous").is_none());
    assert_eq!(closed["answer"], "second answer");
    let old = store
        .with_read(|conn| ask_extras_conn(conn, id))
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_value(&old.revisions[0].previous).unwrap(),
        previous
    );
    store.reopen_user_ask(id, 2, None, 5000).unwrap();
    assert_eq!(row(&store, id)["previous"]["answer"], "second answer");
}

#[test]
fn open_again_retires_a_queued_answer_and_rejects_an_old_revision() {
    let store = store("open-again-old-answer");
    let id = "ask-old-answer";
    file(&store, id);
    store
        .persist_answer_by_at_revision(id, "Old", 2000, None, Some(1))
        .unwrap();
    let answer = store
        .inbox_core_item_by_source("user_answer", "key", id)
        .unwrap()
        .unwrap();
    assert_eq!(answer.state, ItemState::Pending);
    store.reopen_user_ask(id, 1, None, 3000).unwrap();
    let claim = store
        .inbox_claim(&InboxClaim {
            target: InboxTarget::Head("head".into()),
            candidate_ids: vec![answer.item_id.clone()],
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: 1,
            observation: ActivityObservation {
                boot_id: "boot".into(),
                sequence: 1,
                idle: true,
                capabilities: json!({"steer":true}),
            },
            ride_only_ids: vec![],
            now_ms: 3001,
        })
        .unwrap();
    assert!(
        !matches!(claim, ClaimReply::Claimed(_)),
        "old answer was claimed: {claim:?}"
    );
    let answer = store.inbox_get(&answer.item_id).unwrap().unwrap();
    assert_eq!(answer.state, ItemState::Retired);
    assert_eq!(answer.retired_reason.as_deref(), Some("obsolete"));
    assert!(matches!(
        store
            .persist_answer_by_at_revision(id, "Old tap", 4000, None, Some(1))
            .unwrap(),
        PersistAnswerResult::Conflict(_)
    ));
    assert!(store.get(id).unwrap().unwrap().answered_at.is_none());
}

#[test]
fn open_again_blocks_silence_and_excludes_its_revision_from_push_repair() {
    let store = store("open-again-quiet");
    let id = "ask-after-silence";
    let mut input = refs_input(id);
    input.default_decision = Some("Hold".into());
    input.silence_policy = Some(AskSilencePolicy {
        mode: SilencePolicyMode::VetoWindow,
        wait_until: Some(2000),
        effective_autonomy: 0.6,
    });
    store.record(&input).unwrap();
    assert!(store.mark_auto_proceeded(id, 2000).unwrap());
    store.reopen_user_ask(id, 1, None, 3000).unwrap();
    let reopened = row(&store, id);
    assert_eq!(
        reopened["silencePolicy"],
        json!({"mode":"block","effectiveAutonomy":0.6})
    );
    assert_eq!(reopened["defaultDecision"], "Hold");
    assert_eq!(
        reopened["revisionDeliver"],
        json!({"revision":2,"deliver":"none"})
    );
    assert!(store
        .proceed_elapsed_veto(id, 90_000, None)
        .unwrap()
        .is_none());
    assert!(store.open_ask_push_identity(id).unwrap().is_none());
    assert!(store
        .heads_with_overdue_questions(90_000, 1_000)
        .unwrap()
        .is_empty());
    let mut ordinary = refs_input("ask-ordinary");
    ordinary.asker_session_id = "unbound-session".into();
    store.record(&ordinary).unwrap();
    let missing = store.missing_ask_pushes(90_000).unwrap();
    assert_eq!(
        missing
            .iter()
            .map(|candidate| candidate.ask.request_id.as_str())
            .collect::<Vec<_>>(),
        ["ask-ordinary"]
    );
    let update = UpdateUserAskInput {
        request_id: id.into(),
        asker_session_id: "session-a".into(),
        question: "Different wording?".into(),
        context: None,
        why_it_matters: None,
        reversibility: None,
        scope: None,
        material_damage: None,
        default_decision: Some("Hold".into()),
        options: None,
        answer_kind: None,
        urgency: None,
        silence_policy: Some(AskSilencePolicy {
            mode: SilencePolicyMode::Fyi,
            ..input.silence_policy.unwrap()
        }),
        attachments: None,
        artifact_ids: None,
        at: 5_000,
    };
    store.update_user_ask(&update, 0).unwrap();
    assert!(store.get(id).unwrap().unwrap().auto_proceeded_at.is_none());
    assert_eq!(row(&store, id)["silencePolicy"]["mode"], "block");
    assert_eq!(store.open_ask_push_identity(id).unwrap().unwrap().0, 3);
    assert!(store
        .heads_with_overdue_questions(90_000, 1_000)
        .unwrap()
        .is_empty());
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE ask_requests SET head_agent_id='head' WHERE request_id='ask-ordinary'",
                [],
            )
        })
        .unwrap();
    assert_eq!(
        store.heads_with_overdue_questions(90_000, 1_000).unwrap()[0].0,
        "head"
    );
}

#[test]
fn open_again_tells_the_asker_once_and_closed_parking_only_sends_the_parking_notice() {
    let store = store("open-again-notices");
    for (id, park) in [("ask-open", false), ("ask-park", true)] {
        file(&store, id);
        store.persist_answer(id, "Earlier answer", 2000).unwrap();
        if park {
            store
                .set_ask_keep_for_later_checked(
                    id,
                    KeepForLaterChange::Keep(Some("Need more time")),
                    Some(1),
                    3000,
                    &CountdownClock::PLAIN,
                )
                .unwrap();
            let projected = row(&store, id);
            assert_eq!(
                projected["kept_for_later"],
                json!({"at_ms":3000,"note":"Need more time"})
            );
            assert_eq!(projected["revision"], 2);
            assert_eq!(projected["previous"]["answer"], "Earlier answer");
        } else {
            store
                .reopen_user_ask(id, 1, Some("Need more time"), 3000)
                .unwrap();
        }
        refusal(
            store.reopen_user_ask(id, 1, None, 3001).unwrap_err(),
            "ask_revised",
        );
        let notices = store.with_read(|conn| {
            conn.prepare("SELECT family,source_json FROM inbox_item WHERE json_extract(source_json,'$.key')=?1 AND family IN (?2,?3)")?
                .query_map(params![id, FAMILY, crate::ASK_KEPT_FOR_LATER_FAMILY], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()
        }).unwrap();
        assert_eq!(notices.len(), 1);
        assert_eq!(
            notices[0].0,
            if park {
                crate::ASK_KEPT_FOR_LATER_FAMILY
            } else {
                FAMILY
            }
        );
        let source: Value = serde_json::from_str(&notices[0].1).unwrap();
        assert_eq!(source["previous"]["answer"], "Earlier answer");
        assert_eq!(source["previous"]["note"], "Need more time");
    }
}

#[test]
fn open_again_asker_can_park_only_their_own_question_and_cannot_clear_a_person_mark() {
    let store = store("open-again-asker-parks");
    let id = "ask-mine";
    file(&store, id);
    let park = |change, session, at| {
        store.set_ask_parked_by_asker(id, change, session, None, at, &CountdownClock::PLAIN)
    };
    let keep = KeepForLaterChange::Keep(Some("until review"));
    refusal(
        park(keep, "other-session", 2000).unwrap_err(),
        ASK_NOT_FOUND,
    );
    store.resolve_user_ask(id, "session-a", None, 2100).unwrap();
    let mark = park(
        KeepForLaterChange::Keep(Some("until review")),
        "session-a",
        2200,
    )
    .unwrap()
    .unwrap();
    assert_eq!(mark.by, Some("asker"));
    assert_eq!(row(&store, id)["kept_for_later"]["by"], "asker");
    assert_eq!(row(&store, id)["previous"]["outcome"], "dismissed");
    assert!(store
        .inbox_core_item_by_source(crate::ASK_KEPT_FOR_LATER_FAMILY, "key", id)
        .unwrap()
        .is_none());
    assert!(store
        .inbox_core_item_by_source(FAMILY, "key", id)
        .unwrap()
        .is_none());
    park(KeepForLaterChange::Clear, "session-a", 2300).unwrap();
    assert!(row(&store, id).get("kept_for_later").is_none());
    store
        .set_ask_keep_for_later_checked(
            id,
            KeepForLaterChange::Keep(None),
            Some(2),
            2400,
            &CountdownClock::PLAIN,
        )
        .unwrap();
    refusal(
        park(KeepForLaterChange::Clear, "session-a", 2500).unwrap_err(),
        "ask_parked_by_person",
    );
    assert!(row(&store, id)["kept_for_later"].get("by").is_none());
    store
        .set_ask_keep_for_later_checked(
            id,
            KeepForLaterChange::Clear,
            Some(2),
            2600,
            &CountdownClock::PLAIN,
        )
        .unwrap();
    assert!(row(&store, id).get("kept_for_later").is_none());
    store
        .resolve_user_ask_as(id, "", None, true, None, 2700, Some(2))
        .unwrap();
    refusal(
        park(KeepForLaterChange::Keep(Some("mine")), "session-a", 2800).unwrap_err(),
        ASK_NOT_OPEN,
    );
}

#[test]
fn open_again_blocks_special_purposes_and_does_not_change_their_closed_rows() {
    let store = store("open-again-blocked");
    for (purpose, reason) in [
        ("hire_decision", "hire"),
        ("campaign_approval", "campaign"),
        ("provider_consent", "consent"),
        ("tool_permission", "permission"),
    ] {
        file(&store, purpose);
        store
            .resolve_user_ask(purpose, "session-a", None, 2000)
            .unwrap();
        write_fixture(&store, |conn| {
            conn.execute(
            "UPDATE ask_requests SET purpose=?1,blocking=(?1='campaign_approval'),
                silence_policy_json=json_object('mode','block','effectiveAutonomy',0.0) WHERE request_id=?1",
            [purpose],
        )
        });
        assert_eq!(row(&store, purpose)["reopen_blocked"], reason);
        let error = refusal(
            store.reopen_user_ask(purpose, 1, None, 3000).unwrap_err(),
            "ask_not_reopenable",
        );
        assert_eq!(error.detail, Some(json!({"reason":reason})));
        assert_eq!(row(&store, purpose)["revision"], 1);
    }
    let id = "ask-review";
    file(&store, id);
    store.resolve_user_ask(id, "session-a", None, 2000).unwrap();
    write_fixture(&store, |conn| {
        conn.execute(
        "INSERT INTO review(review_id,agent_id,opened_by_kind,subject_kind,subject_json,ask_request_id,created_at_ms,updated_at_ms)
         VALUES('rv_test','head','agent','file','{}',?1,1000,1000)", [id],
    )
    });
    assert_eq!(row(&store, id)["reopen_blocked"], "review");
    let error = refusal(
        store.reopen_user_ask(id, 1, None, 3000).unwrap_err(),
        "ask_not_reopenable",
    );
    assert_eq!(error.detail, Some(json!({"reason":"review"})));
}

#[test]
fn open_again_finished_worker_needs_a_head_to_receive_the_answer() {
    use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};

    let store = store("open-again-worker");
    for (id, parent) in [
        ("with-head", "session-a"),
        ("without-head", "missing-parent"),
    ] {
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    parent_session_id: Some(parent.into()),
                    status_snapshot: "completed".into(),
                    task_state: Some("completed".into()),
                    ..Default::default()
                },
                500,
            )
            .unwrap();
        store.with_conn(|conn| conn.execute("UPDATE manager_task SET session_id='session-'||?1,finalized_at=2100 WHERE background_task_id=?1", [id])).unwrap();
        let mut input = refs_input(id);
        input.asker_session_id = format!("session-{id}");
        input.task_id = Some(id.into());
        store.record(&input).unwrap();
        store
            .resolve_user_ask(id, &input.asker_session_id, None, 2000)
            .unwrap();
    }
    assert_eq!(row(&store, "without-head")["reopen_blocked"], "asker_gone");
    assert_eq!(row(&store, "with-head")["reopenable"], true);
    store.reopen_user_ask("with-head", 1, None, 3000).unwrap();
    store
        .persist_answer("with-head", "New answer for lead", 4000)
        .unwrap();
    for family in [FAMILY, "user_answer"] {
        let notice = store
            .inbox_core_item_by_source(family, "key", "with-head")
            .unwrap()
            .unwrap();
        assert_eq!(notice.target, InboxTarget::Head("head".into()));
    }
}
