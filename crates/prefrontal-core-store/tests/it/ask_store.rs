//! Ask store tests, focused on the CAS-guarded lifecycle invariants: an ask is
//! answered, defaulted or canceled exactly once.

use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::{
    AskAnswerKind, AskOption, AskPurpose, AskRecipientKind, AskSilencePolicy, AskUrgency,
    PersistAnswerResult, RecordAskInput, RecordCampaignApprovalAskInput, ResolveUserAskResult,
    SilencePolicyMode,
};
use prefrontal_core_store::ScratchDir;
use prefrontal_core_store::{
    dev_descriptor, AlfonsoCoreStore, ArtifactKind, AskAnswerAuthority, CreateArtifact,
    UpdateUserAskInput, UpdateUserAskResult,
};

fn fresh_store() -> (ScratchDir, AlfonsoCoreStore) {
    let dir = ScratchDir::new("ask");
    let db = dir.join("ask.db");
    let desc = dev_descriptor("prefrontal-core-ask-test", db.to_string_lossy().to_string());
    let store =
        prefrontal_core_store::open_migrated_for_tests(&desc).expect("open prefrontal-core store");
    (dir, store)
}

fn blocking_parent_ask(id: &str, task_id: &str) -> RecordAskInput {
    RecordAskInput {
        request_id: Some(id.into()),
        recipient_kind: AskRecipientKind::ParentSession,
        asker_session_id: "ses_child".into(),
        task_id: Some(task_id.into()),
        parent_session_id: Some("ses_parent".into()),
        owner_instance_id: None,
        question: "continue?".into(),
        context: None,
        why_it_matters: None,
        reversibility: None,
        scope: None,
        material_damage: None,
        refs: None,
        default_decision: None,
        silence_policy: None,
        options: None,
        answer_kind: None,
        urgency: None,
        blocking: Some(true),
        asked_at: Some(1000),
    }
}

#[test]
fn option_answer_cannot_cross_a_question_revision_even_when_its_label_remains() {
    let (dir, store) = fresh_store();
    let mut input = blocking_parent_ask("ask_versioned_option", "bg_versioned");
    input.options = Some(vec![AskOption {
        label: "Dispatch anyway accepting the named drift".into(),
        description: None,
        tradeoff: Some("Launch with the named missing references.".into()),
        recommended: Some(false),
    }]);
    input.default_decision = Some("hold".into());
    store.record(&input).unwrap();
    rusqlite::Connection::open(dir.join("ask.db")).unwrap().execute(
        "UPDATE ask_requests SET question='A different drift needs approval',revision=2 WHERE request_id=?1",
        ["ask_versioned_option"],
    ).unwrap();
    let answer = "Dispatch anyway accepting the named drift";
    assert!(matches!(
        store
            .persist_answer_by_at_revision(
                "ask_versioned_option",
                answer,
                2_000,
                Some("ses_parent"),
                Some(1)
            )
            .unwrap(),
        PersistAnswerResult::Conflict(_)
    ));
    assert!(store
        .get("ask_versioned_option")
        .unwrap()
        .unwrap()
        .answer
        .is_none());
    assert!(matches!(
        store
            .persist_answer_by_at_revision(
                "ask_versioned_option",
                answer,
                2_001,
                Some("ses_parent"),
                Some(2)
            )
            .unwrap(),
        PersistAnswerResult::Ok {
            already_answered: false,
            ..
        }
    ));
    assert_eq!(
        store
            .ask_wire_projection(&store.get("ask_versioned_option").unwrap().unwrap())
            .unwrap()["answeredRevision"],
        2
    );
}

fn user_ask(question: &str) -> RecordAskInput {
    RecordAskInput {
        request_id: None,
        recipient_kind: AskRecipientKind::User,
        asker_session_id: "ses_head".into(),
        task_id: None,
        parent_session_id: None,
        owner_instance_id: Some("inst_1".into()),
        question: question.into(),
        context: None,
        why_it_matters: None,
        reversibility: None,
        scope: None,
        material_damage: None,
        refs: None,
        default_decision: None,
        silence_policy: None,
        options: None,
        answer_kind: None,
        urgency: None,
        blocking: None,
        asked_at: Some(1000),
    }
}

#[test]
fn historical_chat_answers_stay_final_and_keep_their_wire_provenance() {
    let (dir, store) = fresh_store();
    let ask = store.record(&user_ask("Which layout?")).unwrap();
    let conn = rusqlite::Connection::open(dir.join("ask.db")).unwrap();
    // Older databases can contain chat-closed asks. They retain the same final-answer rules
    // as every other answered ask, without rewriting the historical provenance.
    conn.execute(
        "UPDATE ask_requests SET answer='Use Wide', answered_at=2000, consumed_at=2000,
         delivered_at=2000, resolution_at=2000, answer_source='chat',
         chat_answer_message_key='chat-key' WHERE request_id=?1",
        [&ask.request_id],
    )
    .unwrap();
    assert!(matches!(
        store
            .persist_answer(&ask.request_id, "Use Compact", 3000)
            .unwrap(),
        PersistAnswerResult::Conflict(_)
    ));
    assert!(matches!(
        store
            .persist_answer(&ask.request_id, "Use Wide", 3000)
            .unwrap(),
        PersistAnswerResult::Ok {
            already_answered: true,
            ..
        }
    ));
    let historical = store.get(&ask.request_id).unwrap().unwrap();
    assert_eq!(historical.answer.as_deref(), Some("Use Wide"));
    assert_eq!(historical.answered_at, Some(2000));
    assert_eq!(historical.consumed_at, Some(2000));
    assert_eq!(
        store.ask_wire_projection(&historical).unwrap()["answerSource"],
        "chat"
    );
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM inbox_item WHERE family='user_answer'",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
}

#[test]
fn recording_parent_ask_seeds_owner_lease_atomically() {
    let (_dir, store) = fresh_store();
    let input = RecordAskInput {
        owner_instance_id: Some("inst_worktree".into()),
        ..blocking_parent_ask("ask_owner_seed", "bg_owner_seed")
    };

    store.record(&input).unwrap();

    assert_eq!(
        store.owner_lease_expires_at("inst_worktree").unwrap(),
        Some(61_000),
        "a newly recorded parent ask protects its owner before the first heartbeat"
    );
    assert_eq!(store.prune_expired_owner_leases(60_999).unwrap(), 0);
    assert_eq!(store.prune_expired_owner_leases(61_000).unwrap(), 1);
    assert_eq!(store.owner_lease_expires_at("inst_worktree").unwrap(), None);
}

#[test]
fn an_auto_proceeded_blocking_ask_frees_the_one_active_index_for_a_new_ask() {
    // The one-active-per-task UNIQUE index must mirror the runtime active-ask predicate (blocking
    // parent + not answered/canceled/auto-proceeded). After a blocking parent ask AUTO-PROCEEDS, the
    // manager treats the task as no longer blocked, so a legitimate NEW blocking parent ask for the
    // SAME task must be insertable: the old index (which ignored auto_proceeded_at) wrongly rejected it.
    let (_d, s) = fresh_store();
    let mk = |rid: &str| RecordAskInput {
        request_id: Some(rid.into()),
        recipient_kind: AskRecipientKind::ParentSession,
        asker_session_id: "ses_child".into(),
        task_id: Some("bg_x".into()),
        parent_session_id: Some("ses_p".into()),
        owner_instance_id: None,
        question: "go?".into(),
        context: None,
        why_it_matters: None,
        reversibility: None,
        scope: None,
        material_damage: None,
        refs: None,
        default_decision: None,
        silence_policy: None,
        options: None,
        answer_kind: None,
        urgency: None,
        blocking: Some(true),
        asked_at: Some(1000),
    };
    s.record(&mk("ask_1")).unwrap();
    assert!(s.mark_auto_proceeded("ask_1", 1200).unwrap());
    // A second blocking parent ask for the same task must NOT be rejected by the unique index.
    s.record(&mk("ask_2"))
        .expect("a new blocking parent ask is insertable after the prior one auto-proceeded");
    // And a non-blocking / user ask carrying the same task_id is also unconstrained.
    s.record(&RecordAskInput {
        request_id: Some("ask_u".into()),
        recipient_kind: AskRecipientKind::User,
        blocking: Some(false),
        ..mk("ask_u")
    })
    .expect("a non-blocking ask is not constrained by the one-active-parent index");
}

#[test]
fn record_mints_id_and_derives_answer_kind() {
    let (_dir, store) = fresh_store();
    // No options -> free_form.
    let free = store.record(&user_ask("free?")).unwrap();
    assert!(
        free.request_id.starts_with("ask_") && free.request_id.len() == "ask_".len() + 16,
        "id shape ask_<16hex>: {}",
        free.request_id
    );
    assert_eq!(free.answer_kind, AskAnswerKind::FreeForm);
    assert_eq!(free.urgency, AskUrgency::Normal);
    assert!(!free.blocking);

    // Options present -> single (derived).
    let with_opts = store
        .record(&RecordAskInput {
            options: Some(vec![
                AskOption {
                    label: "A".into(),
                    description: None,
                    tradeoff: None,
                    recommended: Some(true),
                },
                AskOption {
                    label: "B".into(),
                    description: None,
                    tradeoff: None,
                    recommended: None,
                },
            ]),
            ..user_ask("pick?")
        })
        .unwrap();
    assert_eq!(with_opts.answer_kind, AskAnswerKind::Single);
    let read = store.get(&with_opts.request_id).unwrap().unwrap();
    assert_eq!(read.options.unwrap().len(), 2);
}

#[test]
fn self_contained_user_ask_fields_round_trip_while_stale_refs_are_ignored() {
    let (_dir, store) = fresh_store();
    let r = store
        .record(&RecordAskInput {
            why_it_matters: Some("ships to prod".into()),
            reversibility: Some(0.3),
            scope: Some("the release pipeline".into()),
            material_damage: Some(true),
            refs: Some(vec!["plan.md#cutover".into()]),
            default_decision: Some("hold".into()),
            ..user_ask("deploy?")
        })
        .unwrap();
    let read = store.get(&r.request_id).unwrap().unwrap();
    assert_eq!(read.why_it_matters.as_deref(), Some("ships to prod"));
    assert_eq!(read.reversibility, Some(0.3));
    assert_eq!(read.material_damage, Some(true));
    assert!(read.refs.is_none());
    assert_eq!(read.default_decision.as_deref(), Some("hold"));
}

/// A parent ask recorded without a parent session and answered by an unstamped
/// caller compared two absences as equal and authorized the caller.
#[test]
fn absent_parent_is_not_an_unstamped_answerer() {
    let (dir, store) = fresh_store();
    let mut input = blocking_parent_ask("pq_missing_parent", "bg_no_parent");
    input.parent_session_id = None;
    let request = store.record(&input).unwrap();

    let verdict = store
        .ask_answer_authority(&request.request_id, None, false)
        .unwrap();
    assert!(
        matches!(verdict, AskAnswerAuthority::IdentityMissing { .. }),
        "unstamped caller was {verdict:?}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn answer_authority_requires_the_operator_for_user_asks() {
    let (dir, store) = fresh_store();
    let request = store.record(&user_ask("q?")).unwrap();
    assert!(matches!(
        store
            .ask_answer_authority(&request.request_id, Some("ses_head"), false)
            .unwrap(),
        AskAnswerAuthority::Denied { .. }
    ));
    assert_eq!(
        store
            .ask_answer_authority(&request.request_id, Some("phone-session"), true)
            .unwrap(),
        AskAnswerAuthority::Authorized,
        "the operator can answer across projects",
    );
    assert!(
        matches!(
            store
                .ask_answer_authority(&request.request_id, Some("foreign-session"), false)
                .unwrap(),
            AskAnswerAuthority::Denied { .. }
        ),
        "a non-operator agent surface outside the ask's project stays refused",
    );
    assert!(
        matches!(
            store
                .ask_answer_authority(&request.request_id, None, false)
                .unwrap(),
            AskAnswerAuthority::IdentityMissing { .. }
        ),
        "no caller identity at all is an IDENTITY GAP, not an audience verdict: \
         the two need opposite responses (retry vs stop)",
    );
    assert!(matches!(
        store
            .ask_answer_authority("ask-missing", Some("foreign-session"), false)
            .unwrap(),
        AskAnswerAuthority::NotFound
    ));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn persist_answer_is_idempotent_and_conflict_aware() {
    let (_dir, store) = fresh_store();
    let r = store.record(&user_ask("q?")).unwrap();

    // First answer succeeds.
    match store.persist_answer(&r.request_id, "yes", 2000).unwrap() {
        PersistAnswerResult::Ok {
            already_answered, ..
        } => assert!(!already_answered),
        other => panic!("expected Ok, got {other:?}"),
    }
    // Same answer again is idempotent.
    match store.persist_answer(&r.request_id, "yes", 3000).unwrap() {
        PersistAnswerResult::Ok {
            already_answered, ..
        } => assert!(already_answered),
        other => panic!("expected idempotent Ok, got {other:?}"),
    }
    // A different answer conflicts.
    assert!(matches!(
        store.persist_answer(&r.request_id, "no", 4000).unwrap(),
        PersistAnswerResult::Conflict(_)
    ));
    // Not found.
    assert!(matches!(
        store.persist_answer("ask_missing", "x", 5000).unwrap(),
        PersistAnswerResult::NotFound
    ));
}

#[test]
fn persist_answer_refuses_whitespace_without_resolving_the_ask() {
    let (_dir, store) = fresh_store();
    let ask = store.record(&user_ask("What should happen next?")).unwrap();
    let refused = store.persist_answer_by(&ask.request_id, " \t\n", 2000, None);
    let Err(prefrontal_core_store::AskWriteError::Refused(refusal)) = refused else {
        panic!("expected a structured refusal, got {refused:?}");
    };
    assert_eq!(refusal.code, "invalid_answer");
    let current = AskStore::get(&store, &ask.request_id).unwrap().unwrap();
    assert!(current.answer.is_none());
    assert!(current.answered_at.is_none());
}

#[test]
fn prompt_answer_without_a_renudge_stores_and_reports_ok() {
    let (dir, store) = fresh_store();
    let mut input = user_ask("prompt question");
    input.request_id = Some("ask_prompt_control".to_string());
    let original = store.record(&input).unwrap();
    assert_eq!(original.last_renudged_at, None);

    let result = store
        .persist_answer_by(
            &original.request_id,
            "prompt answer",
            2_000,
            Some("ses_head"),
        )
        .unwrap();
    let PersistAnswerResult::Ok {
        request,
        already_answered,
    } = result
    else {
        panic!("prompt answer must report ok");
    };
    assert!(!already_answered);
    assert_eq!(request.answer.as_deref(), Some("prompt answer"));
    assert_eq!(request.answered_at, Some(2_000));
    assert_eq!(request.question, original.question);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn answer_bytes_round_trip_for_one_character_and_three_kilobytes() {
    let (dir, store) = fresh_store();
    let mut large = String::new();
    for index in 0..64 {
        large.push_str(&format!(
            "Paragraph {index}: a_free && b_free keeps \"quoted text\" and C:\\tmp\\evidence byte-identical.\n\n"
        ));
    }
    assert!(large.len() >= 3_000);

    for (id, answer) in [
        ("ask_short_bytes", "x"),
        ("ask_large_bytes", large.as_str()),
    ] {
        let mut input = user_ask("round trip bytes");
        input.request_id = Some(id.to_string());
        store.record(&input).unwrap();
        let result = store
            .persist_answer_by(id, answer, 2_000, Some("ses_head"))
            .unwrap();
        let PersistAnswerResult::Ok { request, .. } = result else {
            panic!("{id} must report ok");
        };
        assert_eq!(request.answer.as_deref(), Some(answer));
        assert_eq!(
            store.get(id).unwrap().unwrap().answer.as_deref(),
            Some(answer)
        );
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn zero_row_answer_race_returns_a_named_refusal() {
    let (dir, store) = fresh_store();
    let mut input = user_ask("stale claimant");
    input.request_id = Some("ask_stale_claimant".to_string());
    store.record(&input).unwrap();
    rusqlite::Connection::open(dir.join("ask.db"))
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER test_cancel_before_answer
             BEFORE UPDATE OF answer ON ask_requests
             WHEN OLD.request_id = 'ask_stale_claimant'
             BEGIN
               UPDATE ask_requests SET canceled_at = 1900
               WHERE request_id = OLD.request_id;
               SELECT RAISE(IGNORE);
             END;",
        )
        .unwrap();

    let result = store
        .persist_answer("ask_stale_claimant", "must not land", 2_000)
        .unwrap();
    let PersistAnswerResult::Canceled(request) = result else {
        panic!("a zero-row answer race must be refused, got {result:?}");
    };
    assert_eq!(request.request_id, "ask_stale_claimant");
    assert_eq!(request.answer, None);
    assert_eq!(request.answered_at, None);
    assert_eq!(request.canceled_at, Some(1_900));
    let _ = std::fs::remove_dir_all(dir);
}

fn labelled(labels: &[&str]) -> Option<Vec<AskOption>> {
    Some(
        labels
            .iter()
            .map(|label| AskOption {
                label: (*label).to_string(),
                description: None,
                tradeoff: None,
                recommended: None,
            })
            .collect(),
    )
}

fn update_of(request_id: &str, question: &str, options: &[&str], at: i64) -> UpdateUserAskInput {
    UpdateUserAskInput {
        request_id: request_id.to_string(),
        asker_session_id: "ses_head".to_string(),
        question: question.to_string(),
        context: Some("updated context".to_string()),
        why_it_matters: Some("it changes the release".to_string()),
        reversibility: Some(0.4),
        scope: Some("release".to_string()),
        material_damage: Some(false),
        default_decision: options.first().map(|label| (*label).to_string()),
        options: labelled(options),
        answer_kind: None,
        urgency: Some(AskUrgency::High),
        silence_policy: None,
        attachments: None,
        artifact_ids: None,
        at,
    }
}

fn record_pickable(store: &AlfonsoCoreStore, request_id: &str, options: &[&str]) {
    let mut input = user_ask("Ship now?");
    input.request_id = Some(request_id.to_string());
    input.options = labelled(options);
    input.default_decision = options.first().map(|label| (*label).to_string());
    store.record(&input).unwrap();
}

/// The question, options and default are what an answer is interpreted against,
/// so once the ask settles no writer may change them. While the ask is open an
/// in-place update may (that is how the ask keeps its id), so the guard is the
/// settled state, not creation.
#[test]
fn ask_framing_is_immutable_once_settled_and_editable_while_open() {
    let (dir, store) = fresh_store();
    let raw = rusqlite::Connection::open(dir.join("ask.db")).unwrap();
    let rewrite = |id: &str, column: &str| {
        raw.execute(
            &format!("UPDATE ask_requests SET {column} = 'rewritten' WHERE request_id = ?1"),
            rusqlite::params![id],
        )
    };

    // Open: the framing may change.
    record_pickable(&store, "ask_open", &["ship", "wait"]);
    rewrite("ask_open", "question").expect("an open ask's question is editable");

    // Every way an ask settles freezes question, options and default.
    record_pickable(&store, "ask_answered", &["ship", "wait"]);
    store.persist_answer("ask_answered", "ship", 2_000).unwrap();
    record_pickable(&store, "ask_dismissed", &["ship", "wait"]);
    store
        .resolve_user_ask("ask_dismissed", "ses_head", Some("settled in chat"), 2_000)
        .unwrap();
    record_pickable(&store, "ask_canceled", &["ship", "wait"]);
    store
        .mark_canceled_by_request_id("ask_canceled", 2_000)
        .unwrap();
    record_pickable(&store, "ask_proceeded", &["ship", "wait"]);
    assert!(store.mark_auto_proceeded("ask_proceeded", 2_000).unwrap());
    for id in [
        "ask_answered",
        "ask_dismissed",
        "ask_canceled",
        "ask_proceeded",
    ] {
        for column in ["question", "options_json", "default_decision"] {
            let error = rewrite(id, column).expect_err("a settled ask's framing must not change");
            assert!(
                error.to_string().contains("ask question is immutable"),
                "{id}.{column}: {error}"
            );
        }
        assert_eq!(store.get(id).unwrap().unwrap().question, "Ship now?");
        let refused = store
            .update_user_ask(&update_of(id, "Ship later?", &["ship"], 3_000), 262_144)
            .unwrap();
        assert!(
            matches!(
                refused,
                UpdateUserAskResult::AlreadyAnswered(_) | UpdateUserAskResult::AlreadyResolved(_)
            ),
            "{id}: {refused:?}"
        );
        assert_eq!(store.get(id).unwrap().unwrap().question, "Ship now?");
    }
    drop(raw);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn update_keeps_the_ask_id_and_revises_every_field_in_place() {
    let (_dir, store) = fresh_store();
    record_pickable(&store, "ask_stable", &["ship", "wait"]);

    let result = store
        .update_user_ask(
            &update_of(
                "ask_stable",
                "Ship after the restart?",
                &["ship", "hold"],
                5_000,
            ),
            262_144,
        )
        .unwrap();
    let UpdateUserAskResult::Updated(updated) = result else {
        panic!("an open ask updates in place, got {result:?}");
    };
    assert_eq!(updated.request_id, "ask_stable");
    assert_eq!(updated.question, "Ship after the restart?");
    assert_eq!(updated.context.as_deref(), Some("updated context"));
    assert_eq!(
        updated.why_it_matters.as_deref(),
        Some("it changes the release")
    );
    assert_eq!(updated.reversibility, Some(0.4));
    assert_eq!(updated.scope.as_deref(), Some("release"));
    assert_eq!(updated.default_decision.as_deref(), Some("ship"));
    assert_eq!(updated.options, labelled(&["ship", "hold"]));
    assert_eq!(updated.answer_kind, AskAnswerKind::Single);
    assert_eq!(updated.urgency, AskUrgency::High);
    assert_eq!(updated.asked_at, 1000, "creation time is not rewritten");
    assert!(updated.canceled_at.is_none(), "the ask is not retired");
    // Exactly one open ask, and it is the same one.
    let pending = store.list_pending_for_user(Some("ses_head")).unwrap();
    assert_eq!(
        pending
            .iter()
            .map(|ask| ask.request_id.as_str())
            .collect::<Vec<_>>(),
        ["ask_stable"]
    );

    let wire = store.ask_wire_projection(&updated).unwrap();
    assert_eq!(wire["revision"], 2);
    assert_eq!(wire["updatedAtMs"], 5_000);
    assert_eq!(wire["revisions"][0]["revision"], 1);
    assert_eq!(wire["revisions"][0]["question"], "Ship now?");
    assert_eq!(wire["revisions"][0]["defaultDecision"], "ship");
    assert_eq!(wire["revisions"][0]["supersededAtMs"], 5_000);
    assert_eq!(wire["revisions"][0]["options"][1]["label"], "wait");

    // Replaying the same update writes nothing and does not move the revision.
    let replay = store
        .update_user_ask(
            &update_of(
                "ask_stable",
                "Ship after the restart?",
                &["ship", "hold"],
                6_000,
            ),
            262_144,
        )
        .unwrap();
    assert!(
        matches!(replay, UpdateUserAskResult::Unchanged(_)),
        "{replay:?}"
    );
    let wire = store
        .ask_wire_projection(&store.get("ask_stable").unwrap().unwrap())
        .unwrap();
    assert_eq!(wire["revision"], 2);
    assert_eq!(wire["updatedAtMs"], 5_000);

    // Only the asking session may update.
    let mut stranger = update_of("ask_stable", "Hijack?", &["ship"], 7_000);
    stranger.asker_session_id = "ses_other".to_string();
    assert_eq!(
        store.update_user_ask(&stranger, 262_144).unwrap(),
        UpdateUserAskResult::NotAsker
    );

    // A never-updated ask carries no revision fields, so its envelope is unchanged.
    record_pickable(&store, "ask_untouched", &["ship"]);
    let untouched = store
        .ask_wire_projection(&store.get("ask_untouched").unwrap().unwrap())
        .unwrap();
    assert!(untouched.get("revision").is_none());
    assert!(untouched.get("revisions").is_none());
}

/// The phone may submit an answer while looking at the revision before an update.
/// It is the same decision, so a choice the update kept is accepted (and the answer
/// records the revision it landed on); a choice the update removed no longer exists
/// and is refused by name instead of being recorded as a decision nobody offered.
#[test]
fn an_answer_against_an_earlier_revision_is_accepted_unless_its_option_was_removed() {
    let (_dir, store) = fresh_store();
    record_pickable(&store, "ask_kept", &["ship", "wait"]);
    record_pickable(&store, "ask_removed", &["ship", "wait"]);
    for id in ["ask_kept", "ask_removed"] {
        let result = store
            .update_user_ask(
                &update_of(id, "Ship after the restart?", &["ship", "hold"], 5_000),
                262_144,
            )
            .unwrap();
        assert!(
            matches!(result, UpdateUserAskResult::Updated(_)),
            "{result:?}"
        );
    }

    let kept = store.persist_answer("ask_kept", "ship", 6_000).unwrap();
    let PersistAnswerResult::Ok {
        request,
        already_answered: false,
    } = kept
    else {
        panic!("an option the update kept is still answerable, got {kept:?}");
    };
    assert_eq!(request.answer.as_deref(), Some("ship"));
    let wire = store.ask_wire_projection(&request).unwrap();
    assert_eq!(wire["answeredRevision"], 2);

    let removed = store.persist_answer("ask_removed", "wait", 6_000).unwrap();
    let PersistAnswerResult::OptionRemoved { request, option } = removed else {
        panic!("an option the update removed must be refused, got {removed:?}");
    };
    assert_eq!(option, "wait");
    assert_eq!(request.request_id, "ask_removed");
    let stored = store.get("ask_removed").unwrap().unwrap();
    assert!(
        stored.answered_at.is_none(),
        "the refused answer is not recorded"
    );
    // The ask stays open for a real answer.
    assert!(matches!(
        store.persist_answer("ask_removed", "hold", 7_000).unwrap(),
        PersistAnswerResult::Ok { .. }
    ));
}

#[test]
fn auto_proceed_blocks_a_late_answer() {
    let (_dir, store) = fresh_store();
    let r = store.record(&user_ask("q?")).unwrap();
    // Veto window elapses: auto-proceed wins.
    assert!(store.mark_auto_proceeded(&r.request_id, 2000).unwrap());
    // A late answer is now a conflict (must not fire a second prompt).
    assert!(matches!(
        store.persist_answer(&r.request_id, "late", 3000).unwrap(),
        PersistAnswerResult::Conflict(_)
    ));
    // Second auto-proceed is a no-op (CAS).
    assert!(!store.mark_auto_proceeded(&r.request_id, 4000).unwrap());
}

#[test]
fn mark_consumed_is_single_winner() {
    let (_dir, store) = fresh_store();
    let r = store.record(&user_ask("q?")).unwrap();
    store.persist_answer(&r.request_id, "yes", 2000).unwrap();
    assert!(store.mark_consumed(&r.request_id, 3000).unwrap()); // first claim wins
    assert!(!store.mark_consumed(&r.request_id, 4000).unwrap()); // second loses
    store.clear_consumed(&r.request_id).unwrap();
    assert!(store.mark_consumed(&r.request_id, 5000).unwrap()); // re-claimable after clear
}

#[test]
fn auto_proceed_consumption_is_single_winner_but_pending_and_cancelled_are_not_claimable() {
    let (_dir, store) = fresh_store();
    let ask = store.record(&user_ask("q?")).unwrap();
    assert!(!store.mark_consumed(&ask.request_id, 1500).unwrap());
    assert!(store.mark_auto_proceeded(&ask.request_id, 2000).unwrap());
    assert!(store.mark_consumed(&ask.request_id, 3000).unwrap());
    assert!(!store.mark_consumed(&ask.request_id, 4000).unwrap());
    let canceled = store.record(&user_ask("cancel?")).unwrap();
    store
        .mark_canceled_by_request_id(&canceled.request_id, 2000)
        .unwrap();
    assert!(!store.mark_consumed(&canceled.request_id, 3000).unwrap());
}

#[test]
fn resolve_user_ask_guards_and_records_resolution() {
    let (_dir, store) = fresh_store();
    let r = store.record(&user_ask("q?")).unwrap();
    assert!(matches!(
        store
            .resolve_user_ask(&r.request_id, "ses_other", None, 1500)
            .unwrap(),
        ResolveUserAskResult::NotFound
    ));
    match store
        .resolve_user_ask(&r.request_id, "ses_head", Some("answered in chat"), 2000)
        .unwrap()
    {
        ResolveUserAskResult::Ok(req) => {
            assert!(req.canceled_at.is_some());
            assert_eq!(req.answer.as_deref(), Some("answered in chat"));
        }
        other => panic!("expected Ok, got {other:?}"),
    }
    assert!(matches!(
        store
            .resolve_user_ask(&r.request_id, "ses_head", None, 3000)
            .unwrap(),
        ResolveUserAskResult::AlreadyResolved
    ));
    let answered = store.record(&user_ask("answered?")).unwrap();
    store
        .persist_answer(&answered.request_id, "yes", 3500)
        .unwrap();
    assert!(matches!(
        store
            .resolve_user_ask(&answered.request_id, "ses_head", None, 3600)
            .unwrap(),
        ResolveUserAskResult::AlreadyAnswered(_)
    ));
    let parent = store
        .record(&RecordAskInput {
            recipient_kind: AskRecipientKind::ParentSession,
            parent_session_id: Some("ses_parent".into()),
            task_id: Some("bg_1".into()),
            blocking: Some(true),
            ..user_ask("clarify?")
        })
        .unwrap();
    assert!(matches!(
        store
            .resolve_user_ask(&parent.request_id, "ses_head", None, 4000)
            .unwrap(),
        ResolveUserAskResult::NotUserAsk(_)
    ));
}

#[test]
fn operator_dismissal_resolves_by_id_and_preserves_lifecycle_guards() {
    let (_dir, store) = fresh_store();
    let request = store.record(&user_ask("dismiss from phone?")).unwrap();
    let ResolveUserAskResult::Ok(settled) = store
        .resolve_user_ask_by(&request.request_id, "", true, Some("settled in chat"), 2000)
        .unwrap()
    else {
        panic!("authenticated operator must resolve a user ask without an asker session");
    };
    assert_eq!(settled.asker_session_id, "ses_head");
    assert_eq!(settled.canceled_at, Some(2000));
    assert_eq!(settled.answer.as_deref(), Some("settled in chat"));
    let projection = store.ask_wire_projection(&settled).unwrap();
    assert_eq!(projection["resolution"], "dismissed");
    assert_eq!(projection["resolutionAtMs"], 2000);
    assert_eq!(
        store
            .resolve_user_ask_by(&request.request_id, "phone-session", true, None, 3000)
            .unwrap(),
        ResolveUserAskResult::AlreadyResolved
    );
    assert_eq!(store.get(&request.request_id).unwrap().unwrap(), settled);

    let answered = store.record(&user_ask("already answered?")).unwrap();
    store
        .persist_answer(&answered.request_id, "yes", 3500)
        .unwrap();
    assert!(matches!(
        store
            .resolve_user_ask_by(&answered.request_id, "phone-session", true, None, 4000)
            .unwrap(),
        ResolveUserAskResult::AlreadyAnswered(_)
    ));
    assert!(store
        .get(&answered.request_id)
        .unwrap()
        .unwrap()
        .canceled_at
        .is_none());

    let parent = store
        .record(&RecordAskInput {
            recipient_kind: AskRecipientKind::ParentSession,
            parent_session_id: Some("ses_parent".into()),
            ..user_ask("clarify?")
        })
        .unwrap();
    assert_eq!(
        store
            .resolve_user_ask_by(&parent.request_id, "phone-session", true, None, 5000)
            .unwrap(),
        ResolveUserAskResult::NotUserAsk(parent.clone())
    );
    assert_eq!(store.get(&parent.request_id).unwrap().unwrap(), parent);
    assert_eq!(
        store
            .resolve_user_ask_by("ask_missing", "", true, None, 6000)
            .unwrap(),
        ResolveUserAskResult::NotFound
    );
}

#[test]
fn checked_dismissal_refuses_a_stale_revision_inside_the_transaction() {
    let (_dir, store) = fresh_store();
    record_pickable(&store, "ask_revised", &["ship", "wait"]);
    let UpdateUserAskResult::Updated(revised) = store
        .update_user_ask(
            &update_of("ask_revised", "Ship after the restart?", &["ship"], 3_000),
            262_144,
        )
        .unwrap()
    else {
        panic!("an open ask updates in place");
    };
    let dismiss = |revision| {
        store
            .resolve_user_ask_as("ask_revised", "", None, true, None, 4_000, Some(revision))
            .unwrap()
    };
    assert_eq!(
        dismiss(1),
        ResolveUserAskResult::RevisionConflict(revised.clone())
    );
    assert_eq!(store.get("ask_revised").unwrap().unwrap(), revised);
    let ResolveUserAskResult::Ok(dismissed) = dismiss(2) else {
        panic!("the current revision dismisses");
    };
    assert_eq!(dismissed.canceled_at, Some(4_000));
    // A closed ask reports how it closed, whatever revision the caller names.
    assert_eq!(dismiss(1), ResolveUserAskResult::AlreadyResolved);

    record_pickable(&store, "ask_answered", &["ship", "wait"]);
    store.persist_answer("ask_answered", "ship", 5_000).unwrap();
    assert!(matches!(
        store
            .resolve_user_ask_as("ask_answered", "", None, true, None, 6_000, Some(9))
            .unwrap(),
        ResolveUserAskResult::AlreadyAnswered(_)
    ));
}

#[test]
fn parent_ask_queries_and_owner_reclaim() {
    let (_dir, store) = fresh_store();
    let p = store
        .record(&RecordAskInput {
            recipient_kind: AskRecipientKind::ParentSession,
            parent_session_id: Some("ses_parent".into()),
            task_id: Some("bg_1".into()),
            blocking: Some(true),
            owner_instance_id: Some("inst_old".into()),
            ..user_ask("clarify?")
        })
        .unwrap();
    assert_eq!(
        store
            .get_active_for_task("bg_1")
            .unwrap()
            .unwrap()
            .request_id,
        p.request_id
    );
    assert_eq!(
        store
            .list_pending_for_parent(Some("ses_parent"))
            .unwrap()
            .len(),
        1
    );

    // A user-ask owned by a dead instance is reclaimable; re-stamp adopts it.
    let u = store.record(&user_ask("u?")).unwrap(); // owner inst_1
    let reclaimable = store.list_reclaimable_user_asks("inst_2").unwrap();
    assert!(reclaimable.iter().any(|a| a.request_id == u.request_id));
    store.reassign_owner(&u.request_id, "inst_2").unwrap();
    assert!(store
        .list_reclaimable_user_asks("inst_2")
        .unwrap()
        .iter()
        .all(|a| a.request_id != u.request_id));
}

#[test]
fn mark_canceled_for_task_returns_affected() {
    let (_dir, store) = fresh_store();
    store
        .record(&RecordAskInput {
            recipient_kind: AskRecipientKind::ParentSession,
            task_id: Some("bg_9".into()),
            parent_session_id: Some("ses_p".into()),
            ..user_ask("q?")
        })
        .unwrap();
    let canceled = store.mark_canceled_for_task("bg_9", 5000).unwrap();
    assert_eq!(canceled.len(), 1);
    // Idempotent: nothing left to cancel.
    assert_eq!(store.mark_canceled_for_task("bg_9", 6000).unwrap().len(), 0);
}

#[test]
fn pending_only_cancel_does_not_eat_racing_answers() {
    let (_dir, store) = fresh_store();
    store
        .record(&RecordAskInput {
            request_id: Some("ask_answered".into()),
            recipient_kind: AskRecipientKind::ParentSession,
            task_id: Some("bg_race".into()),
            parent_session_id: Some("ses_p".into()),
            blocking: Some(true),
            ..user_ask("q?")
        })
        .unwrap();
    store
        .persist_answer("ask_answered", "keep me", 2_000)
        .unwrap();

    let canceled = store
        .mark_pending_canceled_for_task("bg_race", 3_000)
        .unwrap();
    assert!(
        canceled.is_empty(),
        "an answered ask must not be canceled by the pending-only backstop"
    );
    let answered = store.get("ask_answered").unwrap().unwrap();
    assert_eq!(answered.answer.as_deref(), Some("keep me"));
    assert!(answered.canceled_at.is_none());

    store
        .record(&RecordAskInput {
            request_id: Some("ask_pending".into()),
            recipient_kind: AskRecipientKind::ParentSession,
            task_id: None,
            parent_session_id: Some("ses_p".into()),
            blocking: Some(true),
            ..user_ask("q2?")
        })
        .unwrap();
    let canceled = store
        .mark_pending_canceled_by_request_id("ask_pending", 4_000)
        .unwrap();
    assert_eq!(canceled.unwrap().request_id, "ask_pending");
}

#[test]
fn fyi_ask_records_as_auto_proceeded_and_is_not_pending() {
    let (_dir, store) = fresh_store();
    let ask = store
        .record(&RecordAskInput {
            request_id: Some("ask_fyi".into()),
            silence_policy: Some(AskSilencePolicy {
                mode: SilencePolicyMode::Fyi,
                wait_until: None,
                effective_autonomy: 1.0,
            }),
            ..user_ask("heads up")
        })
        .unwrap();
    assert_eq!(ask.auto_proceeded_at, Some(ask.asked_at));
    assert!(store.list_pending_for_user(None).unwrap().is_empty());
    assert!(store
        .list_pending_user_asks_for_proceed(None)
        .unwrap()
        .is_empty());
}

#[test]
fn materialized_resolution_watermark_tracks_each_resolution_path() {
    let (dir, store) = fresh_store();

    store
        .record(&blocking_parent_ask("ask-answer", "bg-answer"))
        .unwrap();
    store.persist_answer("ask-answer", "yes", 2000).unwrap();
    // The watermark is the ANSWER EVENT, not the delivery: the completion gate
    // reads this value, and an answered-but-undelivered ask must already block
    // the completing claim - a crash between answer and delivery would otherwise
    // complete the task with the answer never seen by the child. Delivery
    // stamping resolution_at later must not move the event watermark.
    assert_eq!(
        store.latest_resolved_ask_at("bg-answer").unwrap(),
        Some(2000)
    );
    assert!(store.mark_answer_delivered("ask-answer", 2_001).unwrap());
    assert_eq!(
        store.latest_resolved_ask_at("bg-answer").unwrap(),
        Some(2000)
    );

    store
        .record(&blocking_parent_ask("ask-auto", "bg-auto"))
        .unwrap();
    assert!(store.mark_auto_proceeded("ask-auto", 3000).unwrap());
    assert_eq!(store.latest_resolved_ask_at("bg-auto").unwrap(), Some(3000));

    store
        .record(&blocking_parent_ask("ask-cancel", "bg-cancel"))
        .unwrap();
    store
        .mark_canceled_by_request_id("ask-cancel", 4000)
        .unwrap();
    assert_eq!(
        store.latest_resolved_ask_at("bg-cancel").unwrap(),
        Some(4000)
    );

    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn campaign_approval_ask_is_typed_blocking_and_replay_safe_after_answer() {
    let (dir, store) = fresh_store();
    let input = RecordCampaignApprovalAskInput {
        request_id: "approve-campaign-a-r1".into(),
        campaign_id: "campaign-a".into(),
        question: "Approve revision 1?".into(),
        context: "immutable rendered plan".into(),
        refs: vec!["campaign:campaign-a".into(), "revision:1".into()],
        asked_at: 1_000,
    };
    let first = store.record_campaign_approval(&input).unwrap();
    assert_eq!(first.purpose, AskPurpose::CampaignApproval);
    assert_eq!(first.recipient_kind, AskRecipientKind::User);
    assert_eq!(first.answer_kind, AskAnswerKind::FreeForm);
    assert!(first.blocking);
    assert!(first.default_decision.is_none());
    assert!(first.refs.is_none());
    let silence = first.silence_policy.as_ref().unwrap();
    assert_eq!(silence.mode, SilencePolicyMode::Block);
    assert!(silence.wait_until.is_none());
    assert_eq!(silence.effective_autonomy, 0.0);

    assert!(matches!(
        store.persist_answer(&input.request_id, "{\"decision\":\"approve\"}", 1_001),
        Ok(PersistAnswerResult::Ok {
            already_answered: false,
            ..
        })
    ));
    let replay = store.record_campaign_approval(&input).unwrap();
    assert_eq!(replay.answer.as_deref(), Some("{\"decision\":\"approve\"}"));
    assert!(replay.answered_at.is_some());

    let changed = RecordCampaignApprovalAskInput {
        context: "different rendered bytes".into(),
        ..input
    };
    assert!(store.record_campaign_approval(&changed).is_err());
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn campaign_approval_rejects_empty_amendment_feedback_before_immutable_write() {
    let (dir, store) = fresh_store();
    let request_id = "approve-campaign-empty-amend-r1";
    store
        .record_campaign_approval(&RecordCampaignApprovalAskInput {
            request_id: request_id.into(),
            campaign_id: "campaign-empty-amend".into(),
            question: "Amend revision 1?".into(),
            context: "immutable rendered plan".into(),
            refs: vec!["campaign:campaign-empty-amend".into()],
            asked_at: 1_000,
        })
        .unwrap();

    let error = store
        .persist_answer(request_id, r#"{"decision":"amend","feedback":{}}"#, 1_001)
        .unwrap_err();
    assert!(error.to_string().contains("non-empty structured feedback"));
    assert!(store.get(request_id).unwrap().unwrap().answer.is_none());

    assert!(matches!(
        store.persist_answer(
            request_id,
            r#"{"decision":"amend","feedback":{"budget":"lower"}}"#,
            1_002,
        ),
        Ok(PersistAnswerResult::Ok {
            already_answered: false,
            ..
        })
    ));
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn fyi_asks_resolve_at_once_and_retention_keeps_the_user_ones() {
    let (dir, store) = fresh_store();
    let recorded = store
        .record(&RecordAskInput {
            silence_policy: Some(AskSilencePolicy {
                mode: SilencePolicyMode::Fyi,
                wait_until: None,
                effective_autonomy: 1.0,
            }),
            ..user_ask("FYI")
        })
        .unwrap();
    assert_eq!(recorded.auto_proceeded_at, Some(1000));
    let resolved_at: Option<i64> = rusqlite::Connection::open(dir.join("ask.db"))
        .unwrap()
        .query_row(
            "SELECT resolution_at FROM ask_requests WHERE request_id=?1",
            [&recorded.request_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(resolved_at, Some(1000));
    // Questions to the person are kept forever, resolved or not.
    assert_eq!(store.prune_resolved_asks(1001, 10).unwrap(), 0);
    assert!(store.get(&recorded.request_id).unwrap().is_some());
}

#[test]
fn phone_reconcile_depends_on_uncapped_pending_listing() {
    // ask.list_pending_for_user is LOAD-BEARING UNCAPPED for the phone's
    // notification reconcile: the app reconciles its lock screen backwards from
    // this listing, and a limit added
    // here as an optimisation makes the reconcile silently leave dead
    // notifications on screen while staying correct about everything it sees.
    // If paging ever becomes necessary, it ships as a paged CONTRACT together
    // with a reconcile-side consumer change, never as a bare LIMIT clause.
    let (_dir, store) = fresh_store();
    for index in 0..150 {
        store
            .record(&user_ask(&format!("question {index}")))
            .unwrap();
    }
    let pending = store.list_pending_for_user(None).unwrap();
    assert_eq!(
        pending.len(),
        150,
        "every pending user ask must be listed; a cap here breaks the phone reconcile"
    );
}

#[test]
fn ask_ux_projection_hides_attachment_content_and_preserves_absence() {
    let (_dir, store) = fresh_store();
    let plain = store.record(&user_ask("plain")).unwrap();
    let plain_wire = store.ask_wire_projection(&plain).unwrap();
    assert!(plain_wire.get("attachments").is_none());
    assert!(plain_wire.get("thread").is_none());

    let ask = store
        .record_with_attachments(
            &RecordAskInput {
                request_id: Some("ask_attachment".into()),
                ..user_ask("with attachment")
            },
            &[prefrontal_core_store::AskAttachment {
                title: "notes.txt".into(),
                mime: "text/plain".into(),
                content_b64: "aGVsbG8=".into(),
                byte_count: 5,
            }],
            262_144,
        )
        .unwrap();
    let wire = store.ask_wire_projection(&ask).unwrap();
    assert_eq!(
        wire.get("attachments").unwrap(),
        &serde_json::json!([{
            "index": 0,
            "title": "notes.txt",
            "mime": "text/plain",
            "byteCount": 5,
        }])
    );
    assert!(wire.to_string().contains("notes.txt"));
    assert!(!wire.to_string().contains("aGVsbG8="));
    assert_eq!(
        store
            .ask_attachment_content(&ask.request_id, 0)
            .unwrap()
            .unwrap()
            .content_b64,
        "aGVsbG8="
    );
}

#[test]
fn ask_notice_projection_requires_completed_current_framing_for_the_recipient() {
    use prefrontal_core::effects::{store::EffectStore, types::RecordIntentInput, IntentOutcome};
    use serde_json::json;
    let (_dir, store) = fresh_store();
    let ask = store
        .record(&blocking_parent_ask("ask_notice", "bg_notice"))
        .unwrap();
    let framing = prefrontal_core_store::ask_reminder_framing_key(&ask, 1);
    let record = |id: &str, parent: &str, named_id: &str, key: &str, complete: bool, at: i64| {
        store
            .record_intent(
                &RecordIntentInput {
                    effect_id: id.into(),
                    task_id: Some("bg_notice".into()),
                    effect_type: "renudge_parent".into(),
                    target_session: Some(parent.into()),
                    owner_provider: "head".into(),
                    intent_epoch: 0,
                    transport: Some("live_server".into()),
                    payload_json:
                        json!({"ask_reminder":{"asks":[{"ask_id":named_id,"framing_key":key}]}})
                            .to_string(),
                    reconcile_deadline: None,
                },
                1_000,
            )
            .unwrap();
        if complete {
            store
                .settle_intent(
                    id,
                    0,
                    &IntentOutcome::Completed {
                        result_json: "{}".into(),
                    },
                    at,
                )
                .unwrap();
        }
    };
    record(
        "ask-wake-pending",
        "ses_parent",
        "ask_notice",
        &framing,
        false,
        1_100,
    );
    record(
        "ask-wake-other-head",
        "ses_other",
        "ask_notice",
        &framing,
        true,
        1_100,
    );
    record(
        "ask-wake-old-framing",
        "ses_parent",
        "ask_notice",
        "old-framing",
        true,
        1_100,
    );
    record(
        "ask-wake-sibling",
        "ses_parent",
        "ask_notice_extra",
        &framing,
        true,
        1_100,
    );
    assert!(store
        .ask_wire_projection(&ask)
        .unwrap()
        .get("noticeDeliveredAtMs")
        .is_none());
    record(
        "periodic-notice-first",
        "ses_parent",
        "ask_notice",
        &framing,
        true,
        1_200,
    );
    record(
        "periodic-notice-later",
        "ses_parent",
        "ask_notice",
        &framing,
        true,
        1_300,
    );
    assert_eq!(
        store.ask_wire_projection(&ask).unwrap()["noticeDeliveredAtMs"],
        json!(1_200)
    );
    let pending = store.get_active_for_task("bg_notice").unwrap().unwrap();
    assert_eq!(pending.request_id, ask.request_id);
    assert!(pending.answered_at.is_none());
}

fn record_only_notice(
    dir: &ScratchDir,
    store: &AlfonsoCoreStore,
    ask: &prefrontal_core::ask::types::AskRequest,
    status: &str,
    parent: &str,
    framing: &str,
) {
    use prefrontal_core::effects::{store::EffectStore, types::RecordIntentInput};
    store
        .record_intent(
            &RecordIntentInput {
                effect_id: "only-notice".into(),
                task_id: ask.task_id.clone(),
                effect_type: "renudge_parent".into(),
                target_session: Some(parent.into()),
                owner_provider: "head".into(),
                intent_epoch: 0,
                transport: Some("live_server".into()),
                payload_json: serde_json::json!({"ask_reminder":{"asks":[{
                    "ask_id":ask.request_id,"framing_key":framing
                }]}})
                .to_string(),
                reconcile_deadline: None,
            },
            1_000,
        )
        .unwrap();
    let conn = rusqlite::Connection::open(dir.join("ask.db")).unwrap();
    // A bookkeeping timestamp is not proof of delivery. Retain a non-null time
    // even on non-delivered states so these tests require the status restriction,
    // rather than passing merely because MIN ignores null timestamps.
    conn.execute(
        "UPDATE effect_intent SET status=?1,settled_at=1100 WHERE effect_id='only-notice'",
        [status],
    )
    .unwrap();
    let count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM effect_intent WHERE effect_type='renudge_parent'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 1, "the fixture must not contain a second reminder");
    let intent = store.get_intent("only-notice").unwrap().unwrap();
    assert_eq!(intent.status.as_str(), status);
    assert_eq!(intent.settled_at, Some(1_100));
}

fn assert_only_undelivered_notice_is_unseen(status: &str) {
    let (dir, store) = fresh_store();
    let ask = store
        .record(&blocking_parent_ask(
            "ask_notice_status",
            "bg_notice_status",
        ))
        .unwrap();
    let framing = prefrontal_core_store::ask_reminder_framing_key(&ask, 1);
    record_only_notice(&dir, &store, &ask, status, "ses_parent", &framing);
    let wire = store.ask_wire_projection(&ask).unwrap();
    assert!(
        wire.get("noticeDeliveredAtMs").is_none(),
        "a {status} reminder did not land: {wire}"
    );
}

#[test]
fn ask_notice_sent_pending_is_not_delivered() {
    assert_only_undelivered_notice_is_unseen("sent_pending");
}

#[test]
fn ask_notice_uses_earliest_owner_read_or_receipt() {
    use prefrontal_core::effects::{store::EffectStore, IntentOutcome};

    for read_at in [1_050, 1_150] {
        let (dir, store) = fresh_store();
        let ask = store
            .record(&blocking_parent_ask("ask_read", "bg_read"))
            .unwrap();
        let framing = prefrontal_core_store::ask_reminder_framing_key(&ask, 1);
        record_only_notice(&dir, &store, &ask, "sent_pending", "ses_parent", &framing);
        assert!(!store
            .record_ask_owner_seen(&ask.request_id, "other-parent", read_at)
            .unwrap());
        assert!(store
            .ask_wire_projection(&ask)
            .unwrap()
            .get("noticeDeliveredAtMs")
            .is_none());
        assert!(store
            .record_ask_owner_seen(&ask.request_id, "ses_parent", read_at)
            .unwrap());
        assert_eq!(
            store.ask_wire_projection(&ask).unwrap()["noticeDeliveredAtMs"],
            read_at
        );
        assert_eq!(
            store
                .get_intent("only-notice")
                .unwrap()
                .unwrap()
                .status
                .as_str(),
            "sent_pending"
        );

        store
            .settle_intent(
                "only-notice",
                0,
                &IntentOutcome::Completed {
                    result_json: "{}".into(),
                },
                1_100,
            )
            .unwrap();
        let wire = store.ask_wire_projection(&ask).unwrap();
        assert_eq!(wire["ownerSeenAtMs"], read_at);
        assert_eq!(wire["noticeDeliveredAtMs"], read_at.min(1_100));
    }
}

#[test]
fn ask_owner_read_must_follow_current_revision_or_reopen() {
    for reopen in [false, true] {
        let (dir, store) = fresh_store();
        let ask = store
            .record(&blocking_parent_ask("ask_revised_read", "bg_revised_read"))
            .unwrap();
        assert!(!store
            .record_ask_owner_seen(&ask.request_id, "ses_parent", 999)
            .unwrap());
        assert!(store
            .record_ask_owner_seen(&ask.request_id, "ses_parent", 1_050)
            .unwrap());
        assert_eq!(
            store.ask_wire_projection(&ask).unwrap()["noticeDeliveredAtMs"],
            1_050
        );
        if reopen {
            store
                .persist_answer(&ask.request_id, "continue", 1_100)
                .unwrap();
            assert!(store
                .reopen_campaign_ask(&ask.request_id, "continue", "New evidence", 1_200)
                .unwrap()
                .is_some());
        } else {
            rusqlite::Connection::open(dir.join("ask.db")).unwrap().execute(
                "UPDATE ask_requests SET question='A different question?',revision=2,updated_at=1200 WHERE request_id=?1",
                [&ask.request_id],
            ).unwrap();
        }
        let current = store.get(&ask.request_id).unwrap().unwrap();
        let wire = store.ask_wire_projection(&current).unwrap();
        assert_eq!(wire["revision"], 2);
        assert!(
            wire.get("ownerSeenAtMs").is_none(),
            "the old read must not authorize the new framing: {wire}"
        );
        assert!(
            wire.get("noticeDeliveredAtMs").is_none(),
            "the old read must not authorize the new framing: {wire}"
        );
        assert!(!store
            .record_ask_owner_seen(&ask.request_id, "ses_parent", 1_199)
            .unwrap());
        assert!(store
            .record_ask_owner_seen(&ask.request_id, "ses_parent", 1_201)
            .unwrap());
        assert!(!store
            .record_ask_owner_seen(&ask.request_id, "ses_parent", 1_202)
            .unwrap());
        let wire = store.ask_wire_projection(&current).unwrap();
        assert_eq!(wire["ownerSeenAtMs"], 1_201);
        assert_eq!(wire["noticeDeliveredAtMs"], 1_201);
    }
}

#[test]
fn ask_notice_outcome_unknown_is_not_delivered() {
    assert_only_undelivered_notice_is_unseen("outcome_unknown");
}

#[test]
fn ask_notice_not_sent_is_not_delivered() {
    assert_only_undelivered_notice_is_unseen("not_sent");
}

#[test]
fn ask_notice_old_revision_is_not_delivered() {
    let (dir, store) = fresh_store();
    let old = store
        .record(&blocking_parent_ask(
            "ask_notice_revision",
            "bg_notice_revision",
        ))
        .unwrap();
    let old_framing = prefrontal_core_store::ask_reminder_framing_key(&old, 1);
    record_only_notice(&dir, &store, &old, "completed", "ses_parent", &old_framing);
    assert_eq!(
        store.ask_wire_projection(&old).unwrap()["noticeDeliveredAtMs"],
        1_100
    );
    rusqlite::Connection::open(dir.join("ask.db")).unwrap().execute(
        "UPDATE ask_requests SET question='A superseding security question?',revision=2,updated_at=1200 WHERE request_id=?1",
        [&old.request_id],
    ).unwrap();
    let current = store.get(&old.request_id).unwrap().unwrap();
    assert_eq!(current.question, "A superseding security question?");
    let wire = store.ask_wire_projection(&current).unwrap();
    assert_eq!(wire["revision"], 2);
    assert!(
        wire.get("noticeDeliveredAtMs").is_none(),
        "the only receipt belongs to the superseded question: {wire}"
    );
}

#[test]
fn ask_notice_other_parent_is_not_delivered() {
    let (dir, store) = fresh_store();
    let ask = store
        .record(&blocking_parent_ask(
            "ask_notice_parent",
            "bg_notice_parent",
        ))
        .unwrap();
    let framing = prefrontal_core_store::ask_reminder_framing_key(&ask, 1);
    record_only_notice(
        &dir,
        &store,
        &ask,
        "completed",
        "ses_other_parent",
        &framing,
    );
    let wire = store.ask_wire_projection(&ask).unwrap();
    assert!(
        wire.get("noticeDeliveredAtMs").is_none(),
        "the only receipt reached a different parent: {wire}"
    );
}

#[test]
fn polled_ask_surfaces_pin_artifact_pointer_digests_without_content_bytes() {
    let (_dir, store) = fresh_store();
    let artifact = store
        .create_artifact(&CreateArtifact {
            owner_agent_id: "agent-a".into(),
            project_id: Some("project-a".into()),
            title: "store-real.pdf".into(),
            mime: "application/pdf".into(),
            kind: ArtifactKind::File,
            sealed: true,
            digest: Some("a".repeat(64)),
            byte_count: Some(5),
            url: None,
            staged_from: None,
            source_path: None,
            declared_size: None,
            created_at: 1_000,
            sealed_at: Some(1_000),
        })
        .unwrap();
    let request = store
        .record_with_attachments_and_artifacts(
            &RecordAskInput {
                request_id: Some("ask_artifact_pointer".into()),
                ..user_ask("artifact pointer")
            },
            &[],
            std::slice::from_ref(&artifact.artifact_id),
            262_144,
        )
        .unwrap();

    let wire = store.ask_wire_projection(&request).unwrap();
    assert_eq!(
        wire["attachments"],
        serde_json::json!([{
            "artifactId": artifact.artifact_id,
            "attachedAtMs": request.asked_at,
            "title": "store-real.pdf",
            "mime": "application/pdf",
            "kind": "file",
            "byteCount": 5,
            "sealed": true,
        }])
    );
    let encoded = wire.to_string();
    for forbidden in ["contentB64", "content_b64", "staged_from", "url"] {
        assert!(
            !encoded.contains(forbidden),
            "polled pointer leaked {forbidden}"
        );
    }

    let appended = store
        .create_artifact(&CreateArtifact {
            owner_agent_id: "agent-a".into(),
            project_id: Some("project-a".into()),
            title: "append-proof.txt".into(),
            mime: "text/plain".into(),
            kind: ArtifactKind::File,
            sealed: true,
            digest: Some("b".repeat(64)),
            byte_count: Some(6),
            url: None,
            staged_from: None,
            source_path: None,
            declared_size: None,
            created_at: 2_000,
            sealed_at: Some(2_000),
        })
        .unwrap();
    let thread = store
        .append_ask_context_with_artifacts(
            &request.request_id,
            "association signal",
            &[],
            std::slice::from_ref(&appended.artifact_id),
            262_144,
            2_000,
        )
        .unwrap();
    assert_eq!(
        thread.last().unwrap().artifact_ids,
        Some(vec![appended.artifact_id])
    );
    assert_eq!(
        store
            .ask_artifact_pointers(&request.request_id)
            .unwrap()
            .len(),
        2
    );
}

/// Rename a freshly minted artifact to a fixed id so the pinned wire bytes do
/// not depend on the store's random id. It runs before any ask references the
/// row, so no foreign key points at the old id.
fn pin_artifact_id(db: &std::path::Path, minted: &str, fixed: &str) {
    let connection = rusqlite::Connection::open(db).unwrap();
    let changed = connection
        .execute(
            "UPDATE artifact SET artifact_id=?1 WHERE artifact_id=?2",
            rusqlite::params![fixed, minted],
        )
        .unwrap();
    assert_eq!(changed, 1);
}

// A phone decides between artifact.read and opening a URL from the ask's
// pointer alone. A link pointer that looked like a file sent the phone to
// artifact.read, which refuses a link with artifact_not_byte_backed. This pins
// the ask.get bytes native clients and the SDK decode, for one link and one file.
#[test]
fn ask_artifact_pointer_vector_names_kind_and_matches_the_serializer_byte_for_byte() {
    let (dir, store) = fresh_store();
    let link = store
        .create_artifact(&CreateArtifact {
            owner_agent_id: "agent-a".into(),
            project_id: Some("project-a".into()),
            title: "284".into(),
            mime: "text/uri-list".into(),
            kind: ArtifactKind::Link,
            sealed: true,
            digest: None,
            byte_count: None,
            url: Some("https://example.test/pull/284".into()),
            staged_from: None,
            source_path: None,
            declared_size: None,
            created_at: 1_000,
            sealed_at: None,
        })
        .unwrap();
    let file = store
        .create_artifact(&CreateArtifact {
            owner_agent_id: "agent-a".into(),
            project_id: Some("project-a".into()),
            title: "proof.pdf".into(),
            mime: "application/pdf".into(),
            kind: ArtifactKind::File,
            sealed: true,
            digest: Some("c".repeat(64)),
            byte_count: Some(42),
            url: None,
            staged_from: None,
            source_path: None,
            declared_size: None,
            created_at: 1_000,
            sealed_at: Some(1_000),
        })
        .unwrap();
    let db = dir.join("ask.db");
    pin_artifact_id(&db, &link.artifact_id, "art_0123456789abcdef");
    pin_artifact_id(&db, &file.artifact_id, "art_fedcba9876543210");
    let request = store
        .record_with_attachments_and_artifacts(
            &RecordAskInput {
                request_id: Some("ask_pointer_kinds".into()),
                ..user_ask("Merge the linked pull request?")
            },
            &[],
            &[
                "art_0123456789abcdef".to_string(),
                "art_fedcba9876543210".to_string(),
            ],
            262_144,
        )
        .unwrap();

    let projection = store.ask_wire_projection(&request).unwrap();
    let attachments = projection["attachments"].as_array().unwrap();
    assert_eq!(attachments[0]["kind"], "link");
    assert_eq!(attachments[0]["url"], "https://example.test/pull/284");
    assert!(
        attachments[0].get("byteCount").is_none(),
        "a link has no bytes, so its pointer must not carry byteCount"
    );
    assert_eq!(attachments[1]["kind"], "file");
    assert_eq!(attachments[1]["byteCount"], 42);
    assert!(attachments[1].get("url").is_none());

    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../fixtures/ask-artifact-pointer-wire-fixture-v1.json"
    ))
    .unwrap();
    let case = &fixture["cases"][0];
    let wire = serde_json::to_string(&projection).unwrap();
    assert_eq!(wire, case["wire"].as_str().unwrap());
    // The readable copy beside the wire string must say the same thing.
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&wire).unwrap(),
        case["reply"]
    );
}

#[test]
fn ask_mutations_reject_corrupt_extras_without_rewriting_rows() {
    let (dir, store) = fresh_store();
    let raw = rusqlite::Connection::open(dir.join("ask.db")).unwrap();
    for action in ["clarify", "append", "revise"] {
        for column in ["attachments_json", "thread_json", "revisions_json"] {
            for (index, invalid) in ["{", "{}", "null", "[{}]"].into_iter().enumerate() {
                let id = format!("ask_corrupt_{action}_{column}_{index}");
                let ask = store
                    .record(&RecordAskInput {
                        request_id: Some(id.clone()),
                        ..user_ask("original question")
                    })
                    .unwrap();
                raw.execute(
                    "UPDATE ask_requests SET attachments_json='[]', thread_json='[]', revisions_json='[]'
                     WHERE request_id=?1",
                    [&id],
                ).unwrap();
                raw.execute(
                    &format!("UPDATE ask_requests SET {column}=?1 WHERE request_id=?2"),
                    rusqlite::params![invalid, id],
                )
                .unwrap();
                let snapshot = || {
                    raw.query_row(
                        "SELECT * FROM ask_requests WHERE request_id=?1",
                        [&id],
                        |row| {
                            (0..row.as_ref().column_count())
                                .map(|i| row.get::<_, rusqlite::types::Value>(i))
                                .collect::<rusqlite::Result<Vec<_>>>()
                        },
                    )
                    .unwrap()
                };
                let before = snapshot();
                // Corrupt historical extras must not make the read-only ask disappear.
                store.ask_wire_projection(&ask).unwrap();
                let result = match action {
                    "clarify" => store
                        .request_ask_clarification(&id, "which environment?", 2_000)
                        .map(|_| ()),
                    "append" => store
                        .append_ask_context_with_artifacts(
                            &id,
                            "production",
                            &[],
                            &[],
                            262_144,
                            2_000,
                        )
                        .map(|_| ()),
                    "revise" => store
                        .update_user_ask(&update_of(&id, "revised question", &[], 2_000), 262_144)
                        .map(|_| ()),
                    _ => unreachable!(),
                };
                assert_eq!(snapshot(), before, "{action} rewrote {column}={invalid}");
                let error = result.expect_err(&format!("{action} must reject {column}={invalid}"));
                assert!(
                    matches!(error, prefrontal_core_store::AskWriteError::Store(_)),
                    "{error:?}"
                );
                let message = error.to_string();
                assert!(
                    message.contains(&id) && message.contains(column),
                    "{message}"
                );
            }
        }
    }
}

#[test]
fn clarification_stays_pending_suspends_timer_and_agent_append_resumes_it() {
    let (_dir, store) = fresh_store();
    let ask = store.record(&user_ask("clarify")).unwrap();
    let thread = store
        .request_ask_clarification(&ask.request_id, "Which environment?", 2_000)
        .unwrap();
    assert_eq!(thread[0].who, "user");
    assert!(store
        .get(&ask.request_id)
        .unwrap()
        .unwrap()
        .answered_at
        .is_none());
    assert!(store.ask_timer_suspended(&ask.request_id).unwrap());

    store
        .append_ask_context_with_artifacts(
            &ask.request_id,
            "Production only.",
            &[],
            &[],
            262_144,
            3_000,
        )
        .unwrap();
    assert!(!store.ask_timer_suspended(&ask.request_id).unwrap());
    assert!(matches!(
        store
            .persist_answer(&ask.request_id, "Proceed", 4_000)
            .unwrap(),
        PersistAnswerResult::Ok { .. }
    ));
}

// A user's clarification request suspends a veto-window ask's silence timer.
// The proceed pass checks that when it selects candidates, then awaits
// provider, quiet-hours and presence reads before it claims the ask, so a
// clarification can land in between. The claim itself must refuse an ask whose
// newest thread entry is the user's, or the ask proceeds with its default while
// the user waits for an answer to their question.
#[test]
fn proceed_claim_refuses_a_veto_window_ask_whose_newest_entry_is_a_user_clarification() {
    let (_dir, store) = fresh_store();
    let ask = store
        .record(&RecordAskInput {
            silence_policy: Some(AskSilencePolicy {
                mode: SilencePolicyMode::VetoWindow,
                wait_until: Some(1_500),
                effective_autonomy: 0.5,
            }),
            default_decision: Some("Ship it.".into()),
            ..user_ask("Ship the staged config?")
        })
        .unwrap();
    store
        .request_ask_clarification(&ask.request_id, "Which service restarts?", 2_000)
        .unwrap();

    assert!(
        !AskStore::mark_auto_proceeded(&store, &ask.request_id, 2_500).unwrap(),
        "a pending clarification request must hold the proceed claim off"
    );
    assert!(store
        .get(&ask.request_id)
        .unwrap()
        .unwrap()
        .auto_proceeded_at
        .is_none());

    let thread = store
        .append_ask_context_with_artifacts(
            &ask.request_id,
            "Only prefrontal-core restarts.",
            &[],
            &[],
            262_144,
            3_000,
        )
        .expect("the asker's reply to a clarification request is accepted");
    assert_eq!(
        thread
            .iter()
            .map(|entry| entry.who.as_str())
            .collect::<Vec<_>>(),
        ["user", "agent"]
    );
    // The phone reads the ask through its wire projection; the reply is there.
    let projection = store
        .ask_wire_projection(&store.get(&ask.request_id).unwrap().unwrap())
        .unwrap();
    assert_eq!(
        projection["thread"][1]["text"],
        serde_json::json!("Only prefrontal-core restarts.")
    );
    // The reply resumes the timer, so a later claim goes through as before.
    assert!(AskStore::mark_auto_proceeded(&store, &ask.request_id, 4_000).unwrap());
}

#[test]
fn thread_writes_on_a_closed_ask_are_refused_with_its_state_not_a_storage_error() {
    use prefrontal_core_store::{AskClosedState, AskWriteError, ASK_NOT_FOUND, ASK_NOT_OPEN};
    let (_dir, store) = fresh_store();
    let append = |id: &str| {
        store.append_ask_context_with_artifacts(id, "late context", &[], &[], 262_144, 9_000)
    };
    let refusal_of = |result: Result<_, AskWriteError>| match result {
        Err(AskWriteError::Refused(refusal)) => refusal,
        other => panic!("expected a typed refusal, got {other:?}"),
    };

    // 1_786_900_000_000 ms is 2026-08-16T17:06:40Z.
    let answered = store.record(&user_ask("answered")).unwrap();
    store
        .request_ask_clarification(&answered.request_id, "Which one?", 1_786_899_000_000)
        .unwrap();
    store
        .persist_answer(&answered.request_id, "ship", 1_786_900_000_000)
        .unwrap();
    // The user answered before the agent replied to their clarification: that
    // one reply still lands, and the answered ask takes nothing after it.
    append(&answered.request_id).expect("the reply to the user's clarification lands");
    let refusal = refusal_of(append(&answered.request_id));
    assert_eq!(refusal.code, ASK_NOT_OPEN);
    assert_eq!(
        refusal.closed,
        Some(AskClosedState::Answered {
            at_ms: 1_786_900_000_000
        })
    );
    assert_eq!(
        refusal.to_string(),
        format!(
            "ask_not_open: {} was already answered at 2026-08-16T17:06:40Z",
            answered.request_id
        )
    );

    // An append that loses a race with a dismiss of the same ask, such as both
    // sent in one parallel tool batch, is told the ask was dismissed and when.
    // 1_792_252_508_555 ms is 2026-10-17T15:55:08.555Z.
    let dismissed = store.record(&user_ask("dismissed")).unwrap();
    store
        .request_ask_clarification(&dismissed.request_id, "Which one?", 1_792_252_481_697)
        .unwrap();
    store
        .resolve_user_ask_by(
            &dismissed.request_id,
            "ses_head",
            false,
            None,
            1_792_252_508_555,
        )
        .unwrap();
    let refusal = refusal_of(append(&dismissed.request_id));
    assert_eq!(refusal.code, ASK_NOT_OPEN);
    assert_eq!(
        refusal.closed,
        Some(AskClosedState::Dismissed {
            at_ms: 1_792_252_508_555,
            by_person: false,
        })
    );
    assert_eq!(
        refusal.to_string(),
        format!(
            "ask_not_open: {} was dismissed by its asker at 2026-10-17T15:55:08Z; a dismiss sent in the same response as this call may have run first",
            dismissed.request_id
        )
    );

    let canceled = store.record(&user_ask("canceled")).unwrap();
    store
        .mark_canceled_by_request_id(&canceled.request_id, 6_000)
        .unwrap();
    let refusal = refusal_of(append(&canceled.request_id));
    assert_eq!(
        refusal.closed,
        Some(AskClosedState::Canceled { at_ms: 6_000 })
    );

    let proceeded = store.record(&user_ask("proceeded")).unwrap();
    assert!(AskStore::mark_auto_proceeded(&store, &proceeded.request_id, 7_000).unwrap());
    let refusal = refusal_of(append(&proceeded.request_id));
    assert_eq!(
        refusal.closed,
        Some(AskClosedState::Proceeded { at_ms: 7_000 })
    );
    // A clarification request on a closed ask gets the same typed refusal.
    let refusal =
        refusal_of(store.request_ask_clarification(&proceeded.request_id, "Still there?", 8_000));
    assert_eq!(refusal.code, ASK_NOT_OPEN);

    let refusal = refusal_of(append("ask_missing"));
    assert_eq!(refusal.code, ASK_NOT_FOUND);

    for refusal in [
        refusal_of(append(&dismissed.request_id)),
        refusal_of(append("ask_missing")),
    ] {
        let text = refusal.to_string();
        assert!(
            !text.contains("Invalid parameter name") && !text.contains("storage backend"),
            "{text}"
        );
    }
}

#[test]
fn delivery_confirmation_is_the_only_answer_resolution_stamp() {
    let (_dir, store) = fresh_store();
    let ask = store.record(&user_ask("deliver me")).unwrap();
    store.persist_answer(&ask.request_id, "yes", 2_000).unwrap();
    let before_delivery = store
        .ask_wire_projection(&store.get(&ask.request_id).unwrap().unwrap())
        .unwrap();
    assert_eq!(
        before_delivery.get("answeredAtMs"),
        Some(&serde_json::json!(2_000))
    );
    assert!(before_delivery.get("resolution").is_none());
    assert!(before_delivery.get("resolutionAtMs").is_none());

    assert!(store.mark_answer_delivered(&ask.request_id, 3_000).unwrap());
    let delivered = store
        .ask_wire_projection(&store.get(&ask.request_id).unwrap().unwrap())
        .unwrap();
    assert_eq!(
        delivered.get("resolution"),
        Some(&serde_json::json!("answered_delivered"))
    );
    assert_eq!(
        delivered.get("resolutionAtMs"),
        Some(&serde_json::json!(3_000))
    );
}

#[test]
fn case_7_combined_shape_is_reproduced_from_a_real_store_row() {
    let (_dir, store) = fresh_store();
    let request = store
        .record_with_attachments(
            &RecordAskInput {
                request_id: Some("ask_fixture04".into()),
                question: "Combined: attachments, thread, and resolution in one reply.".into(),
                ..user_ask("unused")
            },
            &[
                prefrontal_core_store::AskAttachment {
                    title: "staged diff".into(),
                    mime: "text/x-diff".into(),
                    content_b64: "ZGlmZiAtLWdpdCBhL2Zha2UgYi9mYWtl".into(),
                    byte_count: 2048,
                },
                prefrontal_core_store::AskAttachment {
                    title: "gate output".into(),
                    mime: "text/plain".into(),
                    content_b64: "Z2F0ZQ==".into(),
                    byte_count: 512,
                },
            ],
            262_144,
        )
        .unwrap();
    store
        .request_ask_clarification(
            &request.request_id,
            "Which service does this restart?",
            1_786_900_000_000,
        )
        .unwrap();
    store
        .append_ask_context_with_artifacts(
            &request.request_id,
            "It restarts prefrontal-core only; broca is untouched.",
            &[prefrontal_core_store::AskAttachment {
                title: "restart scope".into(),
                mime: "text/plain".into(),
                content_b64: "cHJlZnJvbnRhbC1jb3JlIG9ubHk=".into(),
                byte_count: 20,
            }],
            &[],
            262_144,
            1_786_900_060_000,
        )
        .unwrap();
    store
        .persist_answer(&request.request_id, "ship", 1_786_900_100_000)
        .unwrap();
    store
        .mark_answer_delivered(&request.request_id, 1_786_900_105_000)
        .unwrap();

    let actual = store
        .ask_wire_projection(&store.get(&request.request_id).unwrap().unwrap())
        .unwrap();
    let expected: serde_json::Value = serde_json::from_str(include_str!(
        // The fixture lives IN the crate tree, so the test compiles in every checkout.
        "../fixtures/ask-ux-wire-fixture-v1.json"
    ))
    .unwrap();
    let expected = expected["cases"][6]["reply"].clone();
    let keys = [
        "requestID",
        "question",
        "attachments",
        "thread",
        "answeredAtMs",
        "resolutionAtMs",
        "resolution",
    ];
    let actual_subset = keys
        .into_iter()
        .map(|key| (key.to_string(), actual[key].clone()))
        .collect::<serde_json::Map<_, _>>();
    assert_eq!(serde_json::Value::Object(actual_subset), expected);
}

#[test]
fn attachment_total_cap_allows_one_large_diff_and_refuses_before_any_row_is_committed() {
    let (_dir, store) = fresh_store();
    let allowed = store
        .record_with_attachments(
            &RecordAskInput {
                request_id: Some("ask_large_diff".into()),
                ..user_ask("large diff")
            },
            &[prefrontal_core_store::AskAttachment {
                title: "large-diff".into(),
                mime: "text/x-diff".into(),
                content_b64: "AA==".into(),
                byte_count: 200 * 1024,
            }],
            262_144,
        )
        .unwrap();
    assert_eq!(allowed.request_id, "ask_large_diff");

    let over_total = store.record_with_attachments(
        &RecordAskInput {
            request_id: Some("ask_over_total".into()),
            ..user_ask("over")
        },
        &[prefrontal_core_store::AskAttachment {
            title: "huge-diff".into(),
            mime: "text/x-diff".into(),
            content_b64: "AA==".into(),
            byte_count: 300 * 1024,
        }],
        262_144,
    );
    assert!(over_total.unwrap_err().to_string().contains("total limit"));
    assert!(store.get("ask_over_total").unwrap().is_none());
}

#[test]
fn ask_ux_backfill_survives_answered_campaign_approval_rows() {
    // The first shipped 004g nulled resolution_at on answered rows. That both
    // re-armed redelivery for historical asks and hit the v024 campaign-approval
    // immutability trigger, preventing boot. This pins the corrected backfill:
    // resolution column only, resolution_at untouched, terminal rows grandfathered.
    let (dir, store) = fresh_store();
    let input = RecordCampaignApprovalAskInput {
        request_id: "approve-campaign-mig-r1".into(),
        campaign_id: "campaign-mig".into(),
        question: "Approve?".into(),
        context: "plan".into(),
        refs: vec![],
        asked_at: 1_000,
    };
    store.record_campaign_approval(&input).unwrap();
    store
        .persist_answer("approve-campaign-mig-r1", "approve", 2_000)
        .unwrap();
    let db = dir.join("ask.db");
    let connection = rusqlite::Connection::open(db).unwrap();
    connection
        .execute_batch(
            "UPDATE ask_requests
             SET resolution = 'answered_delivered'
             WHERE resolution_at IS NOT NULL AND resolution IS NULL AND answered_at IS NOT NULL;",
        )
        .expect("the corrected backfill must not trip the immutability trigger");
    // A legacy answered campaign-approval row has resolution_at stamped before
    // the v024 trigger existed. Emulate one by direct INSERT (an UPDATE could
    // not create this state post-v024), then prove the original backfill
    // (nulling resolution_at) aborts on it.
    connection
        .execute_batch(
            "INSERT INTO ask_requests
             (request_id,purpose,recipient_kind,asker_session_id,question,
              silence_policy_json,answer_kind,urgency,blocking,asked_at,
              answer,answered_at,resolution_at)
             VALUES ('approve-campaign-legacy-r1','campaign_approval','user','ses_legacy',
                     'Approve?','{\"mode\":\"block\",\"effectiveAutonomy\":0.0}',
                     'free_form','normal',1,500,'approve',600,700)",
        )
        .expect("legacy-shaped row inserts");
    let broken = connection.execute_batch(
        "UPDATE ask_requests
         SET resolution_at = NULL
         WHERE answered_at IS NOT NULL AND resolution IS NULL;",
    );
    assert!(
        broken.is_err(),
        "the v024 trigger must reject the original backfill shape"
    );
    drop(connection);
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn delivery_resolve_skips_campaign_approval_asks() {
    let (dir, store) = fresh_store();
    let input = RecordCampaignApprovalAskInput {
        request_id: "approve-campaign-res-r1".into(),
        campaign_id: "campaign-res".into(),
        question: "Approve?".into(),
        context: "plan".into(),
        refs: vec![],
        asked_at: 1_000,
    };
    store.record_campaign_approval(&input).unwrap();
    store
        .persist_answer("approve-campaign-res-r1", "approve", 2_000)
        .unwrap();
    let stamped = store
        .mark_answer_delivered("approve-campaign-res-r1", 3_000)
        .expect("must not abort on the immutability trigger");
    assert!(
        !stamped,
        "campaign approval resolution belongs to the campaign engine"
    );
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn parent_session_escalation_asks_appear_in_the_owning_sessions_ask_list() {
    let (_dir, store) = fresh_store();
    let mut escalation = blocking_parent_ask("owner-loop-ct-example-r4", "unused");
    escalation.task_id = None;
    escalation.parent_session_id = Some("ses_owner".into());
    escalation.asker_session_id = "ses_owner".into();
    escalation.question = "How should the owner resolve this spec boundary?".into();
    store.record(&escalation).unwrap();

    let listed = store.list_pending_for_user(Some("ses_owner")).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].request_id, "owner-loop-ct-example-r4");
    assert_eq!(
        listed[0].question,
        "How should the owner resolve this spec boundary?"
    );
}

#[test]
fn consumed_claim_retry_is_idempotent_only_for_the_winner() {
    let (_dir, store) = fresh_store();
    store
        .record(&blocking_parent_ask("ask_claim", "bg_claim"))
        .unwrap();
    store.persist_answer("ask_claim", "yes", 1100).unwrap();
    assert!(store
        .mark_consumed_by("ask_claim", 1200, Some("local"))
        .unwrap());
    assert!(store
        .mark_consumed_by("ask_claim", 1300, Some("local"))
        .unwrap());
    assert!(!store
        .mark_consumed_by("ask_claim", 1300, Some("revival"))
        .unwrap());
    assert!(!store.mark_consumed("ask_claim", 1300).unwrap());
    store.clear_consumed_by("ask_claim", "revival").unwrap();
    assert_eq!(
        store.get("ask_claim").unwrap().unwrap().consumed_at,
        Some(1200)
    );
    store.clear_consumed_by("ask_claim", "local").unwrap();
    assert!(store
        .mark_consumed_by("ask_claim", 1400, Some("revival"))
        .unwrap());
}

#[test]
fn canceled_answer_refuses_even_an_idempotent_claim() {
    let (_dir, store) = fresh_store();
    store
        .record(&blocking_parent_ask("ask_cancel_claim", "bg_cancel_claim"))
        .unwrap();
    store
        .persist_answer("ask_cancel_claim", "yes", 1100)
        .unwrap();
    store
        .mark_canceled_by_request_id("ask_cancel_claim", 1200)
        .unwrap();
    assert!(!store
        .mark_consumed_by("ask_cancel_claim", 1300, Some("local"))
        .unwrap());
}

#[test]
fn two_pending_asks_do_not_overwrite_the_first() {
    let (_dir, store) = fresh_store();
    store
        .record(&blocking_parent_ask("pq_one", "bg_two"))
        .unwrap();
    assert!(store
        .record(&blocking_parent_ask("pq_two", "bg_two"))
        .is_err());
    assert_eq!(
        store
            .get_active_for_task("bg_two")
            .unwrap()
            .unwrap()
            .request_id,
        "pq_one"
    );
    assert!(store.get("pq_two").unwrap().is_none());
    store.persist_answer("pq_one", "B", 2_000).unwrap();
    store
        .record(&blocking_parent_ask("pq_two", "bg_two"))
        .unwrap();
    assert_eq!(
        store
            .get_active_for_task("bg_two")
            .unwrap()
            .unwrap()
            .request_id,
        "pq_two"
    );
    assert_eq!(
        store.get("pq_one").unwrap().unwrap().answer.as_deref(),
        Some("B")
    );
}

#[test]
fn store_cancel_and_claim_have_one_winner_in_both_orders() {
    let (_dir, store) = fresh_store();
    for id in ["pq_cancel_first", "pq_claim_first"] {
        store.record(&blocking_parent_ask(id, id)).unwrap();
        store.persist_answer(id, "yes", 2_000).unwrap();
    }
    store
        .mark_canceled_by_request_id("pq_cancel_first", 3_000)
        .unwrap();
    assert!(!store
        .mark_consumed_by("pq_cancel_first", 4_000, Some("local"))
        .unwrap());
    assert!(store
        .get("pq_cancel_first")
        .unwrap()
        .unwrap()
        .consumed_at
        .is_none());
    assert!(store
        .mark_consumed_by("pq_claim_first", 3_000, Some("local"))
        .unwrap());
    store
        .mark_canceled_by_request_id("pq_claim_first", 4_000)
        .unwrap();
    assert!(store
        .get("pq_claim_first")
        .unwrap()
        .unwrap()
        .canceled_at
        .is_none());
    assert!(store
        .mark_consumed_by("pq_claim_first", 5_000, Some("local"))
        .unwrap());
    assert!(!store
        .mark_consumed_by("pq_claim_first", 5_000, Some("peer"))
        .unwrap());
}

#[test]
fn delivery_claim_expiry_transfer_and_release_are_fenced() {
    let (_dir, store) = fresh_store();
    store
        .record(&blocking_parent_ask("pq_claim", "bg_claim"))
        .unwrap();
    store.persist_answer("pq_claim", "yes", 1_000).unwrap();
    assert!(store
        .mark_consumed_by("pq_claim", 2_000, Some("first"))
        .unwrap());
    assert!(!store
        .mark_consumed_by("pq_claim", 122_000, Some("second"))
        .unwrap());
    assert!(store
        .mark_consumed_by("pq_claim", 122_001, Some("second"))
        .unwrap());
    store.release_claim("pq_claim", "first").unwrap();
    assert!(!store
        .mark_answer_delivered_by("pq_claim", 123_000, "first")
        .unwrap());
    assert!(!store
        .mark_consumed_by("pq_claim", 123_000, Some("third"))
        .unwrap());
    store.release_claim("pq_claim", "second").unwrap();
    assert!(store
        .mark_consumed_by("pq_claim", 123_000, Some("third"))
        .unwrap());
    assert!(store
        .mark_answer_delivered_by("pq_claim", 124_000, "third")
        .unwrap());
    assert!(store
        .list_parent_delivery_page(20, None, i64::MAX)
        .unwrap()
        .is_empty());
}

#[test]
fn answer_intent_and_delivery_mark_commit_atomically() {
    let (dir, store) = fresh_store();
    store
        .record(&blocking_parent_ask("pq_atomic", "bg_atomic"))
        .unwrap();
    store.persist_answer("pq_atomic", "yes", 1_000).unwrap();
    store
        .mark_consumed_by("pq_atomic", 2_000, Some("reviver"))
        .unwrap();
    let mut conn = rusqlite::Connection::open(dir.join("ask.db")).unwrap();
    let insert = "INSERT INTO effect_intent(effect_id, effect_type, owner_provider, intent_epoch, payload_json, status, created_at) VALUES ('parent-answer-pq_atomic', 'prompt', 'provider', 1, '{}', 'sent_pending', 3000)";
    {
        let tx = conn.transaction().unwrap();
        tx.execute(insert, []).unwrap();
        let delivered: Option<i64> = tx
            .query_row(
                "SELECT delivered_at FROM ask_requests WHERE request_id = 'pq_atomic'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(delivered, None, "an intent is not delivery");
        tx.execute("UPDATE effect_intent SET status='completed', result_json='{}', settled_at=4000 WHERE effect_id='parent-answer-pq_atomic'", []).unwrap();
        let delivered: Option<i64> = tx
            .query_row(
                "SELECT delivered_at FROM ask_requests WHERE request_id='pq_atomic'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            delivered,
            Some(4_000),
            "completion and delivery must commit together"
        );
        tx.rollback().unwrap();
    }
    assert!(store
        .list_parent_delivery_page(20, None, 200_000)
        .unwrap()
        .iter()
        .any(|ask| ask.request_id == "pq_atomic"));
    conn.execute(insert, []).unwrap();
    assert!(store
        .list_parent_delivery_page(20, None, 200_000)
        .unwrap()
        .iter()
        .any(|ask| ask.request_id == "pq_atomic"));
    conn.execute("UPDATE effect_intent SET status='completed', result_json='{}', settled_at=4000 WHERE effect_id='parent-answer-pq_atomic'", []).unwrap();
    assert!(store
        .list_parent_delivery_page(20, None, 200_000)
        .unwrap()
        .is_empty());
}

/// A claim is a lease, not ownership: a claimant that died before delivering
/// must not hold the answer forever. Inside the 120 s window another claimant is
/// refused; once the window passes the claim is takeable. The window is the
/// literal in the store's claim predicates, so the boundary is asserted exactly.
#[test]
fn expired_claim_is_takeable_by_another_claimant_and_a_live_one_is_not() {
    let (_dir, store) = fresh_store();
    store
        .record(&blocking_parent_ask("ask_lease", "bg_lease"))
        .unwrap();
    store.persist_answer("ask_lease", "yes", 1_000).unwrap();
    assert!(store
        .mark_consumed_by("ask_lease", 1_200, Some("local"))
        .unwrap());
    assert!(
        !store
            .mark_consumed_by("ask_lease", 1_200 + 119_999, Some("revival"))
            .unwrap(),
        "a live claim inside the window must refuse a second claimant"
    );
    assert!(
        store
            .mark_consumed_by("ask_lease", 1_200 + 120_001, Some("revival"))
            .unwrap(),
        "an expired claim must be takeable by a new claimant"
    );
    // The row exposes no claimant field; the take-over is proven by the losing
    // side: the original claimant's idempotent retry is now refused.
    assert!(
        !store
            .mark_consumed_by("ask_lease", 1_200 + 120_002, Some("local"))
            .unwrap(),
        "the original claimant lost its claim to the new one"
    );
}

/// A worker's decision route is its parent's session. When the parent rotates
/// residence, the flip re-addresses every open parent ask and running child
/// to the new session; the new residence saw no pending questions and the
/// vacated one kept them. Answered asks and finished children
/// keep their history.
#[test]
fn a_residence_flip_rehomes_open_parent_routes_to_the_new_session() {
    use prefrontal_core::manager::store::ManagerTaskStore;
    use prefrontal_core::manager::task_record::RecordTaskInput;
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, NewResidenceFlip, ResidenceHarness,
        ResidenceState,
    };
    let (dir, store) = fresh_store();
    let machine = store.ensure_local_machine_binding().unwrap();
    let head = store
        .create_agent_row(&CreateAgentRow {
            name: "RotatingHead".into(),
            tag: "rotatinghead".into(),
            role: AgentRole::Head,
            project_id: Some("project-rotating".into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: r#"{"server":"server","session":"ses_old","version":1}"#.into(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_child_running".into(),
                parent_session_id: Some("ses_old".into()),
                parent_directory: Some("/p".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                ..Default::default()
            },
            10,
        )
        .unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_child_done".into(),
                parent_session_id: Some("ses_old".into()),
                parent_directory: Some("/p".into()),
                status_snapshot: "completed".into(),
                task_state: Some("completed".into()),
                ..Default::default()
            },
            10,
        )
        .unwrap();
    store
        .record(&RecordAskInput {
            request_id: Some("ask_open".into()),
            parent_session_id: Some("ses_old".into()),
            ..blocking_parent_ask("ask_open", "bg_child_running")
        })
        .unwrap();
    store
        .record(&RecordAskInput {
            request_id: Some("ask_answered".into()),
            parent_session_id: Some("ses_old".into()),
            blocking: Some(false),
            ..blocking_parent_ask("ask_answered", "bg_child_done")
        })
        .unwrap();
    store.persist_answer("ask_answered", "yes", 20).unwrap();

    let old = head.residence.as_ref().unwrap();
    store
        .begin_residence_flip(&NewResidenceFlip {
            agent_id: head.agent_id.clone(),
            flip_id: "flip-r101".into(),
            canonical_input_hash: "a".repeat(64),
            expected_residence_epoch: old.epoch,
            expected_machine_id: Some(old.machine_id.clone()),
            expected_harness: Some(old.harness),
            destination: AgentResidence {
                address_json: r#"{"server":"server","session":"ses_new","version":1}"#.into(),
                epoch: old.epoch + 1,
                ..old.clone()
            },
            mode: "graceful".into(),
            started_at_ms: 30,
        })
        .unwrap();
    store
        .advance_residence_flip(
            &head.agent_id,
            "flip-r101",
            "prepared",
            "source_revoked",
            31,
        )
        .unwrap();
    store
        .mint_flip_destination(&head.agent_id, "flip-r101", 32)
        .unwrap();
    store
        .advance_residence_flip(
            &head.agent_id,
            "flip-r101",
            "destination_minted",
            "destination_materialized",
            33,
        )
        .unwrap();
    // A completion wake already armed for the old session: the
    // route and the executable payload both name it.
    {
        use prefrontal_core::effects::store::EffectStore;
        use prefrontal_core::effects::types::RecordIntentInput;
        store
            .record_intent(
                &RecordIntentInput {
                    effect_id: "notify-bg_child_done-c1".into(),
                    task_id: Some("bg_child_done".into()),
                    effect_type: "notify_parent".into(),
                    target_session: Some("ses_old".into()),
                    owner_provider: "provider-a".into(),
                    intent_epoch: 1,
                    transport: Some("live_server".into()),
                    payload_json: serde_json::json!({
                        "target_session_id": "ses_old",
                        "source_task_id": "bg_child_done",
                        "transport": "live_server",
                        "parts": [{"type": "text", "text": "done"}]
                    })
                    .to_string(),
                    reconcile_deadline: Some(1_000_000),
                },
                25,
            )
            .unwrap();
    }
    store
        .complete_residence_flip(&head.agent_id, "flip-r101", "{}", 34)
        .unwrap();

    {
        use prefrontal_core::effects::store::EffectStore;
        let old_row = store
            .get_intent("notify-bg_child_done-c1")
            .unwrap()
            .unwrap();
        assert_eq!(old_row.status.as_str(), "superseded", "{old_row:?}");
        let due = store.list_intents_due_for_reconcile(1_000, 10).unwrap();
        let rehomed = due
            .iter()
            .find(|intent| intent.effect_id == "notify-bg_child_done-c1-rehome-flip-r10")
            .expect("a fresh edition addressed to the new session is due");
        assert_eq!(rehomed.target_session.as_deref(), Some("ses_new"));
        let payload: serde_json::Value = serde_json::from_str(&rehomed.payload_json).unwrap();
        assert_eq!(payload["target_session_id"], "ses_new");
        assert_eq!(payload["source_task_id"], "bg_child_done");
    }

    let pending_new: Vec<String> = store
        .list_pending_for_parent(Some("ses_new"))
        .unwrap()
        .into_iter()
        .map(|ask| ask.request_id)
        .collect();
    assert_eq!(
        pending_new,
        vec!["ask_open".to_string()],
        "the open ask follows the parent"
    );
    assert!(store
        .list_pending_for_parent(Some("ses_old"))
        .unwrap()
        .is_empty());
    assert_eq!(
        store
            .get_task("bg_child_running")
            .unwrap()
            .unwrap()
            .parent_session_id
            .as_deref(),
        Some("ses_new")
    );
    assert_eq!(
        store
            .get_task("bg_child_done")
            .unwrap()
            .unwrap()
            .parent_session_id
            .as_deref(),
        Some("ses_old"),
        "a finished child keeps its history"
    );
    assert_eq!(
        store
            .get("ask_answered")
            .unwrap()
            .unwrap()
            .parent_session_id
            .as_deref(),
        Some("ses_old"),
        "an answered ask keeps its history"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// A committed upload as the attachment pipeline leaves it, plus the adoption
/// input that mints it. The digest and hash are fixed strings: the store checks
/// that they match the upload row, not the bytes on disk.
fn committed_upload_adoption(
    store: &AlfonsoCoreStore,
    title: &str,
) -> prefrontal_core_store::AdoptCommittedAttachment {
    let sha256 = "d".repeat(64);
    let upload = store
        .create_attachment_upload(&prefrontal_core_store::CreateAttachmentUpload {
            sha256: sha256.clone(),
            size: 7,
            mime: "text/plain".into(),
            chunk_bytes: 7,
            created_at: 1_000,
            expires_at: 9_000_000,
        })
        .unwrap();
    store
        .mark_attachment_committed(&upload.attachment_id, 1_100)
        .unwrap();
    prefrontal_core_store::AdoptCommittedAttachment {
        attachment_id: upload.attachment_id,
        expected_sha256: sha256,
        owner_agent_id: "agent-a".into(),
        project_id: Some("project-a".into()),
        title: title.into(),
        mime: "text/plain".into(),
        digest: "e".repeat(64),
        byte_count: 7,
        image_dimensions: None,
        created_at: 1_200,
    }
}

fn foreign_key_violations(dir: &ScratchDir) -> i64 {
    rusqlite::Connection::open(dir.join("ask.db"))
        .unwrap()
        .query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |row| {
            row.get(0)
        })
        .unwrap()
}

/// Assert a refused ask write minted nothing: the upload is still committed and
/// unadopted, and no blob reference was taken for its bytes.
fn assert_upload_untouched(
    store: &AlfonsoCoreStore,
    adoption: &prefrontal_core_store::AdoptCommittedAttachment,
) {
    assert!(
        store
            .artifact_staged_from(&adoption.attachment_id)
            .unwrap()
            .is_none(),
        "a refused ask write must not leave a minted artifact behind"
    );
    assert_eq!(
        store
            .attachment_upload(&adoption.attachment_id)
            .unwrap()
            .expect("the upload row must survive a refused ask write")
            .state,
        "committed"
    );
    assert!(store.artifact_blob(&adoption.digest).unwrap().is_none());
}

#[test]
fn refused_ask_record_mints_no_artifact_from_its_staged_upload() {
    let (dir, store) = fresh_store();
    store
        .record(&blocking_parent_ask("ask_open_first", "bg_adopt_record"))
        .unwrap();
    let adoption = committed_upload_adoption(&store, "evidence.txt");
    let associations = [prefrontal_core_store::ArtifactAssociation::AdoptCommitted(
        adoption.clone(),
    )];
    // The task already holds an open blocking question, so this insert fails
    // after the ask row would have been written and before the association.
    let refused = store.record_with_attachments_and_associations(
        &blocking_parent_ask("ask_open_second", "bg_adopt_record"),
        &[],
        &associations,
        262_144,
    );
    assert!(refused.is_err(), "{refused:?}");
    assert!(store.get("ask_open_second").unwrap().is_none());
    assert_upload_untouched(&store, &adoption);
    assert_eq!(foreign_key_violations(&dir), 0);

    // The same upload adopts cleanly on the retry for a task with no open question.
    let (request, artifact_ids) = store
        .record_with_attachments_and_associations(
            &blocking_parent_ask("ask_open_retry", "bg_adopt_record_retry"),
            &[],
            &associations,
            262_144,
        )
        .unwrap();
    let minted = store
        .artifact_staged_from(&adoption.attachment_id)
        .unwrap()
        .expect("the retry mints the artifact");
    assert_eq!(artifact_ids, vec![minted.artifact_id.clone()]);
    assert!(store
        .ask_has_artifact(&request.request_id, &minted.artifact_id)
        .unwrap());
    assert!(store
        .attachment_upload(&adoption.attachment_id)
        .unwrap()
        .is_none());
    assert_eq!(
        store
            .artifact_blob(&adoption.digest)
            .unwrap()
            .unwrap()
            .refcount,
        1
    );
    assert_eq!(foreign_key_violations(&dir), 0);
}

#[test]
fn refused_ask_append_mints_no_artifact_from_its_staged_upload() {
    let (dir, store) = fresh_store();
    store
        .record(&blocking_parent_ask("ask_append_closed", "bg_adopt_append"))
        .unwrap();
    store
        .persist_answer("ask_append_closed", "yes", 1_100)
        .unwrap();
    let adoption = committed_upload_adoption(&store, "late-evidence.txt");
    let refused = store
        .append_ask_context_with_associations(
            "ask_append_closed",
            "late context",
            &[],
            &[prefrontal_core_store::ArtifactAssociation::AdoptCommitted(
                adoption.clone(),
            )],
            262_144,
            1_300,
        )
        .unwrap_err();
    assert_eq!(
        refused.refusal().map(|refusal| refusal.code),
        Some(prefrontal_core_store::ASK_NOT_OPEN),
        "{refused:?}"
    );
    assert_upload_untouched(&store, &adoption);
    assert_eq!(foreign_key_violations(&dir), 0);

    store
        .record(&blocking_parent_ask(
            "ask_append_open",
            "bg_adopt_append_open",
        ))
        .unwrap();
    let (thread, artifact_ids) = store
        .append_ask_context_with_associations(
            "ask_append_open",
            "context with evidence",
            &[],
            &[prefrontal_core_store::ArtifactAssociation::AdoptCommitted(
                adoption.clone(),
            )],
            262_144,
            1_400,
        )
        .unwrap();
    let minted = store
        .artifact_staged_from(&adoption.attachment_id)
        .unwrap()
        .expect("the append mints the artifact");
    assert_eq!(artifact_ids, vec![minted.artifact_id.clone()]);
    assert_eq!(
        thread.last().unwrap().artifact_ids,
        Some(vec![minted.artifact_id])
    );
    assert_eq!(foreign_key_violations(&dir), 0);
}
