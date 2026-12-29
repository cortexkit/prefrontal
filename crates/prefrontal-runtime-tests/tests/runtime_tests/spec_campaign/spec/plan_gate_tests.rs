// What a round records about its slice plan, and the checks between a plan and the
// work it starts. Included into campaign_scaffolding.rs.

/// A provider refused one seat's input and a runner-up took the slot. The round's
/// record names both models whether or not the merge returned a slice plan.
#[test]
fn a_round_names_a_refused_seat_with_and_without_a_slice_plan() {
    let rt = runtime();
    init_git_repo(&rt.core_ctx.project_root);
    let now = now_ms();
    for with_plan in [false, true] {
        let id = format!("ct_refused_seat_record_{with_plan}");
        let attempt = seed_carry_merge(&rt, &id, 0, &[0], now);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE llm_attempt SET error_json=?2
             WHERE consult_id=?1 AND subject_key='slot1:test-provider/one'",
            rusqlite::params![
                id,
                json!({
                    "code": "provider_refused",
                    "detail": "Provider test-provider refused the input on safety grounds",
                })
                .to_string()
            ],
        )
        .unwrap();
        let replacement = "slot1:test-provider/two";
        let replacement_id = consult_attempt_id(&id, ConsultPhase::Fanout, 0, replacement, 1);
        conn.execute(
            "INSERT INTO llm_attempt
             (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,payload_digest,
              registry_context_json,session_id,send_id,state,next_action_at,created_at,sent_at,settled_at)
             VALUES (?1,?2,'spec','fanout',0,?3,1,3,'d',?4,?5,?6,'replied',?7,?7,?7,?7)",
            rusqlite::params![
                replacement_id,
                id,
                replacement,
                json!({
                    "slot": 1,
                    "replaces_subject": "slot1:test-provider/one",
                    "member": {"route_key": "test-provider/two", "prompt_params": {"variant": "high"}},
                })
                .to_string(),
                format!("session-{replacement_id}"),
                format!("send-{replacement_id}"),
                now
            ],
        )
        .unwrap();
        drop(conn);
        let mut reply: Value = serde_json::from_str(&continuing_aggregator_reply()).unwrap();
        if with_plan {
            reply["slice_plan"] = owner_candidate_plan();
        }
        assert!(
            rt.campaign.harvest_spec_aggregator(
                rt.campaign_ports(),
                &attempt,
                Some(&reply.to_string()),
                None,
                now + 1
            ),
            "{:?}",
            rt.store
                .get_llm_attempt(&attempt.attempt_id)
                .unwrap()
                .unwrap()
                .error_json
        );
        let round = rt.store.list_spec_rounds(&id).unwrap().remove(0);
        let validation: Value = serde_json::from_str(&round.validation_json).unwrap();
        assert_eq!(
            validation["slice_plan"].is_object(),
            with_plan,
            "{validation}"
        );
        let refusals = validation["seat_refusals"].as_array().unwrap_or_else(|| {
            panic!("with_plan={with_plan}: the round lost its refused seat: {validation}")
        });
        assert_eq!(refusals.len(), 1, "{validation}");
        assert_eq!(refusals[0]["slot"], 1);
        assert_eq!(refusals[0]["routeKey"], "test-provider/one");
        assert_eq!(refusals[0]["reseatedOn"], "test-provider/two");
    }
}

/// A campaign fired from one repository can plan work in a subfolder of another. The
/// round and mint both look for the plan's crates at the top of that other checkout,
/// so a plan that puts one crate's work into a sibling is refused in the round.
#[tokio::test]
async fn a_round_checks_the_plan_against_the_crates_mint_will_see() {
    let rt = runtime();
    init_git_repo(&rt.core_ctx.project_root);
    let top = rt.core_ctx.project_root.join("named-root");
    init_git_repo(&top);
    let root = top.join("services/api");
    std::fs::create_dir_all(&root).unwrap();
    for name in ["cerebellum", "cerebellum-computer"] {
        std::fs::create_dir_all(top.join("crates").join(name)).unwrap();
    }
    let id = "ct_named_root_crates";
    let now = now_ms();
    let attempt = seed_spec_aggregator_merge(&rt, id, now);
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute(
        "UPDATE consult SET resolved_scope_json=?2 WHERE consult_id=?1",
        rusqlite::params![id, json!({"root": root.to_string_lossy()}).to_string()],
    )
    .unwrap();
    conn.execute(
        "UPDATE campaign SET spec_document_json=?2 WHERE campaign_id=?1",
        rusqlite::params![
            id,
            json!({"schema": 1, "sections": {
                "base": "The computer implementation belongs in crates/cerebellum-computer/."
            }})
            .to_string()
        ],
    )
    .unwrap();
    let plan = json!({"schema": 1, "slices": [{
        "id": "computer",
        "acceptance_criteria": ["The computer passes its tests."],
        "dependencies": [],
        "file_fence": ["crates/cerebellum/src/computer/**"]
    }]});
    let reply = json!({
        "schema": SPEC_AGGREGATOR_REPLY_SCHEMA_V1,
        "findings": [],
        "revised_sections": [],
        "unrevised_sections": {"base": "No reviewer finding touches it."},
        "slice_plan": plan,
        "convergence_assessment": round_zero_continue_assessment(),
        "summary": "Folded."
    })
    .to_string();
    assert!(
        rt.campaign.harvest_spec_aggregator(
            rt.campaign_ports(),
            &attempt,
            Some(&reply),
            None,
            now + 1
        ),
        "{:?}",
        rt.store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap()
            .error_json
    );
    let refusal = "substitutes existing crate crates/cerebellum-computer";
    let round = rt.store.list_spec_rounds(id).unwrap().remove(0);
    let findings: Vec<SpecFinding> = serde_json::from_str(&round.findings_json).unwrap();
    assert!(
        findings
            .iter()
            .any(|finding| finding.blocking && finding.detail.contains(refusal)),
        "the round must raise the refusal mint would raise: {findings:?}"
    );

    conn.execute(
        "UPDATE consult SET phase='mint',round=-1,phase_epoch=9 WHERE consult_id=?1",
        [id],
    )
    .unwrap();
    conn.execute(
        "UPDATE campaign SET phase='mint',round_cursor=-1,phase_epoch=9,holding_reason=NULL,slice_plan_json=?2 WHERE campaign_id=?1",
        rusqlite::params![id, plan.to_string()],
    )
    .unwrap();
    drop(conn);
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    let error = rt
        .campaign
        .spec_drive_mint_seam(rt.owned_campaign_ports(), &snapshot)
        .await
        .unwrap_err();
    assert!(error.message.contains(refusal), "{error:?}");
}

/// A runner that refuses the re-ask outright spends it like a reply without a plan
/// does. The next pass asks the owner, also after a restart, and sends nothing more.
#[tokio::test]
async fn a_refused_slice_plan_reask_parks_the_fold_instead_of_repeating() {
    let first = runtime();
    let id = "ct_reask_host_refused";
    seed_spec_synthesize_with_null_plan(
        &first,
        id,
        now_ms(),
        "[]",
        &json!({"schema": 1, "sections": {"intent": "folded intent bytes"}}).to_string(),
    );
    let snapshot = first.store.get_consult_snapshot(id).unwrap().unwrap();
    assert!(!first
        .campaign
        .spec_drive_synthesize_seam(first.owned_campaign_ports(), &snapshot)
        .await
        .unwrap());

    let (rt, _) = restarted_spare_runtime(&first);
    // Three more passes: before the refusal counted, each of them sent another re-ask
    // and the last one ran into the store's limit on attempts.
    for pass in 0..3 {
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        for reask in slice_plan_reask_attempts(&snapshot) {
            if reask.state == LlmAttemptState::Prepared {
                rt.store
                    .fail_llm_attempt_send(
                        &reask.attempt_id,
                        &json!({"code": "host_refused", "class": "permanent", "reason": "host_refused"})
                            .to_string(),
                        now_ms(),
                    )
                    .unwrap();
            }
        }
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(!rt
            .campaign
            .spec_drive_synthesize_seam(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(slice_plan_reask_attempts(&snapshot).len(), 1, "pass {pass}");
        assert_eq!(snapshot.consult.phase, LifecyclePhase::Synthesize);
        assert!(
            AskStore::get(rt.store.as_ref(), &slice_plan_absent_ask_id(id))
                .unwrap()
                .is_some_and(|ask| ask.answer.is_none()),
            "pass {pass}: the owner has the recovery question"
        );
    }
    let ask_id = slice_plan_absent_ask_id(id);
    let ask = AskStore::get(rt.store.as_ref(), &ask_id).unwrap().unwrap();
    assert!(rt.store.proceed_elapsed_veto(&ask_id, ask.asked_at + 25 * 60 * 60 * 1_000, None)
        .unwrap().is_none());
    assert!(ask.default_decision.is_none());
    assert_eq!(ask.silence_policy.unwrap().wait_until, None);
    assert!(ask.options.unwrap().iter().any(|option| option.label == "refire" && option.recommended == Some(true)));
}

/// A re-ask that brought a plan in an earlier round doesn't spend the re-ask of a later
/// fold. The store numbers the re-asks of all rounds together and takes three, so after
/// those the owner is asked instead.
#[tokio::test]
async fn a_later_fold_without_a_plan_gets_its_own_reask_while_the_store_takes_one() {
    for (earlier, expected) in [(1, 2), (3, 3)] {
        let rt = runtime();
        let id = "ct_reask_of_a_later_fold";
        seed_spec_synthesize_with_null_plan(
            &rt,
            id,
            now_ms(),
            "[]",
            &json!({"schema": 1, "sections": {"intent": "folded intent bytes"}}).to_string(),
        );
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        for n in 1..=earlier {
            let attempt_id = consult_attempt_id(
                id,
                ConsultPhase::Synthesize,
                -1,
                SPEC_SLICE_PLAN_REASK_SUBJECT,
                n,
            );
            conn.execute(
                "INSERT INTO llm_attempt
                 (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
                  payload_digest,session_id,send_id,state,next_action_at,created_at,sent_at,settled_at)
                 VALUES (?1,?2,'spec','synthesize',-1,?3,?4,2,'d',?5,?6,'replied',0,0,0,0)",
                rusqlite::params![
                    attempt_id,
                    id,
                    SPEC_SLICE_PLAN_REASK_SUBJECT,
                    n,
                    format!("session-{attempt_id}"),
                    format!("send-{attempt_id}")
                ],
            )
            .unwrap();
        }
        let owner_is_asked = || {
            AskStore::get(rt.store.as_ref(), &slice_plan_absent_ask_id(id))
                .unwrap()
                .is_some_and(|ask| ask.answer.is_none())
        };

        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(!rt
            .campaign
            .spec_drive_synthesize_seam(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        let reasks = slice_plan_reask_attempts(&snapshot);
        assert_eq!(reasks.len(), expected, "{earlier} earlier re-asks");
        assert_eq!(owner_is_asked(), earlier == 3, "{earlier} earlier re-asks");
        let Some(own) = reasks
            .into_iter()
            .find(|reask| reask.state == LlmAttemptState::Prepared)
        else {
            assert_eq!(earlier, 3, "the later fold got no re-ask");
            continue;
        };
        assert_eq!(own.attempt_n, 2);

        // Its own failed re-ask still parks the fold.
        rt.store
            .fail_llm_attempt_send(
                &own.attempt_id,
                &json!({"code": "host_refused", "class": "permanent", "reason": "host_refused"})
                    .to_string(),
                now_ms(),
            )
            .unwrap();
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(!rt
            .campaign
            .spec_drive_synthesize_seam(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(slice_plan_reask_attempts(&snapshot).len(), expected);
        assert!(owner_is_asked());
    }
}

/// Harvest one round over a complete document with the given verdict and slice plan.
/// The campaign's one seat answered without a finding.
fn harvest_round_with_plan(
    rt: &ManagerRuntime,
    id: &str,
    mint: SpecMintPolicy,
    verdict: Verdict,
    slice_plan: Value,
) {
    let now = now_ms();
    let attempt = seed_spec_aggregator_merge(rt, id, now);
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute(
        "UPDATE campaign SET integration_ref='main',spec_document_json=?2 WHERE campaign_id=?1",
        rusqlite::params![
            id,
            json!({"schema": 1, "mint": mint, "sections": {
                "intent": "Add the one module src/only.rs.",
                "constraints": "Only src/only.rs changes.",
                "acceptance_sketch": "The only module passes its test.",
                "non_goals": "Nothing else.",
                "open_questions": "None.",
            }})
            .to_string()
        ],
    )
    .unwrap();
    conn.execute(
        "UPDATE llm_attempt SET registry_context_json=?2 WHERE consult_id=?1",
        rusqlite::params![
            id,
            json!({"routeKey": "test-provider/test-model"}).to_string()
        ],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO member_verdict
         (consult_id,round,member_key,attempt_id,verdict_json,based_on,ingest_flags_json,created_at)
         VALUES (?1,0,'slot0:test-provider/test-model',?2,?3,0,'{}',?4)",
        rusqlite::params![
            id,
            format!("member-{id}"),
            json!({
                "schema": SPEC_MEMBER_REPLY_SCHEMA_V1,
                "findings": [],
                "proposed_sections": {},
                "summary": "Nothing blocks."
            })
            .to_string(),
            now
        ],
    )
    .unwrap();
    drop(conn);
    let reply = json!({
        "schema": SPEC_AGGREGATOR_REPLY_SCHEMA_V1,
        "findings": [],
        "revised_sections": [],
        "unrevised_sections": {"intent": "The section already says what the slice needs."},
        "convergence_assessment": ConvergenceAssessment {
            trajectory: vec![],
            novelty_rate: 0.0,
            chair_supply: None,
            verdict,
            continue_rounds: None,
            read: "Nothing in the reviews blocks the fold.".to_string(),
            unknown_fields: BTreeMap::new(),
        },
        "slice_plan": slice_plan,
        "summary": "Folded."
    })
    .to_string();
    let attempt = rt
        .store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    assert!(
        rt.campaign.harvest_spec_aggregator(
            rt.campaign_ports(),
            &attempt,
            Some(&reply),
            None,
            now + 1
        ),
        "{:?}",
        rt.store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap()
            .error_json
    );
    assert!(rt
        .store
        .get_campaign(id)
        .unwrap()
        .unwrap()
        .is_escalation_parked());
}

/// Answer the parked campaign's current question with "fold and mint as-is" and let
/// the campaign take the answer.
async fn accept_parked_fold(rt: &ManagerRuntime, id: &str) {
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    let ask_id = spec_owner_loop_ask_id(&snapshot, 0);
    AskStore::persist_answer(rt.store.as_ref(), &ask_id, "fold and mint as-is", now_ms()).unwrap();
    assert_eq!(
        rt.campaign
            .spec_drive_owner_loop_parked_seam(rt.campaign_ports(), &snapshot)
            .await
            .unwrap(),
        OwnerLoopParkDrive::Advanced
    );
    assert_eq!(
        rt.store.get_consult(id).unwrap().unwrap().phase,
        LifecyclePhase::Synthesize
    );
}

/// The owner accepts a fold whose question said there was no plan. The plan a re-ask
/// then supplies gets a question of its own, also after a restart, and so does a plan
/// that takes the place of an accepted one in the same round.
#[tokio::test]
async fn mint_owner_yes_covers_only_the_plan_its_question_showed() {
    let first = runtime();
    init_git_repo(&first.core_ctx.project_root);
    let id = "ct_owner_yes_without_a_plan";
    harvest_round_with_plan(
        &first,
        id,
        SpecMintPolicy::Owner,
        Verdict::FoldAndMint,
        Value::Null,
    );
    let report = consult_output_directory(&first.core_ctx.project_root.to_string_lossy(), id)
        .join(format!("consult-{id}/owner-loop-round-0.md"));
    let shown = std::fs::read_to_string(&report).unwrap();
    assert!(
        shown.contains("No machine slice plan was supplied"),
        "{shown}"
    );
    accept_parked_fold(&first, id).await;

    let snapshot = first.store.get_consult_snapshot(id).unwrap().unwrap();
    assert!(!first
        .campaign
        .spec_drive_synthesize_seam(first.owned_campaign_ports(), &snapshot)
        .await
        .unwrap());
    let snapshot = first.store.get_consult_snapshot(id).unwrap().unwrap();
    let reask = acknowledge_send(&first, slice_plan_reask_attempts(&snapshot)[0], now_ms());
    assert!(first.campaign.harvest_spec_slice_plan_reask(
        first.campaign_ports(),
        &reask,
        &project_report_folder(&first),
        Some(&json!({"slice_plan": owner_candidate_plan()}).to_string()),
        now_ms()
    ));

    let (rt, _) = restarted_spare_runtime(&first);
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    assert_eq!(snapshot.consult.phase, LifecyclePhase::MintPending);
    assert!(
        !rt.campaign
            .spec_drive_mint_pending_seam(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap(),
        "a yes to a question without a plan must not start the plan that came later"
    );
    assert_owner_candidate_park(&rt, id).await;
    let mint_ask_id = format!("owner-loop-{id}-mint-r0");
    let ask = AskStore::get(rt.store.as_ref(), &mint_ask_id)
        .unwrap()
        .unwrap();
    assert!(ask.answer.is_none(), "{ask:?}");
    assert!(!rt.store.spec_owner_mint_pending(id).unwrap());

    // Another plan takes the accepted one's place before mint, in the same round.
    accept_parked_fold(&rt, id).await;
    let mut other = owner_candidate_plan();
    other["slices"][0]["file_fence"] = json!(["src/other.rs"]);
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE synthesis_result SET result_json=?2 WHERE consult_id=?1",
            rusqlite::params![id, json!({"slice_plan": other}).to_string()],
        )
        .unwrap();
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    assert!(!rt
        .campaign
        .spec_drive_synthesize_seam(rt.owned_campaign_ports(), &snapshot)
        .await
        .unwrap());
    assert!(rt
        .store
        .get_campaign(id)
        .unwrap()
        .unwrap()
        .is_escalation_parked());
    let ask = AskStore::get(rt.store.as_ref(), &mint_ask_id)
        .unwrap()
        .unwrap();
    assert!(
        ask.answer.is_none() && ask.answered_at.is_none() && ask.consumed_at.is_none(),
        "the question is open again for the other plan: {ask:?}"
    );
    assert!(!rt.store.spec_owner_mint_pending(id).unwrap());
    let shown = std::fs::read_to_string(&report).unwrap();
    assert!(shown.contains("src/other.rs"), "{shown}");
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    assert_eq!(
        rt.campaign
            .spec_drive_owner_loop_parked_seam(rt.campaign_ports(), &snapshot)
            .await
            .unwrap(),
        OwnerLoopParkDrive::Waiting,
        "the answer about the first plan must not answer for the second"
    );
    assert_no_spec_items_or_worker_launch(&rt, id);

    // The yes to the plan that is shown starts it.
    answer_owner_and_mint(&rt, id).await;
}

/// The owner reads beside the options that a yes doesn't start a plan that the checks
/// refuse, and whether the corrected one comes back to him.
#[test]
fn the_owner_question_says_what_a_yes_does_with_an_unusable_plan() {
    let mut declared_too_few = owner_candidate_plan();
    declared_too_few["declared_slice_count"] =
        json!(declared_too_few["slices"].as_array().unwrap().len() + 1);
    for (case, mint, plan, expected) in [
        (
            "missing",
            SpecMintPolicy::Auto,
            Value::Null,
            Some("This round has no slice plan. \"fold and mint as-is\" asks the merge model for one first; if it passes the checks, its slices start without another question."),
        ),
        (
            "refused",
            SpecMintPolicy::Owner,
            declared_too_few,
            Some("the machine plan must cover every slice the plan describes. \"fold and mint as-is\" keeps the fold, but asks the merge model for a corrected plan first; you decide on that plan before its slices start."),
        ),
        ("usable", SpecMintPolicy::Auto, owner_candidate_plan(), None),
    ] {
        let rt = runtime();
        init_git_repo(&rt.core_ctx.project_root);
        let id = format!("ct_owner_question_plan_{case}");
        harvest_round_with_plan(&rt, &id, mint, Verdict::Escalate, plan);
        let snapshot = rt.store.get_consult_snapshot(&id).unwrap().unwrap();
        let ask = AskStore::get(rt.store.as_ref(), &spec_owner_loop_ask_id(&snapshot, 0))
            .unwrap()
            .unwrap();
        match expected {
            Some(expected) => assert!(ask.question.ends_with(expected), "{case}: {}", ask.question),
            None => assert!(!ask.question.contains("merge model"), "{case}: {}", ask.question),
        }
    }
}

/// `validation_only` ends with its review. The owner's yes to a fold whose plan the
/// validator rejected closes the campaign, also after a restart: no re-ask looks for a
/// plan that could start work.
#[tokio::test]
async fn an_accepted_validation_only_fold_with_a_rejected_plan_starts_no_work() {
    let first = runtime();
    init_git_repo(&first.core_ctx.project_root);
    let id = "ct_validation_only_rejected_plan";
    let slice = |fence: &str| {
        json!({
            "id": "only",
            "acceptance_criteria": ["The only module passes its test."],
            "dependencies": [],
            "file_fence": [fence]
        })
    };
    harvest_round_with_plan(
        &first,
        id,
        SpecMintPolicy::Auto,
        Verdict::Escalate,
        json!({"schema": 1, "slices": [slice("src/only.rs"), slice("src/twin.rs")]}),
    );
    rusqlite::Connection::open(&first.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "INSERT INTO spec_validation (consult_id,validation_only,requested_at) VALUES (?1,1,?2)",
            rusqlite::params![id, now_ms()],
        )
        .unwrap();
    accept_parked_fold(&first, id).await;

    let (rt, _) = restarted_spare_runtime(&first);
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    assert!(rt
        .campaign
        .spec_drive_synthesize_seam(rt.owned_campaign_ports(), &snapshot)
        .await
        .unwrap());
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    assert_eq!(snapshot.consult.phase, LifecyclePhase::Done);
    assert!(
        slice_plan_reask_attempts(&snapshot).is_empty(),
        "a campaign that starts no work needs no repaired plan"
    );
    assert_no_spec_items_or_worker_launch(&rt, id);
}
