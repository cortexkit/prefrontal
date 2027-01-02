use super::{provider_outage, RunnerHeadSubscription};
use crate::inbox::runner_head::{routing_model_pair, send_model, wire_sends_no_model};
use crate::llm_runner_consumer::refusal_rule::{routing_gave_no_answer, ROUTING_UNAVAILABLE};
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use prefrontal_core_store::{
    inbox::{
        account_continuation::{key, FAMILY},
        InboxContext, InboxTarget,
    },
    runner_head::{RunnerHeadAccountWait, RunnerHeadLookup, RunnerHeadObservation},
};
use serde_json::{json, Value};

/// The message that continues a head turn that an account wait or an outage cut short. The head
/// reads it as its next turn, so it says what stopped and what to do, not the account's identity.
fn continuation_text(provider_code: &str, outage: bool) -> String {
    let why = if provider_code == ROUTING_UNAVAILABLE {
        "AI Model Routing, which picks the model account, did not answer"
    } else if outage {
        "the provider of the model it ran on was overloaded or could not be reached"
    } else if provider_code == "account_selection_refused" {
        "no model account was free to run it"
    } else {
        "the model account it ran on reached its usage limit"
    };
    format!(
        "Your last turn stopped before it finished: {why}. It can go on now, so \
         pick up the work that turn was doing. If it is already done or no longer needed, say so in one line and stop."
    )
}

impl RunnerHeadSubscription {
    pub(super) fn retire_account_wait(
        &self,
        reading: &mut RunnerHeadObservation,
        started_run: &str,
    ) -> Result<(), String> {
        if let Some(wait) = &reading.account_wait_continuation {
            if wait.run_id != started_run {
                let withdrawn = self
                    .store
                    .inbox_withdraw_account_continuation(
                        &self.binding.agent_id,
                        &self.binding.native_session,
                        &wait.run_id,
                        crate::clock::now_ms(),
                    )
                    .map_err(|error| error.to_string())?;
                // Something else than the continuation started this turn, for example a message
                // by the person. If it fails too, it gets the whole series of tries again.
                if withdrawn {
                    reading.outage = None;
                }
                reading.account_wait_continuation = None;
            }
        }
        Ok(())
    }

    pub(super) fn account_wait_ended(
        &self,
        reading: &mut RunnerHeadObservation,
        run: &str,
        state: &str,
        error: Option<&Value>,
        now: i64,
    ) -> Result<(), String> {
        if self.is_window_canary()? {
            return Ok(());
        }
        if cortexkit_role_llm_runner::run::RunState::parse(state).is_terminal() {
            let record = self
                .store
                .runner_head_move_wait(&self.binding.agent_id)
                .map_err(|error| error.to_string())?;
            if let Some(record) = record.filter(|record| {
                record.native_session == self.binding.native_session && record.run_id == run
            }) {
                let moved = match record.finished {
                    Some(moved) => moved,
                    None => self
                        .store
                        .finish_runner_head_move_wait(
                            &self.binding.agent_id,
                            &record,
                            state == "cancelled",
                            now,
                        )
                        .map_err(|error| error.to_string())?,
                };
                if moved && state == "error" {
                    return Ok(());
                }
            }
        }
        // A delayed finish cannot wake a head that already started another turn,
        // or reset the newer turn's consecutive account-wait count.
        if reading
            .latest_started_run
            .as_deref()
            .is_some_and(|started| started != run)
        {
            return Ok(());
        }
        let code = error.and_then(|error| error["provider_code"].as_str());
        let silent = error
            .zip(code)
            .is_some_and(|(error, code)| routing_gave_no_answer(code, error.get("detail")));
        let code = if silent {
            Some(ROUTING_UNAVAILABLE)
        } else {
            code
        };
        let account_wait = code.is_some_and(cortexkit_role_llm_runner::errors::is_account_wait);
        let outage = silent || provider_outage::ended_turn(error);
        if state != "error" || !(account_wait || outage) {
            // Pauses are owned by the runner; only terminal ends reset the streak.
            if cortexkit_role_llm_runner::run::RunState::parse(state).is_terminal()
                && (state != "error" || reading.last_account_wait_run.as_deref() != Some(run))
            {
                reading.account_wait_ends = 0;
                reading.outage = None;
            }
            return Ok(());
        }
        if reading.last_account_wait_run.as_deref() == Some(run)
            && reading.account_wait_continuation.is_none()
        {
            return Ok(());
        }
        if reading
            .account_wait_continuation
            .as_ref()
            .is_none_or(|wait| wait.run_id != run)
        {
            let error = error.expect("account wait has an error");
            let delay = crate::routing_wait::runner_retry_after_ms(error);
            let mut account_resets_at_ms = None;
            let next_try = if outage {
                reading.account_wait_ends = 0;
                let next_try = self.next_outage_try(reading, run, now)?;
                if next_try.is_none() {
                    return Ok(());
                }
                next_try
            } else {
                reading.outage = None;
                None
            };
            let due_at_ms = next_try
                .or_else(|| delay.map(|delay| now.saturating_add(delay)))
                .or_else(|| {
                    let reset = error["resets_at_ms"].as_i64()?;
                    // Another account can free up long before this one's reset. Asking Routing
                    // early costs no turn: before the reset, only the end of a block that
                    // Routing had proof of starts one. A send without a model has no such check,
                    // so it would start a turn at the limit.
                    let checked = self.store.inbox_account_gate_enabled()
                        && !wire_sends_no_model(&self.binding.harness);
                    // If the last turns ended at the limit again, Routing's answers don't fit
                    // this account, so the next check comes later.
                    let early = now.saturating_add(
                        crate::routing_wait::ACCOUNT_WAIT_RECHECK_MS
                            << reading.account_wait_ends.min(4),
                    );
                    if !checked || reset <= early {
                        return Some(reset);
                    }
                    account_resets_at_ms = Some(reset);
                    Some(early)
                })
                .unwrap_or_else(|| {
                    now.saturating_add(
                        (5 * 60_000_i64)
                            .saturating_mul(1_i64 << reading.account_wait_ends.min(4))
                            .min(60 * 60_000),
                    )
                });
            let model =
                (!wire_sends_no_model(&self.binding.harness)).then(|| send_model(&self.binding));
            let residence_epoch = match self
                .store
                .locate_runner_head(&self.binding.agent_id)
                .map_err(|error| error.to_string())?
            {
                RunnerHeadLookup::Located(location)
                    if location.runner_module == self.binding.runner_module
                        && location.harness == self.binding.harness
                        && location.session == self.binding.native_session =>
                {
                    Some(location.residence_epoch)
                }
                _ => None,
            };
            if !outage {
                reading.account_wait_ends = reading.account_wait_ends.saturating_add(1);
            }
            reading.last_account_wait_run = Some(run.into());
            reading.account_wait_continuation = Some(RunnerHeadAccountWait {
                run_id: run.into(),
                due_at_ms: due_at_ms.max(now),
                account_resets_at_ms,
                provider_code: code.unwrap().into(),
                account_ref: error["account_ref"].as_str().map(str::to_owned),
                provider: model
                    .and_then(routing_model_pair)
                    .map(|(provider, _)| provider.to_owned()),
                model: model.cloned(),
                native_session: Some(self.binding.native_session.clone()),
                plan_identity: Some(self.binding.plan_identity.clone()),
                residence_epoch,
                routing_block_seen: false,
                supply_changed_at_ms: None,
                outage,
            });
            // A crash between reservation and post must not shift a relative delay
            // or increment the consecutive-end count when the run end is observed again.
            self.save_observation(reading.clone(), true)?;
        }
        let key = key(&self.binding.native_session, run);
        // The end of a run can be seen again after an update that changed the text below. The
        // inbox refuses another text under a key it knows, and the stored message still serves.
        if self
            .store
            .inbox_core_notice_recorded(FAMILY, &key)
            .map_err(|error| error.to_string())?
        {
            return Ok(());
        }
        let wait = reading.account_wait_continuation.as_ref().unwrap();
        let context = InboxContext::core(FAMILY, Attention::Wake).with_source(
            json!({
                "run_id": wait.run_id, "provider_code": wait.provider_code,
                "account_ref": wait.account_ref, "due_at_ms": wait.due_at_ms,
            }),
            false,
        );
        let mut notice = Notice::new(
            key,
            Content::text(continuation_text(&wait.provider_code, wait.outage)),
            Attention::Wake,
        );
        notice.deliver_after_ms = Some(wait.due_at_ms.max(0) as u64);
        self.store
            .inbox_insert(
                &context,
                &InboxTarget::Head(self.binding.agent_id.clone()),
                &notice,
                &[],
                now,
            )
            .map_err(|error| error.to_string())?
            .map_err(|error| format!("account-wait inbox post refused: {error:?}"))?;
        Ok(())
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::manager_runtime::ManagerRuntime;
    use crate::runner_head_runtime::{RunnerHeadDescribeCache, ScopedRunnerHeadObservationPort};
    use prefrontal_core_store::{
        dev_descriptor, open_migrated_for_tests, runner_head::RunnerHeadBinding, AlfonsoCoreStore,
        ScratchDir,
    };
    use std::sync::{Arc, Weak};

    #[test]
    fn continuation_names_the_cause_and_never_the_account() {
        let limit = super::continuation_text("account_limit_exhausted", false);
        assert!(limit.contains("reached its usage limit"), "{limit}");
        let refused = super::continuation_text("account_selection_refused", false);
        assert!(refused.contains("no model account was free"), "{refused}");
        let silent = super::continuation_text(ROUTING_UNAVAILABLE, true);
        assert!(silent.contains("did not answer"), "{silent}");
        let outage = super::continuation_text("provider_error", true);
        assert!(
            outage.contains("overloaded or could not be reached"),
            "{outage}"
        );
        for text in [limit, refused, silent, outage] {
            assert!(text.contains("pick up the work that turn was doing"));
            assert!(!text.contains("account_"), "{text}");
        }
    }

    pub(in crate::runner_head_runtime) fn fixture() -> (
        ScratchDir,
        Arc<AlfonsoCoreStore>,
        Arc<ManagerRuntime>,
        RunnerHeadSubscription,
        i64,
    ) {
        fixture_on("opencode")
    }

    fn fixture_on(
        harness: &str,
    ) -> (
        ScratchDir,
        Arc<AlfonsoCoreStore>,
        Arc<ManagerRuntime>,
        RunnerHeadSubscription,
        i64,
    ) {
        let scratch = ScratchDir::new("account-wait-selection");
        let root = scratch.path();
        let database = root.join("core.sqlite");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "account-wait-selection",
                database.to_string_lossy(),
            ))
            .unwrap(),
        );
        let selected = json!({"provider":"selected-platform", "model":"picked", "variant":"high", "service_tier":"standard"});
        let mut binding = RunnerHeadBinding {
            agent_id: "head-waiting".into(),
            runner_module: "thalamus-harness".into(),
            harness: harness.into(),
            native_session: "native:session".into(),
            project_root: root.to_string_lossy().into_owned(),
            model: json!({"provider":"initial", "model":"old"}),
            plan: json!({"model": selected}),
            plan_identity: "updated-plan".into(),
            host_started_at_ms: None,
            adopted_at_ms: None,
        };
        store
            .register_inbox_test_head(&binding.agent_id, &binding.harness, &binding.native_session)
            .unwrap();
        store.record_runner_head_plan(&binding, 1).unwrap();
        store
            .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 2)
            .unwrap();
        binding = store
            .runner_head_binding(&binding.agent_id)
            .unwrap()
            .unwrap();
        let epoch = store
            .get_agent_row(&binding.agent_id)
            .unwrap()
            .unwrap()
            .residence
            .unwrap()
            .epoch;
        let runtime = Arc::new(ManagerRuntime::new_for_tests(
            store.clone(),
            root.join("absent-connection.json"),
            database,
            root.to_owned(),
        ));
        let reading = store.runner_head_observation(&binding.agent_id).unwrap();
        let subscription = RunnerHeadSubscription::new(
            &runtime,
            binding.clone(),
            Arc::new(ScopedRunnerHeadObservationPort {
                runtime: Weak::new(),
                binding: binding.clone(),
                describe_cache: Arc::new(RunnerHeadDescribeCache::default()),
            }),
            reading,
        );
        (scratch, store, runtime, subscription, epoch)
    }

    #[tokio::test]
    async fn a_far_reset_is_checked_early_only_where_routing_is_asked() {
        let reset = 4 * 24 * 60 * 60_000;
        let recheck = 100 + crate::routing_wait::ACCOUNT_WAIT_RECHECK_MS;
        for (harness, asks_routing, due) in [
            ("opencode", true, recheck),
            ("opencode", false, reset),
            ("pi", true, reset),
        ] {
            let (_scratch, store, _runtime, subscription, _epoch) = fixture_on(harness);
            if asks_routing {
                store.enable_inbox_account_gate();
            }
            let agent = &subscription.binding.agent_id;
            let mut reading = store.runner_head_observation(agent).unwrap();
            let error = json!({"provider_code":"account_limit_exhausted", "resets_at_ms":reset});
            subscription
                .account_wait_ended(&mut reading, "interrupted", "error", Some(&error), 100)
                .unwrap();
            let wait = reading.account_wait_continuation.unwrap();
            assert_eq!(wait.due_at_ms, due, "{harness}, {asks_routing}");
            assert_eq!(
                wait.account_resets_at_ms,
                (due != reset).then_some(reset),
                "{harness}, {asks_routing}"
            );
            let item = store
                .inbox_core_item_by_key(
                    FAMILY,
                    &key(&subscription.binding.native_session, "interrupted"),
                )
                .unwrap()
                .unwrap();
            assert_eq!(item.notice.deliver_after_ms, Some(due as u64));
            assert_eq!(
                item.source,
                json!({
                    "run_id": "interrupted", "provider_code": "account_limit_exhausted",
                    "account_ref": null, "due_at_ms": due,
                })
            );
        }
    }

    #[tokio::test]
    async fn each_turn_that_ends_at_the_limit_again_doubles_the_early_check() {
        let (_scratch, store, _runtime, subscription, _epoch) = fixture();
        store.enable_inbox_account_gate();
        let agent = &subscription.binding.agent_id;
        let mut reading = store.runner_head_observation(agent).unwrap();
        let day = 24 * 60 * 60_000;
        for (end, reset, factor) in [
            (0, day, Some(1)),
            (1, day, Some(2)),
            (2, day, Some(4)),
            (3, day, Some(8)),
            (4, day, Some(16)),
            (5, day, Some(16)),
            (6, day / 24, None),
        ] {
            assert_eq!(reading.account_wait_ends, end);
            let error = json!({"provider_code":"account_limit_exhausted", "resets_at_ms":reset});
            subscription
                .account_wait_ended(
                    &mut reading,
                    &format!("run-{end}"),
                    "error",
                    Some(&error),
                    100,
                )
                .unwrap();
            let wait = reading.account_wait_continuation.as_ref().unwrap();
            let due = factor.map_or(reset, |factor| {
                100 + factor * crate::routing_wait::ACCOUNT_WAIT_RECHECK_MS
            });
            assert_eq!(wait.due_at_ms, due, "end {end}");
            assert_eq!(
                wait.account_resets_at_ms,
                factor.map(|_| reset),
                "end {end}"
            );
        }
        subscription
            .account_wait_ended(&mut reading, "run-well", "completed", None, 200)
            .unwrap();
        assert_eq!(reading.account_wait_ends, 0);
    }

    #[tokio::test]
    async fn reservation_records_selection_without_changing_the_reposted_notice() {
        use cortexkit_role_agent_inbox::post::PostReply;
        let (_scratch, store, _runtime, subscription, epoch) = fixture();
        let binding = &subscription.binding;
        let selected = &binding.plan["model"];

        // An earlier version stored this message, with a text that has changed since.
        let legacy_key = "account-wait:native:session:interrupted";
        let legacy_source = json!({
            "run_id": "interrupted", "provider_code": "account_limit_exhausted",
            "account_ref": "fixture", "due_at_ms": 2100,
        });
        let mut legacy_notice = Notice::new(
            legacy_key,
            Content::text("Your last turn stopped before it finished: the model account it ran on reached its usage limit. The time named for trying again has passed, so this message continues it. Pick up the work that turn was doing. If it is already done or no longer needed, say so in one line and stop."),
            Attention::Wake,
        );
        legacy_notice.deliver_after_ms = Some(2100);
        let post = |now| {
            store
                .inbox_insert(
                    &InboxContext::core(FAMILY, Attention::Wake)
                        .with_source(legacy_source.clone(), false),
                    &InboxTarget::Head(binding.agent_id.clone()),
                    &legacy_notice,
                    &[],
                    now,
                )
                .unwrap()
                .unwrap()
        };
        post(50);
        let item = store
            .inbox_core_item_by_key(FAMILY, legacy_key)
            .unwrap()
            .unwrap();

        let mut reading = store.runner_head_observation(&binding.agent_id).unwrap();
        let error = json!({"provider_code":"account_limit_exhausted", "retry_after_secs":2, "account_ref":"fixture"});
        subscription
            .account_wait_ended(&mut reading, "interrupted", "error", Some(&error), 100)
            .unwrap();
        let observed = store.runner_head_observation(&binding.agent_id).unwrap();
        let wait = observed.account_wait_continuation.as_ref().unwrap();
        assert_eq!(wait.provider.as_deref(), Some("selected-platform"));
        assert_eq!(wait.model.as_ref(), Some(selected));
        assert_eq!(wait.native_session.as_deref(), Some("native:session"));
        assert_eq!(wait.plan_identity.as_deref(), Some("updated-plan"));
        assert_eq!(wait.residence_epoch, Some(epoch));

        subscription
            .account_wait_ended(&mut reading, "interrupted", "error", Some(&error), 300)
            .unwrap();
        assert_eq!(
            serde_json::to_value(post(400)).unwrap(),
            serde_json::to_value(PostReply::accepted(&item.item_id)).unwrap()
        );
        assert_eq!(
            store.runner_head_observation(&binding.agent_id).unwrap(),
            observed
        );
        assert_eq!(store.inbox_get(&item.item_id).unwrap().unwrap(), item);
    }

    #[tokio::test]
    async fn contradictory_account_wait_receipt_survives_replay_and_newer_start() {
        use cortexkit_role_agent_inbox::read::ItemState;
        use prefrontal_core_store::inbox::{
            ActivityObservation, ClaimReply, ClaimTrigger, InboxClaim,
        };
        let (_scratch, store, _runtime, subscription, epoch) = fixture();
        let binding = &subscription.binding;
        let target = InboxTarget::Head(binding.agent_id.clone());
        let error = json!({"provider_code":"account_limit_exhausted", "retry_after_secs":2});
        let mut notice = Notice::new(
            key(&binding.native_session, "interrupted"),
            Content::text(continuation_text("account_limit_exhausted", false)),
            Attention::Wake,
        );
        notice.deliver_after_ms = Some(2100);
        let id = store
            .inbox_insert(
                &InboxContext::core(FAMILY, Attention::Wake)
                    .with_source(json!({"run_id":"different"}), false),
                &target,
                &notice,
                &[],
                10,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap();
        let mut reading = store.runner_head_observation(&binding.agent_id).unwrap();
        for now in [100, 200] {
            subscription
                .account_wait_ended(&mut reading, "interrupted", "error", Some(&error), now)
                .unwrap();
        }
        let evidence = store
            .inbox_account_continuations(&binding.agent_id)
            .unwrap();
        assert!(evidence.reservation().is_some());
        assert!(evidence.reservation_receipt_exists());
        assert_eq!(evidence.pending_claimable(), None);

        let peer = store
            .inbox_insert(
                &InboxContext::core("peer_message", Attention::Wake),
                &target,
                &Notice::new("peer", Content::text("Ordinary peer"), Attention::Wake),
                &[],
                2101,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap();
        let request = InboxClaim {
            target,
            candidate_ids: vec![id.clone(), peer.clone()],
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: epoch,
            observation: ActivityObservation {
                boot_id: "fixture".into(),
                sequence: 1,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: 100_000,
        };
        assert!(store.inbox_claim_would_select(&request).unwrap());
        subscription
            .consume(
                serde_json::from_value(json!({
                    "kind":"control", "cursor":{"position":1},
                    "event":{"type":"run_started", "run_id":"newer"},
                }))
                .unwrap(),
            )
            .await
            .unwrap();
        let mut reading = store.runner_head_observation(&binding.agent_id).unwrap();
        assert_eq!(reading.latest_started_run.as_deref(), Some("newer"));
        assert!(reading.account_wait_continuation.is_none());
        subscription
            .account_wait_ended(&mut reading, "interrupted", "error", Some(&error), 10_000)
            .unwrap();
        assert!(
            reading.account_wait_continuation.is_none(),
            "a late end must not restore the reservation"
        );
        let ClaimReply::Claimed(claimed) = store.inbox_claim(&request).unwrap() else {
            panic!("the peer must remain deliverable")
        };
        assert_eq!(claimed.items.len(), 1);
        assert_eq!(claimed.items[0].item_id, peer);
        let inert = store.inbox_get(&id).unwrap().unwrap();
        assert_eq!(inert.state, ItemState::Pending);
        assert_eq!(inert.source["run_id"], "different");
    }

    fn overloaded() -> Value {
        json!({"class":"transient", "provider_code":"provider_error", "status":529})
    }

    fn continuation_of(
        store: &AlfonsoCoreStore,
        subscription: &RunnerHeadSubscription,
        run: &str,
    ) -> Option<prefrontal_core_store::inbox::InboxItem> {
        store
            .inbox_core_item_by_key(FAMILY, &key(&subscription.binding.native_session, run))
            .unwrap()
    }

    #[tokio::test]
    async fn an_outage_is_tried_again_ever_slower_for_twelve_waking_hours() {
        const MINUTE: i64 = 60_000;
        let (scratch, store, runtime, subscription, _epoch) = fixture();
        store.enable_inbox_account_gate();
        let target = InboxTarget::Head(subscription.binding.agent_id.clone());
        let database = rusqlite::Connection::open(scratch.path().join("core.sqlite")).unwrap();
        let mut reading = store
            .runner_head_observation(&subscription.binding.agent_id)
            .unwrap();
        let mut now = MINUTE;
        let mut delays = Vec::new();
        for turn in 0.. {
            runtime.work.awake.note_pass(&store, now);
            let run = format!("run-{turn}");
            subscription
                .retire_account_wait(&mut reading, &run)
                .unwrap();
            for _ in 0..2 {
                subscription
                    .account_wait_ended(&mut reading, &run, "error", Some(&overloaded()), now)
                    .unwrap();
            }
            let Some(item) = continuation_of(&store, &subscription, &run) else {
                break;
            };
            let due = item.notice.deliver_after_ms.unwrap() as i64;
            delays.push((due - now) / MINUTE);
            assert!(
                store.inbox_account_wait(&target).unwrap().is_none(),
                "an outage holds no other message back"
            );
            // The continuation starts the next turn.
            database
                .execute(
                    "UPDATE inbox_item SET state='landed',terminal_at_ms=?1 WHERE state='pending'",
                    [due],
                )
                .unwrap();
            while now < due {
                now += MINUTE;
                runtime.work.awake.note_pass(&store, now);
            }
            if turn == 3 {
                // A night with the lid closed doesn't count.
                now += 9 * 60 * MINUTE;
            }
        }
        let mut expected = vec![5, 15, 30];
        expected.extend([60; 12]);
        assert_eq!(delays, expected);
    }

    #[tokio::test]
    async fn an_outage_series_ends_with_another_start_or_any_other_end() {
        let (_scratch, store, _runtime, subscription, _epoch) = fixture();
        let mut reading = store
            .runner_head_observation(&subscription.binding.agent_id)
            .unwrap();
        let fail = |reading: &mut RunnerHeadObservation, run: &str| {
            subscription
                .account_wait_ended(reading, run, "error", Some(&overloaded()), 100)
                .unwrap();
            continuation_of(&store, &subscription, run)
        };
        let first = fail(&mut reading, "first").unwrap();
        // The person writes while the try is still due.
        subscription
            .retire_account_wait(&mut reading, "theirs")
            .unwrap();
        assert_eq!(
            store.inbox_get(&first.item_id).unwrap().unwrap().state,
            cortexkit_role_agent_inbox::read::ItemState::Retired
        );
        let second = fail(&mut reading, "theirs").unwrap();
        assert_eq!(second.notice.deliver_after_ms, Some(100 + 5 * 60_000));
        for (state, error) in [
            ("completed", None),
            ("cancelled", None),
            (
                "error",
                Some(json!({"class":"permanent", "provider_code":"provider_error"})),
            ),
        ] {
            assert!(reading.outage.is_some());
            subscription
                .account_wait_ended(&mut reading, state, state, error.as_ref(), 200)
                .unwrap();
            assert_eq!(reading.outage, None, "{state}");
            assert!(continuation_of(&store, &subscription, state).is_none());
            fail(&mut reading, &format!("after-{state}")).unwrap();
        }
    }

    #[tokio::test]
    async fn an_outage_that_ended_a_turn_long_ago_wakes_nobody() {
        let (_scratch, store, _runtime, subscription, _epoch) = fixture();
        let mut reading = store
            .runner_head_observation(&subscription.binding.agent_id)
            .unwrap();
        reading.turn_end = Some(prefrontal_core_store::runner_head::RunnerHeadTurnEnd {
            run_id: "old".into(),
            completed_from_head: false,
            position: None,
        });
        reading.last_turn_end_ms = Some(100);
        for (now, wakes) in [(100 + 11 * 60_000, false), (100 + 60_000, true)] {
            subscription
                .account_wait_ended(&mut reading, "old", "error", Some(&overloaded()), now)
                .unwrap();
            assert_eq!(
                continuation_of(&store, &subscription, "old").is_some(),
                wakes
            );
        }
    }
}
