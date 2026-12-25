use super::*;

const MINUTE: i64 = 60_000;

fn waiting() -> OwnedExecution {
    OwnedExecution {
        kind: "task".into(),
        execution_id: "wait-fixture".into(),
        work_item_id: Some("wi_wait".into()),
        owner: OWNER.into(),
        terminal: false,
        movement: Movement {
            at_ms: OBSERVED,
            kind: "runner_step".into(),
        },
        runner_state: None,
        runner_ended_at_ms: None,
        runner_cancel_acknowledged: false,
        queued_unadmitted: json!([]),
        queued_at_ms: None,
        tool_in_flight_since_ms: None,
        has_declaration: false,
        accepted_submission_ended_at: None,
        broca_episode_reported: false,
        owner_parked: false,
        held_tool_wait: None,
        open_wait: None,
        question_closed_at: None,
        parked_by_question: false,
        routing_clocks: Default::default(),
        oldest_queued_send: None,
        sidekick_tasks: Vec::new(),
    }
}

fn assert_alert_boundary(execution: &OwnedExecution, deadline: i64, reason: &str) {
    let (_dir, store) = fixture();
    let run = |at| {
        store
            .with_conn(|c| {
                let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
                let count = observe(&tx, execution, None, at)?;
                tx.commit()?;
                Ok(count)
            })
            .unwrap()
    };
    assert_eq!(run(deadline - 1), 0);
    assert!(notices(&store).is_empty());
    assert_eq!(run(deadline + 1), 1);
    let alert = notices(&store).pop().unwrap();
    assert_eq!(alert.source["owned_execution"]["reason"], reason);
    assert_eq!(
        alert.source["owned_execution"]["stalled_since_ms"],
        deadline
    );
    if matches!(
        reason,
        "queued_send_not_admitted" | "tool_call_running_long" | "idle_without_declaration"
    ) {
        let wire = serde_json::to_value(&alert.notice).unwrap();
        let text = wire["content"]["text"].as_str().unwrap();
        let sentence = match reason {
            "queued_send_not_admitted" => "over 5 minutes.",
            "tool_call_running_long" => "over 35 minutes.",
            _ => "has not reported done or blocked for 60 minutes.",
        };
        assert!(text.contains(sentence), "{text}");
    }
}

#[test]
fn an_open_wait_is_the_only_reason_a_stall_can_have() {
    let mut execution = waiting();
    execution.runner_state = Some("completed".into());
    execution.runner_ended_at_ms = Some(OBSERVED);
    execution.queued_unadmitted = json!([{"send_id":"send"}]);
    execution.queued_at_ms = Some(OBSERVED);
    execution.tool_in_flight_since_ms = Some(OBSERVED);
    execution.accepted_submission_ended_at = Some(OBSERVED);
    let other = execution.wait_deadline().unwrap();
    assert_eq!(other.reason, "accepted_submission_pending");
    execution.open_wait = Some(OpenWait {
        call: Some(HeldCallOfWait {
            call_key: "msg_1/call_1".into(),
            tool: "bash".into(),
            awaits_parent: false,
        }),
        reason: Some("consent".into()),
        started_at_ms: OBSERVED,
    });
    assert_alert_boundary(&execution, OBSERVED + 60 * MINUTE, "wait_without_known_end");
}

#[test]
fn queued_send_alerts_five_minutes_after_first_queued() {
    let mut execution = waiting();
    execution.runner_state = Some("idle".into());
    execution.movement.at_ms = OBSERVED - 3 * REPEAT_MS;
    execution.queued_unadmitted = json!([{"send_id":"send"}]);
    execution.queued_at_ms = Some(OBSERVED);
    assert_alert_boundary(
        &execution,
        OBSERVED + 5 * MINUTE,
        "queued_send_not_admitted",
    );
}

#[test]
fn a_message_queued_behind_a_working_run_waits_for_the_turn() {
    // A steer queued during a long turn is admitted when the turn ends. While
    // the run is active, or its state unread, only the run's own rules apply.
    for state in [None, Some("active")] {
        let mut execution = waiting();
        execution.runner_state = state.map(str::to_owned);
        execution.queued_unadmitted = json!([{"send_id":"steer"}]);
        execution.queued_at_ms = Some(OBSERVED);
        assert!(execution.stall(OBSERVED + QUEUED_MS + 1).is_none());
        assert_eq!(
            execution.stall(OBSERVED + QUIET_MS).unwrap().reason,
            "no_movement"
        );
        execution.tool_in_flight_since_ms = Some(OBSERVED);
        assert!(execution.stall(OBSERVED + QUIET_MS).is_none());
        assert_eq!(
            execution.stall(OBSERVED + TOOL_RUNNING_MS).unwrap().reason,
            "tool_call_running_long"
        );
    }
}

#[test]
fn interrupted_error_and_failed_runs_alert_after_five_minutes() {
    for state in ["interrupted", "error", "failed"] {
        let mut execution = waiting();
        execution.runner_state = Some(state.into());
        execution.runner_ended_at_ms = Some(OBSERVED + 1000);
        assert_alert_boundary(
            &execution,
            OBSERVED + 1000 + 5 * MINUTE,
            "runner_ended_without_new_run",
        );
        execution.movement.at_ms = OBSERVED + 1000 + 4 * MINUTE;
        assert_eq!(
            execution
                .stall(OBSERVED + 1000 + 5 * MINUTE + 1)
                .unwrap()
                .reason,
            "runner_ended_without_new_run"
        );
    }
}

#[test]
fn terminal_runner_limits_and_cancellations_use_ended_and_queued_deadlines() {
    for state in [
        "max_steps",
        "budget_exhausted",
        "context_ceiling",
        "cancelled",
        "transform_unavailable",
    ] {
        let mut execution = waiting();
        execution.runner_state = Some(state.into());
        let ended = OBSERVED + 1_000;
        execution.runner_ended_at_ms = Some(ended);
        let end_deadline = ended + ENDED_MS;
        assert_eq!(execution.stall(end_deadline - 1), None, "{state}");
        assert_eq!(
            execution.stall(end_deadline),
            Some(Stall {
                since_ms: end_deadline,
                reason: "runner_ended_without_new_run".into(),
            }),
            "{state}"
        );

        let queued = ended + 2_000;
        execution.queued_unadmitted = json!([{"send_id":"queued"}]);
        execution.queued_at_ms = Some(queued);
        let queue_deadline = queued + QUEUED_MS;
        assert_eq!(execution.stall(queue_deadline - 1), None, "{state}");
        assert_eq!(
            execution.stall(queue_deadline),
            Some(Stall {
                since_ms: queue_deadline,
                reason: "queued_send_not_admitted".into(),
            }),
            "{state}"
        );
    }
}

#[test]
fn active_run_without_tool_alerts_after_fifteen_minutes() {
    let mut execution = waiting();
    execution.runner_state = Some("active".into());
    assert_alert_boundary(&execution, OBSERVED + 15 * MINUTE, "no_movement");
}

#[test]
fn active_tool_alerts_thirty_five_minutes_after_admission() {
    let mut execution = waiting();
    execution.runner_state = Some("active".into());
    execution.tool_in_flight_since_ms = Some(OBSERVED + 1000);
    execution.movement.at_ms = OBSERVED + 1000;
    assert_alert_boundary(
        &execution,
        OBSERVED + 1000 + 35 * MINUTE,
        "tool_call_running_long",
    );
    execution.movement.at_ms = OBSERVED + 34 * MINUTE;
    assert_eq!(
        execution
            .stall(OBSERVED + 1000 + 35 * MINUTE + 1)
            .unwrap()
            .reason,
        "tool_call_running_long"
    );
}

#[test]
fn normal_idle_and_completed_runs_wait_sixty_minutes_for_declaration() {
    for state in ["idle", "completed"] {
        let mut execution = waiting();
        execution.runner_state = Some(state.into());
        execution.runner_ended_at_ms = Some(OBSERVED + 1000);
        assert_alert_boundary(
            &execution,
            OBSERVED + 1000 + 60 * MINUTE,
            "idle_without_declaration",
        );
        execution.movement.at_ms = OBSERVED + 1000 + 59 * MINUTE;
        assert_eq!(
            execution
                .stall(OBSERVED + 1000 + 60 * MINUTE + 1)
                .unwrap()
                .reason,
            "idle_without_declaration"
        );
        execution.has_declaration = true;
        assert_eq!(execution.stall(OBSERVED + 120 * MINUTE), None);
    }
}

#[test]
fn absent_runner_observation_uses_fifteen_minutes() {
    assert_alert_boundary(&waiting(), OBSERVED + 15 * MINUTE, "no_movement");
}

#[test]
fn an_observed_running_tool_is_active_work_even_without_run_status() {
    let mut execution = waiting();
    execution.tool_in_flight_since_ms = Some(OBSERVED);
    assert_alert_boundary(&execution, OBSERVED + 35 * MINUTE, "tool_call_running_long");
}

#[test]
fn queued_send_reason_wins_over_an_already_overdue_idle_run() {
    let mut execution = waiting();
    execution.movement.at_ms = OBSERVED - 3 * IDLE_MS;
    execution.runner_state = Some("idle".into());
    execution.runner_ended_at_ms = Some(OBSERVED - 2 * IDLE_MS);
    execution.queued_unadmitted = json!([{"send_id":"blocked"}]);
    execution.queued_at_ms = Some(OBSERVED);
    assert_alert_boundary(
        &execution,
        OBSERVED + 5 * MINUTE,
        "queued_send_not_admitted",
    );
}

#[test]
fn movement_during_a_blocked_queue_keeps_one_episode_and_one_recovery() {
    let (_dir, store) = fixture();
    let mut execution = waiting();
    execution.runner_state = Some("idle".into());
    execution.queued_unadmitted = json!([{"send_id":"blocked"}]);
    execution.queued_at_ms = Some(OBSERVED);
    let run = |execution: &OwnedExecution, at| {
        store
            .with_conn(|c| {
                let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
                let count = observe(&tx, execution, None, at)?;
                tx.commit()?;
                Ok(count)
            })
            .unwrap()
    };
    let first = OBSERVED + QUEUED_MS + 1;
    assert_eq!(run(&execution, first), 1);
    execution.movement.at_ms = first + 1000;
    assert_eq!(run(&execution, first + 1000), 0);
    assert_eq!(run(&execution, first + REPEAT_MS), 1);
    heard(&store);
    execution.queued_unadmitted = json!([]);
    execution.queued_at_ms = None;
    execution.movement.at_ms = first + REPEAT_MS + 1000;
    execution.runner_state = Some("active".into());
    assert_eq!(run(&execution, execution.movement.at_ms), 1);
    assert_eq!(run(&execution, execution.movement.at_ms + 1), 0);
    let alerts = notices(&store);
    assert_eq!(alerts.len(), 3);
    assert_eq!(alerts[2].source["moving_again"], true);
}

#[test]
fn receipt_and_refusal_retries_preserve_the_first_queue_clock() {
    let (_dir, store) = fixture();
    specimen(&store);
    finish_pending_waits(&store, OBSERVED - 10 * MINUTE);
    store
        .observe_owned_runner(TASK, "normal-run", "idle", None, OBSERVED - 10 * MINUTE)
        .unwrap();
    let clock = crate::InjectedClock::set(OBSERVED);
    store
        .record_owned_send_receipt(TASK, "queued", true)
        .unwrap();
    clock.set_now(OBSERVED + 4 * MINUTE);
    store
        .record_owned_send_receipt(TASK, "queued", true)
        .unwrap();
    store
        .record_owned_send_refusal(
            TASK,
            "queued",
            &json!({"class":"transient","code":"account_selection_refused"}),
        )
        .unwrap();
    let queued=store.with_read(|c|c.query_row("SELECT queued_at_ms FROM owned_execution_pending_send WHERE session_id=?1 AND send_id='queued'",[TASK],|r|r.get::<_,i64>(0))).unwrap();
    assert_eq!(queued, OBSERVED);
    assert!(store
        .owned_task_stall(TASK, OBSERVED + 5 * MINUTE - 1)
        .unwrap()
        .is_none());
    assert_eq!(
        store
            .owned_task_stall(TASK, OBSERVED + 5 * MINUTE + 1)
            .unwrap()
            .unwrap()
            .reason,
        "queued_send_not_admitted"
    );
}

#[test]
fn observed_tool_wait_selects_the_long_tool_lane_and_result_clears_it() {
    let (_dir, store) = fixture();
    specimen(&store);
    store
        .with_conn(|c| {
            c.execute(
                "DELETE FROM owned_execution_pending_send WHERE session_id=?1",
                [TASK],
            )?;
            Ok(())
        })
        .unwrap();
    store
        .record_owned_run_start(TASK, "active-tool-run", TOOL - 1)
        .unwrap();
    store
        .record_owned_tool_wait(TASK, Some("active-tool-run"), Some(TOOL), None)
        .unwrap();
    assert!(store
        .owned_task_stall(TASK, TOOL + 35 * MINUTE - 1)
        .unwrap()
        .is_none());
    assert_eq!(
        store
            .scan_owned_execution_stalls(TOOL + 35 * MINUTE + 1)
            .unwrap(),
        1
    );
    assert_eq!(
        notices(&store)[0].source["owned_execution"]["reason"],
        "tool_call_running_long"
    );
    heard(&store);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE worker_tool_call SET settled_at_ms=?2 WHERE session_id=?1",
                params![TASK, TOOL + 35 * MINUTE + 2],
            )?;
            Ok(())
        })
        .unwrap();
    store
        .record_owned_tool_wait(
            TASK,
            Some("active-tool-run"),
            None,
            Some(TOOL + 35 * MINUTE + 2),
        )
        .unwrap();
    assert_eq!(
        store
            .scan_owned_execution_stalls(TOOL + 35 * MINUTE + 2)
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .scan_owned_execution_stalls(TOOL + 35 * MINUTE + 3)
            .unwrap(),
        0
    );
    assert_eq!(notices(&store)[1].source["moving_again"], true);
}

#[test]
fn core_admission_rows_without_tool_observation_use_quiet_fallback() {
    let (_dir, store) = fixture();
    specimen(&store);
    store
        .with_conn(|c| {
            c.execute(
                "DELETE FROM owned_execution_pending_send WHERE session_id=?1",
                [TASK],
            )?;
            Ok(())
        })
        .unwrap();
    store
        .record_owned_run_start(TASK, "no-tool-telemetry", TOOL - 1)
        .unwrap();
    assert!(store
        .owned_task_stall(TASK, TOOL + 15 * MINUTE - 1)
        .unwrap()
        .is_none());
    assert_eq!(
        store
            .owned_task_stall(TASK, TOOL + 15 * MINUTE + 1)
            .unwrap()
            .unwrap()
            .reason,
        "no_movement"
    );
}

#[test]
fn normal_end_clock_survives_polls_and_a_declaration_ends_idle_waiting() {
    let (_dir, store) = fixture();
    specimen(&store);
    finish_pending_waits(&store, OBSERVED - 1000);
    store
        .observe_owned_runner(
            TASK,
            "completed-run",
            "completed",
            Some(OBSERVED - 1000),
            OBSERVED,
        )
        .unwrap();
    store
        .observe_owned_runner(
            TASK,
            "completed-run",
            "completed",
            Some(OBSERVED - 1000),
            OBSERVED + 45 * MINUTE,
        )
        .unwrap();
    assert!(store
        .owned_task_stall(TASK, OBSERVED + 60 * MINUTE - 1)
        .unwrap()
        .is_none());
    assert_eq!(
        store
            .scan_owned_execution_stalls(OBSERVED + 60 * MINUTE + 1)
            .unwrap(),
        1
    );
    assert_eq!(
        notices(&store)[0].source["owned_execution"]["reason"],
        "idle_without_declaration"
    );
    heard(&store);
    store.with_conn(|c| {
        c.execute("INSERT INTO manager_task_result(background_task_id,declaration_ordinal,result_text,snapshotted_at,source_session_id)
            VALUES(?1,1,'declaration',?2,?1)",params![TASK,OBSERVED+60*MINUTE+2])?;
        Ok(())
    }).unwrap();
    assert_eq!(
        store
            .scan_owned_execution_stalls(OBSERVED + 60 * MINUTE + 2)
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .scan_owned_execution_stalls(OBSERVED + 180 * MINUTE)
            .unwrap(),
        0
    );
}

#[test]
fn bound_sessions_use_observed_tool_facts_when_available() {
    let (_dir, store) = fixture();
    store
        .record_agent_sidekick_request("sk_tool_wait", OWNER, "fixture", None, "brief", CREATED)
        .unwrap();
    store.with_conn(|c| {
        c.execute("INSERT INTO agent_sidekick_task_session(request_id,session_id,task_position,model_json) VALUES('sk_tool_wait','reader',1,'{}')",[])?;
        c.execute("INSERT INTO worker_tool_call(session_id,call_key,tool,request_id,admitted_at_ms) VALUES('reader','call','bash','request',?1)",[OBSERVED])?;
        Ok(())
    }).unwrap();
    store
        .record_owned_run_start("reader", "reader-run", OBSERVED - 1000)
        .unwrap();
    store
        .record_owned_tool_wait("reader", Some("reader-run"), Some(OBSERVED), None)
        .unwrap();
    assert_eq!(
        store
            .scan_owned_execution_stalls(OBSERVED + 35 * MINUTE - 1)
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .scan_owned_execution_stalls(OBSERVED + 35 * MINUTE + 1)
            .unwrap(),
        1
    );
    assert_eq!(
        notices(&store)[0].source["owned_execution"]["reason"],
        "tool_call_running_long"
    );
}

#[test]
fn wait_reason_changes_update_the_view_without_an_extra_notice() {
    let (_dir, store) = fixture();
    let mut execution = waiting();
    let run = |execution: &OwnedExecution, at| {
        store
            .with_conn(|c| {
                let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
                let count = observe(&tx, execution, None, at)?;
                tx.commit()?;
                Ok(count)
            })
            .unwrap()
    };
    let first = OBSERVED + 15 * MINUTE + 1;
    assert_eq!(run(&execution, first), 1);
    // The run ends with a message still unadmitted, so the queue owns the wait.
    execution.runner_state = Some("idle".into());
    execution.queued_unadmitted = json!([{"send_id":"blocked"}]);
    execution.queued_at_ms = Some(OBSERVED);
    assert_eq!(run(&execution, first + 1), 0);
    let stored = store
        .owned_execution_stalls_for_ids(&[execution.execution_id.clone()])
        .unwrap();
    assert_eq!(
        stored[&execution.execution_id].reason,
        "queued_send_not_admitted"
    );
    assert_eq!(notices(&store).len(), 1);
    assert_eq!(run(&execution, first + 60 * MINUTE), 1);
}

#[test]
fn tool_observations_write_only_on_change_and_ignore_previous_runs() {
    let (_dir, store) = fixture();
    store
        .record_owned_run_start("session", "run", OBSERVED)
        .unwrap();
    let before = store.with_conn(|c| Ok(c.total_changes())).unwrap();
    for _ in 0..100 {
        store
            .record_owned_tool_wait("session", Some("run"), Some(OBSERVED), None)
            .unwrap();
    }
    assert_eq!(
        store.with_conn(|c| Ok(c.total_changes())).unwrap(),
        before + 1
    );
    store
        .record_owned_tool_wait("session", Some("run"), None, Some(OBSERVED - 1))
        .unwrap();
    assert_eq!(
        store.with_conn(|c| Ok(c.total_changes())).unwrap(),
        before + 1
    );
    store
        .record_owned_tool_wait("session", Some("run"), None, Some(OBSERVED + 1000))
        .unwrap();
    for _ in 0..100 {
        store
            .record_owned_tool_wait("session", Some("run"), None, Some(OBSERVED + 1000))
            .unwrap();
    }
    assert_eq!(
        store.with_conn(|c| Ok(c.total_changes())).unwrap(),
        before + 3
    );
    store
        .record_owned_run_start("session", "next-run", OBSERVED + 1000)
        .unwrap();
    store
        .record_owned_tool_wait("session", Some("run"), Some(OBSERVED), None)
        .unwrap();
    assert!(store.with_read(|c|c.query_row("SELECT tool_in_flight_since_ms FROM owned_execution_tool_wait WHERE session_id='session'",[],|r|r.get::<_,Option<i64>>(0)).optional()).unwrap().flatten().is_none());
}

#[test]
fn tool_observation_diagnostics_distinguish_writes_clears_and_fences() {
    let (_dir, store) = fixture();
    store
        .record_owned_run_start("session", "run", OBSERVED)
        .unwrap();
    let observe = |run, since, finished| {
        store
            .record_owned_tool_wait_observed("session", Some(run), since, finished, None)
            .unwrap()
    };
    assert_eq!(observe("run", None, None), "unchanged");
    assert_eq!(observe("run", Some(OBSERVED), None), "recorded");
    assert_eq!(observe("run", Some(OBSERVED), None), "unchanged");
    assert_eq!(observe("run", None, Some(OBSERVED - 1)), "stale_result");
    assert_eq!(observe("other-run", None, Some(OBSERVED + 1)), "run_fenced");
    assert_eq!(observe("run", None, Some(OBSERVED + 1)), "recorded");
    assert_eq!(observe("run", None, Some(OBSERVED + 1)), "unchanged");
}
