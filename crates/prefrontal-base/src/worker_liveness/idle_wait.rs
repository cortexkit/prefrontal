//! Recovery notifies the owning head about a Mason with no active run for
//! fifteen minutes. Work pause, the Mason's own open ask, and a detached
//! sidekick the Mason launched that is still running before its deadline
//! suppress notices. Once that sidekick finishes, the fifteen-minute clock
//! restarts from its finish. Notification cadence survives restart and never
//! uses manager maintenance writes as evidence of worker activity.

pub const IDLE_LIMIT_MS: i64 = 15 * 60_000;

/// The terminal reason for a Broca worker that reads `running` although its
/// checkout was reclaimed and no run is active: nothing can reach it.
pub const CHECKOUT_RECLAIMED: &str = "checkout_reclaimed";

/// When the idle-Mason pass's current idle episode started, or `None` when the
/// task is not running, carries no `idleWait` record, or a spend limit or a
/// substrate wait for its current run supersedes that record. Both the idle
/// labels and the self-check's idle-mason finding read `idleWait.since` here.
pub fn idle_since(task: &prefrontal_core::manager::ManagerTaskRecord) -> Option<i64> {
    if task.task_state.as_deref() != Some("running") || task.finalized_at.is_some() {
        return None;
    }
    let progress: serde_json::Value = serde_json::from_str(task.progress_json.as_deref()?).ok()?;
    let since = progress["idleWait"]["since"].as_i64()?;
    if crate::task_lifecycle::runner_wait::spend_limit_for_task_from(task, Some(&progress))
        .is_some()
        || (progress.get("substrateWait").is_some()
            && crate::task_lifecycle::work_session_items::substrate_wait_for_task(task).is_some())
    {
        return None;
    }
    Some(since)
}

pub fn display(task: &prefrontal_core::manager::ManagerTaskRecord, now: i64) -> Option<String> {
    let since = idle_since(task)?;
    Some(format!("idle {}m", now.saturating_sub(since) / 60_000))
}

pub fn notice_delay(attempt: u64) -> i64 {
    (30 * 60_000_i64).saturating_mul(1_i64 << attempt.min(3))
}

#[macro_export]
macro_rules! idle_wait_methods {
    () => {
        /// The idle-Mason pass. The recovery loop passes the census it took for
        /// its store snapshot, so a pass lists every live task once; without
        /// one (the snapshot read failed, or a test) the pass takes its own.
        pub async fn recover_idle_masons(self: &Arc<Self>, now: i64, census: Option<&[Arc<ManagerTaskRecord>]>) {
            if let Some(tasks) = census {
                return self.recover_idle_masons_from(now, tasks).await;
            }
            let Ok(tasks) = self.work.non_terminal_tasks_off_runtime("worker_liveness.idle_masons").await else { return; };
            self.recover_idle_masons_from(now, &tasks).await;
        }

        /// The idle-Mason pass over a census the caller already holds.
        pub async fn recover_idle_masons_from(self: &Arc<Self>, now: i64, tasks: &[impl std::borrow::Borrow<ManagerTaskRecord>]) {
            for task in tasks.iter().map(std::borrow::Borrow::borrow) {
                if !matches!(task.substrate.as_deref(), Some("broca" | "thalamus-opencode"))
                    || task.task_state.as_deref() != Some("running") {
                    continue;
                }
                if self.work.worker_is_paused(&task.background_task_id) {
                    // A paused Mason must not keep an idle episode it no longer
                    // has: skipping it here used to bypass recover_idle_mason's
                    // pause branch and leave `idleWait` in place.
                    self.clear_idle_wait(&task.background_task_id, now);
                    continue;
                }
                if self.settle_running_worker_without_checkout(task).await {
                    continue;
                }
                if task.agent.as_deref() != Some("mason") {
                    continue;
                }
                self.recover_idle_mason(task, now).await;
            }
        }

        /// End a Broca worker that reads `running` although its checkout was
        /// reclaimed (the directory is gone and `worktree_reclaimed_at` is set)
        /// and it has no active run. Such a row is left when a run is started
        /// for a reclaimed worker without recreating its checkout: Broca
        /// refuses every send and status read for the missing project root, so
        /// no run can start, `recover_idle_mason` never gets a status to judge,
        /// and the row would stay `running` for good. It ends as an error under
        /// `checkout_reclaimed`, which wakes the owner once through the normal
        /// failure notice; the owner's own prompt recreates the checkout from
        /// the task branch. Returns whether the task was ended.
        async fn settle_running_worker_without_checkout(
            self: &Arc<Self>,
            task: &ManagerTaskRecord,
        ) -> bool {
            let id = &task.background_task_id;
            let reason = crate::worker_liveness::idle_wait::CHECKOUT_RECLAIMED;
            let Some(session) = task.session_id.as_deref().filter(|s| !s.is_empty()) else { return false; };
            // Only a reclaimed checkout can end the worker here, and almost no
            // running worker has one, so this column read comes before the
            // ask read and the whole-run decode below.
            let Ok(Some(reclaimed_at)) = self.store.worktree_reclaimed_at(id) else { return false; };
            if self.store.task_has_held_worker_ask(id).unwrap_or(true) { return false; }
            if parse_llm_runner_run_state(task).active_run_id.is_some() {
                return false;
            }
            let Some(worktree) = parse_worktree(task) else { return false; };
            if std::path::Path::new(&worktree.path).exists() {
                return false;
            }
            let undelivered = self.store
                .inbox_worker_undeliverable_since(id, task.started_at.unwrap_or(task.time_created))
                .unwrap_or(0);
            let mut detail = format!(
                "{reason}: worker {id} was marked running, but its checkout {} was reclaimed at {reclaimed_at} and no longer exists, and it has no active run, so no prompt or message can reach it. Core ended it instead of leaving it running. Its committed work is on branch {} (also kept under {}). Continue it with work(action=\"prompt\", id=\"{id}\", prompt=\"...\"), which recreates the checkout from that branch, or launch a replacement.",
                worktree.path, worktree.branch,
                crate::worktree::confirmed_reclaimed_delivery_ref(&worktree, id).unwrap_or_else(|| "none".into()),
            );
            if undelivered > 0 {
                detail.push_str(&format!(
                    " {undelivered} inbox message(s) addressed to it since it was marked running could not be delivered and were retired as undeliverable."
                ));
            }
            eprintln!("[{PREFRONTAL_MODULE_ID}] worker {id} reads running with a reclaimed checkout and no active run; ending it as {reason}");
            self.work.terminalize_session(self.work_context().ports, session, TaskTransitionEvent::SessionError, reason, Some(detail)).await
        }

        async fn recover_idle_mason(self: &Arc<Self>, task: &ManagerTaskRecord, now: i64) {
            use $crate::llm_runner_consumer::LlmRunnerLineageRunState::{Active, Paused, Unrecognized};
            use $crate::worker_liveness::worker_liveness_service_watch::StallNoticeOutcome;

            let id = &task.background_task_id;
            let Some(session) = task.session_id.as_deref() else { return; };
            if self.work.worker_is_paused(id)
                || self.store.worker_has_open_ask(id, session).unwrap_or(true) {
                self.clear_idle_wait(id, now);
                return;
            }
            // A live wait core already knows about: the mason launched a
            // detached sidekick that is still running or has an answer within its delivery grace.
            // Another mason's research never exempts this one.
            let sidekick_finished = match self.store.awaited_work_idle_wait(id, now) {
                Ok((live, finished)) => {
                    if live {
                        self.clear_idle_wait(id, now);
                        return;
                    }
                    finished
                }
                Err(error) => {
                    eprintln!("[idle-mason] {id}: cannot inspect awaited work: {error}");
                    return;
                }
            };
            let run = parse_llm_runner_run_state(task);
            // A remembered Idle can be for an older run than the one that core
            // knows to be active; only the runner can judge that one.
            let cached = self.cached_broca_status(task, session, now).filter(|status| {
                run.active_run_id.is_none() || status.run_id == run.active_run_id
            });
            let status = match cached {
                Some(status) => Some(status),
                None => match self.work.llm_runner_status_snapshot_for_task_as(self.work_context().ports, task, session, "idle-mason").await {
                    Ok(Some((_, status))) => {
                        self.remember_broca_status(task, &status, now);
                        Some(status)
                    },
                    _ => None,
                },
            };
            // A paused run still exists after its wait deadline; pause handling reports it separately.
            if status.as_ref().is_some_and(|status| status.runner_wait_at(now))
                || matches!(status.as_ref().and_then(|s| s.state), None | Some(Active | Paused | Unrecognized)) {
                self.clear_idle_wait(id, now);
                return;
            }
            let activity = match self.store.task_run_heartbeat(id) {
                Ok(beat) => beat.and_then(|beat| beat.last_active_status_at),
                Err(_) => return,
            };
            // The idle episode starts at the latest clock core records itself: the
            // run's last control event, the last status read that saw a run active,
            // the finish of the Mason's own sidekick, or the task's start. Core stamps
            // each control event with its own clock when the event arrives, and Broca
            // publishes a run's end only after that run's records, its final message
            // included, are durable. So the transcript's final message is no later
            // than `since`, and the transcript need not be read to place the episode.
            // While the Mason stays idle none of these clocks moves, so `since` keys
            // the same episode on every pass and the notice back-off holds. A run end
            // that never reached core as an event is the one case where the final
            // message can be later; the check made before a notice is sent covers it.
            let since = run.last_control_event_at.into_iter()
                .chain(activity)
                .chain(sidekick_finished)
                .chain(task.started_at).max().unwrap_or(task.time_created);
            if now.saturating_sub(since) <= crate::worker_liveness::idle_wait::IDLE_LIMIT_MS {
                self.clear_idle_wait(id, now);
                return;
            }
            let held = match self.store.inbox_worker_held(id) {
                Ok(held) => held,
                Err(error) => {
                    eprintln!("[idle-mason] {id}: cannot inspect held input: {error}");
                    return;
                }
            };
            let held_names = held.iter().map(|item| match item.refusal.as_deref() {
                Some(reason) => format!("{}: {reason}", item.name),
                None => item.name.clone(),
            }).collect::<Vec<_>>().join("; ");
            let previous: Value = task.progress_json.as_deref().and_then(|s| serde_json::from_str(s).ok()).unwrap_or_else(|| json!({}));
            let old = &previous["idleWait"];
            let same_episode = old["since"].as_i64() == Some(since);
            let attempts = if same_episode { old["notices"].as_u64().unwrap_or(0) } else { 0 };
            let next = if same_episode { old["nextNoticeAt"].as_i64().unwrap_or(0) } else { 0 };
            // Check the store's current row before recording or keeping `idleWait`
            // on every pass, not only a pass due for a notice: `task` is a census
            // snapshot, and a run that started or produced new activity since it
            // was taken must not keep the old episode's `idleWait`.
            let Ok(Some(fresh)) = self.store.get_task(id) else { return; };
            let fresh_run = parse_llm_runner_run_state(&fresh);
            if fresh.task_state.as_deref() != Some("running")
                || fresh.finalized_at.is_some()
                || self.work.worker_is_paused(id)
                || crate::task_lifecycle::runner_wait::spend_limit_for_task(&fresh).is_some()
                || $crate::task_lifecycle::work_session_items::substrate_wait_for_run(&fresh, &fresh_run).is_some()
                || fresh_run.active_run_id != run.active_run_id
                || fresh_run.last_control_event_at != run.last_control_event_at
                || self.store.task_run_heartbeat(id).ok().flatten()
                    .and_then(|beat| beat.last_active_status_at).is_some_and(|at| at > since)
                || self.store.worker_has_open_ask(id, session).unwrap_or(true)
                // Its next prompt goes out by itself once an account has room again.
                || matches!(self.work.run_prompt_receipt_at(&fresh, now),
                    $crate::task_lifecycle::work_launch_items::RunPromptLanding::WaitingForAccount { .. }) {
                self.clear_idle_wait(id, now);
                return;
            }
            let mut outcome = StallNoticeOutcome::Failed;
            if now >= next && self.store.task_has_stall_owner(id).unwrap_or(false) {
                // Owned executions get notices from their own monitor; no transcript is needed.
                outcome = StallNoticeOutcome::SuppressedOwned;
            } else if now >= next {
                // A sidekick the mason launched while the status was read restarts
                // the clock; a finish in between does too.
                match self.store.awaited_work_idle_wait(id, now) {
                    Ok((live, finished)) => {
                        if live || finished.unwrap_or(i64::MIN) > since {
                            self.clear_idle_wait(id, now);
                            return;
                        }
                    }
                    Err(error) => {
                        eprintln!("[idle-mason] {id}: cannot recheck awaited work: {error}");
                        return;
                    }
                }
                // Only a notice needs the transcript: its final message gives the
                // notice its last line and a last check that the Mason really has
                // been idle past the limit. The newest page holds that message
                // however long the session is, so the whole history is not read.
                let messages = crate::bus::broca_run_events::read_as("idle-mason", self.work.liveness_final_page(task)).await.unwrap_or_default();
                let final_message = newest_assistant_message(&messages);
                let idle_since = final_message.map_or(since, |m| since.max(m.completed_at.unwrap_or(m.created_at)));
                if now.saturating_sub(idle_since) <= crate::worker_liveness::idle_wait::IDLE_LIMIT_MS {
                    self.clear_idle_wait(id, now);
                    return;
                }
                let item = self.store.work_item_for_execution(id).ok().flatten();
                let refusal = crate::llm_runner_consumer::mason_plan_wake_refusal(task, item.as_deref());
                let item = item.as_deref().unwrap_or("unavailable");
                let last_line = final_message.map(|message| message.parts.iter().filter_map(|part| match part {
                    prefrontal_core::manager::canonical::CanonicalPart::Text { text } => Some(text.as_str()),
                    _ => None,
                }).collect::<Vec<_>>().join("\n")).and_then(|text| text.lines().rev().find(|line| !line.trim().is_empty()).map(str::to_owned));
                let mut body = format!("Mason {id} (item {item}; {}) has had no active run for {} minutes. Last line of its final message: {}",
                    task.description.as_deref().unwrap_or("unnamed"), now.saturating_sub(idle_since) / 60_000,
                    last_line.as_deref().unwrap_or("unavailable"));
                if !held_names.is_empty() { body.push_str(&format!("\nCore is holding undelivered input: {held_names}")); }
                if let Some(reason) = refusal { body.push_str(&format!("\n{reason}")); }
                outcome = self.work.send_worker_stall_notice(self.work_context().ports, task, format!("idle-mason:{id}:{since}:{attempts}"), &body, &[]).await;
            }
            if self.work.worker_is_paused(id) {
                self.clear_idle_wait(id, now);
                return;
            }
            let state = json!({"since":since,"idleMinutes":now.saturating_sub(since)/60_000,
                "held":held_names,"notices":attempts + u64::from(outcome == StallNoticeOutcome::Sent),
                "nextNoticeAt":if outcome != StallNoticeOutcome::Failed { now.saturating_add(crate::worker_liveness::idle_wait::notice_delay(attempts)) } else { next }});
            self.work.edit_running_task_progress(id, now, |progress| {
                // The display computes elapsed minutes from `since`; a minute
                // passing does not change the stored episode or notice schedule.
                if progress.get("idleWait").is_some_and(|current| {
                    ["since", "held", "notices", "nextNoticeAt"].iter().all(|key| current[*key] == state[*key])
                }) {
                    return false;
                }
                progress.insert("idleWait".into(), state.clone());
                true
            });
        }

        fn clear_idle_wait(&self, id: &str, now: i64) {
            self.work.edit_running_task_progress(id, now, |progress| {
                progress.remove("idleWait").is_some()
            });
        }
    };
}
pub use crate::idle_wait_methods;

#[cfg(test)]
mod tests {
    #[test]
    fn idle_mason_display_yields_only_to_the_current_runs_pause() {
        use serde_json::json;
        let mut task = prefrontal_core::manager::ManagerTaskRecord {
            task_state: Some("running".into()),
            progress_json: Some(
                json!({"idleWait":{"since":1_000}, "substrateWait":{
                    "on":"auth_required", "runId":"run-paused", "since":1_000
                }})
                .to_string(),
            ),
            substrate_run_json: Some(json!({"active_run_id":"run-paused"}).to_string()),
            ..Default::default()
        };
        assert_eq!(super::display(&task, 901_001), None);

        task.substrate_run_json = Some(json!({"active_run_id":"run-new"}).to_string());
        assert_eq!(super::display(&task, 901_001).as_deref(), Some("idle 15m"));
    }

    #[test]
    fn idle_mason_all_epic_and_campaign_views_render_idle() {
        use serde_json::json;
        let execution = json!({"id":"bg_idle","idleStatus":"idle 27m","state":"running"});
        let item = json!({"id":"wi_epic","status":"running","title":"Idle epic"});
        let listed = crate::work_view_render::dispatch(
            "work.render_scoped_list",
            &json!({
                "value":{"items":[{"workItem":item,"newestExecution":execution}],
                    "epics":[{"item":item,"newestExecution":execution}]},"now_ms":1_621_000
            }),
        )
        .unwrap();
        assert_eq!(
            listed["rendered_text"]
                .as_str()
                .unwrap()
                .matches("idle 27m")
                .count(),
            2
        );
        let campaign = crate::work_view_render::dispatch("work.render_show", &json!({
            "value":{"campaign":{"id":"ct_idle","epicId":"wi_epic","phase":"working"},
                "rows":[{"id":"wi_epic","status":"running","newestExecution":execution},
                    {"id":"wi_leaf","status":"running","newestExecution":execution}]},"now_ms":1_621_000
        })).unwrap();
        assert_eq!(
            campaign["rendered_text"]
                .as_str()
                .unwrap()
                .matches("idle 27m")
                .count(),
            2
        );
    }

    #[test]
    fn idle_mason_work_show_and_list_render_idle_instead_of_running() {
        use serde_json::json;
        let task = prefrontal_core::manager::ManagerTaskRecord {
            task_state: Some("running".into()),
            progress_json: Some(json!({"idleWait":{"since":1_000}}).to_string()),
            ..Default::default()
        };
        let row = json!({"item":{"id":"wi_idle","title":"Idle specimen","status":"running"},
            "executions":[{"backgroundTaskId":"bg_idle","state":"running","idleStatus":super::display(&task, 901_001)}]});
        let show = crate::work_view_render::dispatch(
            "work.render_show",
            &json!({"value":row,"now_ms":901_001}),
        )
        .unwrap();
        let text = show["rendered_text"].as_str().unwrap();
        assert!(text.lines().next().unwrap().contains("idle 15m"), "{text}");
        let list = crate::work_view_render::dispatch(
            "work.render_scoped_list",
            &json!({"value":{"standaloneLeaves":[row]},"now_ms":901_001}),
        )
        .unwrap();
        assert!(list["rendered_text"].as_str().unwrap().contains("idle 15m"));
    }
}
