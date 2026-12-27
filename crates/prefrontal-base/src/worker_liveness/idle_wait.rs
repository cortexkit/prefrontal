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
/// A paused worker's row can't change, so its record can be of before the pause.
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

mod pass;
pub use pass::{recover_idle_masons, recover_idle_masons_from};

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
