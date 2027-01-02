use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant},
};

use prefrontal_core_store::work_list::{line_excerpt, Entry, Page, PAGE_SIZE};
use prefrontal_core_store::BoardReviewExecution;
#[cfg(any(test, feature = "test-support"))]
use prefrontal_core_store::UnsettledWorkExecution;
#[cfg(any(test, feature = "test-support"))]
use serde_json::{json, Value};

use super::state_token::is_unsuccessful_stored_state;
use super::work_list_git::{DeliveryProbe, ProbedDeliveryFacts};
use crate::worktree::{TaskWorktree, WorktreeDeliveryFacts};

/// Inspect only the delivered entries already selected by the store. Git state
/// can change after delivery, so the stored branch and base commit cannot say
/// whether the worker's branch has since been merged; only a git check can.
pub fn populate_page_delivery_facts(page: &mut Page) {
    // At most eight Git processes run at once per page. Even when all 50 rows
    // need Git, their one-second budgets fit in seven rounds, plus child cleanup.
    const PARALLEL_PROBES: usize = 8;
    let mut jobs = Vec::new();
    for entry in page.entries.iter_mut().take(PAGE_SIZE) {
        if !matches!(
            entry.status.as_str(),
            "delivered" | "follow_up_not_delivered"
        ) {
            continue;
        }
        if let Some(input) = entry.git.take() {
            jobs.push((entry, input));
        } else {
            apply_delivery_facts(entry, false, Ok(None));
        }
    }
    let workers = jobs.len().min(PARALLEL_PROBES);
    if workers == 0 {
        return;
    }
    let jobs = Mutex::new(jobs.into_iter());
    let probe = DeliveryProbe::default();
    let run = || loop {
        let Some((entry, input)) = jobs.lock().unwrap().next() else {
            break;
        };
        let launch_base = input.launch_base.clone();
        let worktree = TaskWorktree {
            repo_root: input.repo_root,
            path: input.path,
            branch: input.branch,
            base_sha: input.base_sha,
            hydrated_paths: Vec::new(),
            hydration_errors: Vec::new(),
            launch_hydration_omissions: Vec::new(),
            hydration_pending: false,
            pending_create: false,
            project_id_hint: None,
            execution_binding: None,
            uncommitted_parent_entries: Vec::new(),
            build_output_removed: None,
            checkout_sha: None,
            git_admin_id: input.git_admin_id,
        };
        // Waiting for a worker doesn't count against the branch's deadline.
        let facts = probe.facts(
            &worktree,
            entry.execution_id.as_deref().unwrap_or(&worktree.branch),
            launch_base.as_deref(),
            Instant::now() + Duration::from_secs(1),
        );
        apply_delivery_facts(entry, true, facts);
    };
    std::thread::scope(|scope| {
        for _ in 1..workers {
            scope.spawn(run);
        }
        run();
    });
}

fn apply_delivery_facts(
    entry: &mut Entry,
    had_git: bool,
    facts: Result<Option<ProbedDeliveryFacts>, ()>,
) {
    let timed_out = facts.is_err();
    let probed = facts.ok().flatten();
    let facts = probed.as_ref().map(|probed| &probed.facts);
    let delivery = if facts
        .is_some_and(|facts| facts.has_task_commits && !facts.merged && facts.commits_ahead > 0)
    {
        "unmerged"
    } else if facts.is_some_and(|facts| facts.has_task_commits && facts.merged) {
        "merged"
    } else if facts.is_some() || (!entry.has_result && !had_git) {
        "none"
    } else {
        "unknown"
    };
    entry.delivery = Some(delivery.to_owned());
    entry.kind = Some(review_kind(
        entry.review_state.as_deref(),
        entry.has_declaration,
        delivery,
    ));
    entry.ready_to_settle = probed.as_ref().is_some_and(|probed| probed.ready_to_settle);
    entry.launch_base_comparison = probed
        .as_ref()
        .is_some_and(|probed| probed.against_launch_base);
    entry.branch = facts.map(|facts| line_excerpt(&facts.branch, 128));
    entry.integration_ref = facts.map(|facts| line_excerpt(&facts.integration_ref, 128));
    entry.commits_ahead = facts.map(|facts| facts.commits_ahead);
    entry.delivery_detail = (delivery == "unknown").then(|| {
        if timed_out {
            "the branch check takes longer and goes on in the background; list again in a minute, or read the delivery with work show"
        } else {
            "the branch couldn't be read; read the delivery with work show before settling"
        }
        .to_owned()
    });
}

fn review_kind(state: Option<&str>, has_declaration: bool, delivery: &str) -> &'static str {
    match (state, delivery) {
        (Some("cancelled"), _) => "cancelled",
        (Some("error" | "interrupt"), "unmerged") => "failed, with unmerged commits",
        (Some("error" | "interrupt"), "unknown") => "failed, branch state unknown",
        (Some("error" | "interrupt"), _) => "failed, nothing to merge",
        _ if has_declaration => "delivered",
        _ => "finished without a delivery",
    }
}

#[derive(Debug)]
struct WaitingExecutionProjection<T> {
    execution: T,
    delivery: &'static str,
    delivery_rank: u8,
    facts: Option<WorktreeDeliveryFacts>,
    #[cfg(any(test, feature = "test-support"))]
    timed_out: bool,
}

#[cfg(any(test, feature = "test-support"))]
fn declared_delivery(text: Option<&str>) -> Option<Value> {
    let text = text?;
    let open = text.rfind("<alfonso_background_result>")?;
    let start = open + "<alfonso_background_result>".len();
    let close = text[start..].find("</alfonso_background_result>")?;
    serde_json::from_str(text[start..start + close].trim()).ok()
}

/// Build the operator review rows and order actual stranded commits ahead of
/// terminal failures and already-integrated ledger debt. Without this ordering,
/// a long corpse list can hide the one branch whose commits still need attention.
#[cfg(any(test, feature = "test-support"))]
pub struct WaitingPage {
    pub rows: Vec<Value>,
    pub continuation: Option<String>,
}

/// A keyset cursor survives settling earlier rows between pages. It is not an
/// execution generation: it only resumes the ordered terminal-execution query.
#[cfg(any(test, feature = "test-support"))]
pub fn waiting_execution_rows(
    executions: Vec<UnsettledWorkExecution>,
    now: i64,
    after: Option<&str>,
) -> Result<WaitingPage, String> {
    waiting_execution_rows_with_budget(
        executions,
        now,
        after,
        std::time::Duration::from_secs(4),
        usize::MAX,
        true,
    )
}

pub(crate) struct BoardDelivery {
    pub item_id: String,
    pub task_id: String,
    pub delivery: &'static str,
    pub terminal_at: i64,
    pub merged_ref: Option<String>,
}

/// A spent Git budget does not end a flow page early: use cached verdicts and
/// classify uncached rows as unknown, without changing the continuation.
/// `launch_base` names the branch that a task's work is merged into, if it isn't the
/// one that is checked out in the repository.
pub(crate) fn board_delivery_page<'a>(
    executions: Vec<BoardReviewExecution>,
    cursor: Option<(i64, &str)>,
    limit: usize,
    launch_base: impl Fn(&str) -> Option<&'a str>,
) -> (Vec<BoardDelivery>, Option<String>) {
    let (page, continuation) = pick_waiting_page(
        executions,
        cursor,
        Duration::from_secs(4),
        limit,
        false,
        launch_base,
    );
    let rows = page
        .into_iter()
        .map(|row| BoardDelivery {
            item_id: row.execution.work_item_id,
            task_id: row.execution.background_task_id,
            terminal_at: row.execution.terminal_at,
            delivery: row.delivery,
            merged_ref: row
                .facts
                .filter(|_| row.delivery == "merged")
                .map(|facts| facts.integration_ref),
        })
        .collect();
    (rows, continuation)
}

/// Parse a waiting-list continuation, `<terminal_at>:<background_task_id>`.
pub fn parse_waiting_cursor(after: Option<&str>) -> Result<Option<(i64, &str)>, &'static str> {
    after
        .map(|text| {
            let (time, id) = text.split_once(':').ok_or("invalid list continuation")?;
            let time = time
                .parse::<i64>()
                .map_err(|_| "invalid list continuation")?;
            if id.is_empty() {
                return Err("invalid list continuation");
            }
            Ok((time, id))
        })
        .transpose()
}

struct ReviewInput<'a> {
    task: &'a str,
    terminal_at: i64,
    state: &'a str,
    has_result: bool,
    worktree: Option<&'a str>,
}

trait WaitingExecution {
    fn review_input(&self) -> ReviewInput<'_>;
    fn page_candidate(&self, cursor: Option<(i64, &str)>) -> bool;
}

impl WaitingExecution for BoardReviewExecution {
    fn review_input(&self) -> ReviewInput<'_> {
        ReviewInput {
            task: &self.background_task_id,
            terminal_at: self.terminal_at,
            state: &self.task_state,
            has_result: true,
            worktree: self.worktree_json.as_deref(),
        }
    }

    fn page_candidate(&self, cursor: Option<(i64, &str)>) -> bool {
        self.is_page_candidate(cursor)
    }
}

#[cfg(any(test, feature = "test-support"))]
impl WaitingExecution for UnsettledWorkExecution {
    fn review_input(&self) -> ReviewInput<'_> {
        ReviewInput {
            task: &self.background_task_id,
            terminal_at: self.terminal_at,
            state: &self.task_state,
            has_result: self.has_result,
            worktree: self.worktree_json.as_deref(),
        }
    }

    fn page_candidate(&self, cursor: Option<(i64, &str)>) -> bool {
        self.is_page_candidate(cursor)
    }
}

fn pick_waiting_page<'a, T: WaitingExecution>(
    executions: Vec<T>,
    cursor: Option<(i64, &str)>,
    budget: Duration,
    limit: usize,
    cut_at_budget: bool,
    launch_base: impl Fn(&str) -> Option<&'a str>,
) -> (Vec<WaitingExecutionProjection<T>>, Option<String>) {
    let mut executions = executions
        .into_iter()
        .filter(|execution| execution.page_candidate(cursor))
        .peekable();
    let deadline = std::time::Instant::now() + budget;
    let probe = DeliveryProbe::default();
    let mut selected = Vec::new();
    let mut cache = HashMap::new();
    let mut last = None;
    while let Some(execution) = executions.next() {
        let input = execution.review_input();
        last = Some(format!("{}:{}", input.terminal_at, input.task));
        let mut timed_out = false;
        let facts = input
            .has_result
            .then_some(input.worktree)
            .flatten()
            .and_then(|raw| serde_json::from_str::<TaskWorktree>(raw).ok())
            .and_then(|worktree| {
                cache
                    .entry(serde_json::to_string(&worktree).unwrap())
                    .or_insert_with(|| {
                        // A spent budget still permits a cache hit, but not a cold probe.
                        let item_deadline = deadline.min(Instant::now() + Duration::from_secs(1));
                        probe
                            .facts(
                                &worktree,
                                input.task,
                                launch_base(input.task),
                                item_deadline,
                            )
                            .unwrap_or_else(|()| {
                                timed_out = true;
                                None
                            })
                            .map(|probed| probed.facts)
                    })
                    .clone()
            });
        selected.push(project_waiting_execution(execution, facts, timed_out));
        if selected.len() >= limit || (cut_at_budget && std::time::Instant::now() >= deadline) {
            break;
        }
    }
    let continuation = executions.peek().is_some().then_some(last).flatten();
    order_waiting_executions(&mut selected);
    (selected, continuation)
}

fn project_waiting_execution<T: WaitingExecution>(
    execution: T,
    facts: Option<WorktreeDeliveryFacts>,
    _timed_out: bool,
) -> WaitingExecutionProjection<T> {
    let input = execution.review_input();
    let (delivery, delivery_rank) = if facts
        .as_ref()
        .is_some_and(|facts| facts.has_task_commits && !facts.merged && facts.commits_ahead > 0)
    {
        ("unmerged", 0)
    } else if facts
        .as_ref()
        .is_some_and(|facts| facts.has_task_commits && facts.merged)
    {
        ("merged", 2)
    } else {
        (
            if facts.is_some() || !input.has_result {
                "none"
            } else {
                "unknown"
            },
            if is_unsuccessful_stored_state(input.state) {
                1
            } else {
                3
            },
        )
    };
    WaitingExecutionProjection {
        execution,
        delivery,
        delivery_rank,
        facts,
        #[cfg(any(test, feature = "test-support"))]
        timed_out: _timed_out,
    }
}

fn order_waiting_executions<T: WaitingExecution>(projected: &mut [WaitingExecutionProjection<T>]) {
    projected.sort_by(|left, right| {
        let l = left.execution.review_input();
        let r = right.execution.review_input();
        (left.delivery_rank, l.terminal_at, l.task).cmp(&(
            right.delivery_rank,
            r.terminal_at,
            r.task,
        ))
    });
}

#[cfg(any(test, feature = "test-support"))]
fn waiting_execution_rows_with_budget(
    executions: Vec<UnsettledWorkExecution>,
    now: i64,
    after: Option<&str>,
    budget: Duration,
    limit: usize,
    cut_at_budget: bool,
) -> Result<WaitingPage, String> {
    let cursor = parse_waiting_cursor(after)?;
    let (page, continuation) =
        pick_waiting_page(executions, cursor, budget, limit, cut_at_budget, |_| None);
    Ok(WaitingPage {
        rows: render_waiting_page(page, now),
        continuation,
    })
}

#[cfg(test)]
fn waiting_execution_rows_with(
    executions: Vec<UnsettledWorkExecution>,
    now: i64,
    mut probe: impl FnMut(&TaskWorktree) -> Option<WorktreeDeliveryFacts>,
) -> Vec<Value> {
    let mut git_cache: HashMap<String, Option<WorktreeDeliveryFacts>> = HashMap::new();
    let mut projected = executions
        .into_iter()
        .map(|execution| {
            let facts = execution
                .has_result
                .then_some(())
                .and_then(|_| execution.worktree_json.as_ref())
                .and_then(|raw| {
                    git_cache
                        .entry(raw.clone())
                        .or_insert_with(|| {
                            serde_json::from_str::<TaskWorktree>(raw)
                                .ok()
                                .and_then(|worktree| probe(&worktree))
                        })
                        .clone()
                });
            project_waiting_execution(execution, facts, false)
        })
        .collect::<Vec<_>>();
    order_waiting_executions(&mut projected);
    render_waiting_page(projected, now)
}

#[cfg(any(test, feature = "test-support"))]
fn render_waiting_page(
    projected: Vec<WaitingExecutionProjection<UnsettledWorkExecution>>,
    now: i64,
) -> Vec<Value> {
    projected
        .into_iter()
        .map(|row| {
            let facts = row.facts.as_ref();
            let declaration = declared_delivery(row.execution.latest_result_text.as_deref());
            let error_class = is_unsuccessful_stored_state(&row.execution.task_state).then(|| {
                row.execution.terminal_reason.as_deref().filter(|reason| !reason.trim().is_empty())
                    .unwrap_or(&row.execution.task_state)
            });
            let delivery_detail = if row.timed_out {
                Some("Git probe unavailable or budget exhausted; inspect this item's delivery with work show before settling")
            } else {
                (row.delivery == "unknown").then_some("Git facts unavailable; inspect the item's delivery with work show before settling")
            };
            json!({
                "kind": "delivered",
                "followUpFailure": row.execution.follow_up_failure,
                "workItemId": row.execution.work_item_id,
                "backgroundTaskId": row.execution.background_task_id,
                // The reader resolves this from the live dispatch intent, the same
                // authority settlement fences against. It used to be a literal 1,
                // which is right only for a first dispatch: a relaunched item's
                // review row advertised a fence its own settlement would refuse.
                // Absent means ordinary non-dispatch work, which has
                // no ordinal to fence on.
                "execution_generation": row.execution.settlement_generation,
                "cursor": row
                    .execution
                    .settlement_generation
                    .map(|generation| format!("{}:g{generation}", row.execution.work_item_id)),
                "predicate": "finalized_at IS NULL",
                "nextInvocation": "work.settle(...)",
                "terminalAt": row.execution.terminal_at,
                "ageMs": now.saturating_sub(row.execution.terminal_at),
                "delivery": row.delivery,
                "deliveryDetail": delivery_detail,
                "readyToSettle": row.delivery == "merged",
                "branch": facts.map(|facts| facts.branch.as_str()),
                "commitsAhead": facts.map(|facts| facts.commits_ahead),
                "integrationRef": facts.map(|facts| facts.integration_ref.as_str()),
                "errorClass": error_class,
                "deliverySha": declaration.as_ref().and_then(|value| value.get("commit_sha")),
                "acceptanceSummary": declaration.as_ref().and_then(|value| value.get("notes")),
                "deliveryRevision": row.execution.declaration_count,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn instrumented_git_path(scratch: &Path) -> std::ffi::OsString {
        #[cfg(windows)]
        return crate::shell_command::test_git_path(
            scratch,
            "printf '%s\\n' \"$*\" >> \"$TMPDIR/calls.log\"",
        );
        #[cfg(unix)]
        {
            let _ = scratch;
            let script = b"#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$TMPDIR/calls.log\"\nexec /usr/bin/git \"$@\"\n";
            let bin = prefrontal_test_support::stable_executable_dir(&[("git", script)]);
            let path = std::env::var_os("PATH").unwrap_or_default();
            std::env::join_paths(std::iter::once(bin).chain(std::env::split_paths(&path))).unwrap()
        }
    }

    #[test]
    fn cached_unchanged_delivery_spawns_no_git_on_second_call() {
        if std::env::var_os("LIST_CACHE_GIT_LOG").is_none() {
            let scratch = prefrontal_test_support::ScratchDir::new("list-cache-log");
            let output = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
                .args(["--exact", "task_lifecycle::work_list::tests::cached_unchanged_delivery_spawns_no_git_on_second_call", "--nocapture"])
                .env("PATH", instrumented_git_path(scratch.path()))
                .env("TMPDIR", scratch.path())
                .env("LIST_CACHE_GIT_LOG", scratch.path().join("calls.log"))
                .output().unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        let scratch = prefrontal_test_support::ScratchDir::new("list-cache-repo");
        let root = scratch.path();
        let git = |args: &[&str]| {
            let output = std::process::Command::new("git")
                .current_dir(root)
                .args(args)
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            String::from_utf8_lossy(&output.stdout).trim().to_string()
        };
        git(&["init", "-q", "-b", "main"]);
        git(&["config", "user.name", "Test"]);
        git(&["config", "user.email", "test@example.test"]);
        git(&["commit", "-q", "--allow-empty", "-m", "base"]);
        let base = git(&["rev-parse", "HEAD"]);
        git(&["checkout", "-q", "-b", "worker"]);
        std::fs::write(root.join("delivery.txt"), "delivered\n").unwrap();
        git(&["add", "delivery.txt"]);
        git(&["commit", "-q", "-m", "delivery"]);
        git(&["checkout", "-q", "main"]);
        let mut row = execution("wi_cached", "bg_cached", "completed", 100, 10, "worker");
        let mut worktree: TaskWorktree =
            serde_json::from_str(row.worktree_json.as_deref().unwrap()).unwrap();
        worktree.repo_root = root.to_string_lossy().into_owned();
        worktree.path = root.join("reclaimed").to_string_lossy().into_owned();
        worktree.base_sha = base;
        row.worktree_json = Some(serde_json::to_string(&worktree).unwrap());
        let log = std::env::var("LIST_CACHE_GIT_LOG").unwrap();
        let read = || {
            // On a slow computer the comparison finishes in the background, for a later read.
            const MAX_READS: usize = 100;
            std::fs::write(&log, "").unwrap();
            for _ in 0..MAX_READS {
                let mut page = waiting_execution_rows(vec![row.clone()], 1_000, None).unwrap();
                assert!(page.continuation.is_none());
                let facts = page.rows.remove(0);
                if facts["delivery"] != "unknown" {
                    return (
                        facts,
                        std::fs::read_to_string(&log).unwrap().lines().count(),
                    );
                }
                std::thread::sleep(std::time::Duration::from_millis(200));
            }
            panic!("delivery remained unknown after {MAX_READS} reads");
        };
        let (first, spawns) = read();
        assert!(spawns > 0, "cold control must execute real Git");
        assert_eq!(first["delivery"], "unmerged");
        assert_eq!(first["commitsAhead"], 1);
        let (second, spawns) = read();
        assert_eq!(
            spawns, 0,
            "cached unchanged delivery must spawn no Git on the second call"
        );
        assert_eq!(second["delivery"], "unmerged");
        git(&["merge", "-q", "--ff-only", "worker"]);
        git(&["pack-refs", "--all", "--prune"]);
        let (merged, spawns) = read();
        assert!(
            spawns > 0,
            "moving main invalidates the cache, including packed refs"
        );
        assert_eq!(merged["delivery"], "merged");
        assert_eq!(merged["readyToSettle"], true);
        assert_eq!(merged["commitsAhead"], 0);
        assert_eq!(read().1, 0);
        git(&["checkout", "-q", "worker"]);
        std::fs::write(root.join("delivery.txt"), "revised delivery\n").unwrap();
        git(&["commit", "-qam", "revision"]);
        git(&["checkout", "-q", "main"]);
        let (revised, spawns) = read();
        assert!(
            spawns > 0,
            "moving the execution branch invalidates the cache"
        );
        assert_eq!(revised["delivery"], "unmerged");
        assert_eq!(revised["commitsAhead"], 1);
    }

    #[test]
    fn list_cursor_resumes_after_settled_rows_and_never_probes_them() {
        let mut settled = execution("wi_settled", "bg_settled", "completed", 100, 10, "stranded");
        settled.finalized_at = Some(200);
        let after = "100:bg_settled";
        let mut next = execution("wi_next", "bg_next", "completed", 200, 20, "none");
        next.worktree_json = None;
        let page = waiting_execution_rows(vec![settled, next.clone()], 1_000, Some(after)).unwrap();
        assert_eq!(page.rows.len(), 1);
        assert_eq!(page.rows[0]["backgroundTaskId"], "bg_next");
        let without_settled = waiting_execution_rows(vec![next], 1_000, Some(after)).unwrap();
        assert_eq!(page.rows, without_settled.rows);
        assert!(waiting_execution_rows(Vec::new(), 1_000, Some("invalid")).is_err());
    }

    #[test]
    fn exhausted_list_budget_returns_a_continuation_without_losing_rows() {
        let rows = (0..3)
            .map(|n| {
                let mut row = execution(
                    &format!("wi_{n}"),
                    &format!("bg_{n}"),
                    "completed",
                    100,
                    10,
                    "none",
                );
                row.worktree_json = None;
                row
            })
            .collect::<Vec<_>>();
        let first = waiting_execution_rows_with_budget(
            rows.clone(),
            1_000,
            None,
            std::time::Duration::ZERO,
            usize::MAX,
            true,
        )
        .unwrap();
        assert_eq!(first.rows.len(), 1);
        assert_eq!(first.continuation.as_deref(), Some("100:bg_0"));
        let rest = waiting_execution_rows(rows, 1_000, first.continuation.as_deref()).unwrap();
        assert_eq!(
            rest.rows
                .iter()
                .map(|row| row["backgroundTaskId"].as_str().unwrap())
                .collect::<Vec<_>>(),
            vec!["bg_1", "bg_2"]
        );
        assert!(rest.continuation.is_none());
    }

    #[test]
    fn limited_list_keeps_listing_past_an_exhausted_git_budget() {
        let rows = (0..3)
            .map(|n| {
                execution(
                    &format!("wi_{n}"),
                    &format!("bg_{n}"),
                    "completed",
                    100,
                    10,
                    "stranded",
                )
            })
            .collect::<Vec<_>>();
        let page = waiting_execution_rows_with_budget(
            rows,
            1_000,
            None,
            std::time::Duration::ZERO,
            2,
            false,
        )
        .unwrap();
        // The limit, not the spent budget, ends the page; unprobed rows read as unknown.
        assert_eq!(
            page.rows
                .iter()
                .map(|row| row["backgroundTaskId"].as_str().unwrap())
                .collect::<Vec<_>>(),
            vec!["bg_0", "bg_1"]
        );
        assert!(page.rows.iter().all(|row| row["delivery"] == "unknown"));
        assert_eq!(page.continuation.as_deref(), Some("100:bg_1"));
    }

    #[test]
    fn one_hundred_undelivered_errors_do_not_spawn_git() {
        if std::env::var_os("WD2_GIT_LOG").is_none() {
            let instrumentation = prefrontal_test_support::scratch_root()
                .join(format!("wd2-git-log-{}", std::process::id()));
            std::fs::create_dir_all(&instrumentation).unwrap();
            let output = std::process::Command::new(
                prefrontal_test_support::current_test_exe().unwrap(),
            )
            .args([
                "task_lifecycle::work_list::tests::one_hundred_undelivered_errors_do_not_spawn_git",
                "--exact",
                "--nocapture",
            ])
            .env("PATH", instrumented_git_path(&instrumentation))
            .env("TMPDIR", &instrumentation)
            .env("WD2_GIT_LOG", instrumentation.join("calls.log"))
            .output()
            .unwrap();
            std::fs::remove_dir_all(instrumentation).unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        let root = prefrontal_test_support::scratch_root()
            .join(format!("wd2-list-cost-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let git = |args: &[&str]| {
            let output = std::process::Command::new("git")
                .current_dir(&root)
                .args(args)
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            String::from_utf8(output.stdout).unwrap().trim().to_string()
        };
        git(&["init", "-q", "-b", "main"]);
        git(&["config", "user.name", "review"]);
        git(&["config", "user.email", "review@example.test"]);
        git(&["commit", "-q", "--allow-empty", "-m", "base"]);
        let base = git(&["rev-parse", "HEAD"]);
        let mut executions = Vec::new();
        for n in 0..100 {
            let branch = format!("worker-{n}");
            git(&["branch", &branch]);
            let mut row = execution(
                &format!("wi_{n}"),
                &format!("bg_{n}"),
                "error",
                100,
                10,
                &branch,
            );
            let mut worktree: TaskWorktree =
                serde_json::from_str(row.worktree_json.as_deref().unwrap()).unwrap();
            worktree.repo_root = root.to_string_lossy().into_owned();
            worktree.path = root
                .join(format!("gone-{n}"))
                .to_string_lossy()
                .into_owned();
            worktree.base_sha = base.clone();
            row.worktree_json = Some(serde_json::to_string(&worktree).unwrap());
            executions.push(row);
        }
        let log = std::env::var("WD2_GIT_LOG").unwrap();
        assert!(
            std::fs::metadata(&log).unwrap().len() > 0,
            "fixture Git must be instrumented"
        );
        std::fs::write(&log, "").unwrap();
        let start = std::time::Instant::now();
        let rows = waiting_execution_rows(executions, 1000, None).unwrap().rows;
        let calls = std::fs::read_to_string(&log).unwrap();
        let refs = calls
            .lines()
            .filter(|line| line.contains("symbolic-ref"))
            .count();
        println!(
            "WD2 list: rows={} git_spawns={} symbolic_ref_spawns={} elapsed_ms={}",
            rows.len(),
            calls.lines().count(),
            refs,
            start.elapsed().as_millis()
        );
        assert_eq!(rows.len(), 100);
        assert_eq!(
            calls.lines().count(),
            0,
            "terminal errors without a delivery declaration must not start Git"
        );
        assert!(rows
            .iter()
            .all(|row| row["delivery"] == "none" && row["errorClass"] == "worker_unresponsive"));
        assert_eq!(
            refs, 0,
            "undelivered errors do not need integration ref resolution"
        );
    }

    fn execution(
        item: &str,
        task: &str,
        state: &str,
        terminal_at: i64,
        created_at: i64,
        branch: &str,
    ) -> UnsettledWorkExecution {
        UnsettledWorkExecution {
            follow_up_failure: None,
            work_item_id: item.into(),
            background_task_id: task.into(),
            task_state: state.into(),
            session_id: None,
            completed_at: Some(terminal_at),
            finalized_at: None,
            terminal_at,
            work_item_created_at: created_at,
            terminal_reason: (state == "error").then(|| "worker_unresponsive".into()),
            worktree_json: Some(
                serde_json::to_string(&TaskWorktree {
                    path: format!("/tmp/{branch}"),
                    branch: branch.into(),
                    base_sha: "base".into(),
                    repo_root: "/tmp/repo".into(),
                    hydrated_paths: Vec::new(),
                    hydration_errors: Vec::new(),
                    launch_hydration_omissions: Vec::new(),
                    hydration_pending: false,
                    pending_create: false,
                    project_id_hint: None,
                    execution_binding: None,
                    uncommitted_parent_entries: Vec::new(),
                    build_output_removed: None,
                    checkout_sha: None,
                    git_admin_id: None,
                })
                .unwrap(),
            ),
            has_result: state == "completed",
            latest_result_text: None,
            declaration_count: i64::from(state == "completed"),
            settlement_generation: Some(1),
        }
    }

    fn facts(worktree: &TaskWorktree) -> Option<WorktreeDeliveryFacts> {
        let (merged, commits_ahead, has_task_commits) = match worktree.branch.as_str() {
            "stranded" => (false, 2, true),
            "integrated" => (true, 0, true),
            _ => (false, 0, false),
        };
        Some(WorktreeDeliveryFacts {
            branch: worktree.branch.clone(),
            integration_ref: "main".into(),
            commits_ahead,
            has_task_commits,
            merged,
        })
    }

    // The fence a review row advertises is the one settlement will check. It used
    // to be a literal 1, so a relaunched item's row named a generation its own
    // settlement would refuse; ordinary non-dispatch work has no ordinal at all
    // and must not be handed a fabricated one.
    #[test]
    fn a_review_row_advertises_the_generation_settlement_will_fence_on() {
        let mut second = execution("wi_relaunched", "bg_second", "completed", 100, 10, "none");
        second.settlement_generation = Some(2);
        let mut ordinary = execution("wi_ordinary", "bg_ordinary", "completed", 90, 10, "none");
        ordinary.settlement_generation = None;

        let rows = waiting_execution_rows_with(vec![second, ordinary], 1_000, facts);

        let relaunched = rows
            .iter()
            .find(|row| row["workItemId"] == "wi_relaunched")
            .expect("relaunched row");
        assert_eq!(
            relaunched["execution_generation"], 2,
            "a second dispatch settles at generation 2"
        );
        assert_eq!(relaunched["cursor"], "wi_relaunched:g2");

        let plain = rows
            .iter()
            .find(|row| row["workItemId"] == "wi_ordinary")
            .expect("ordinary row");
        assert!(
            plain["execution_generation"].is_null() && plain["cursor"].is_null(),
            "non-dispatch work has no ordinal to advertise: {plain}"
        );
    }

    #[test]
    fn unmerged_deliveries_sort_before_errors_and_merged_rows() {
        let rows = waiting_execution_rows_with(
            vec![
                execution("wi_merged", "bg_merged", "completed", 100, 10, "integrated"),
                execution("wi_error", "bg_error", "error", 50, 20, "none"),
                execution(
                    "wi_stranded",
                    "bg_stranded",
                    "completed",
                    200,
                    30,
                    "stranded",
                ),
            ],
            1_000,
            facts,
        );

        let ids = rows
            .iter()
            .map(|row| row["workItemId"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(ids, vec!["wi_stranded", "wi_error", "wi_merged"]);
        assert_eq!(rows[0]["delivery"], "unmerged");
        assert_eq!(rows[0]["commitsAhead"], 2);
    }

    #[test]
    fn review_failed_worker_with_commits_must_expose_unmerged_work() {
        let mut delivered = execution(
            "wi_failed_delivery",
            "bg_failed_delivery",
            "error",
            100,
            10,
            "stranded",
        );
        delivered.has_result = true;
        let rows = waiting_execution_rows_with(vec![delivered], 1_000, facts);
        assert_eq!(
            rows[0]["commitsAhead"], 2,
            "failure state must not suppress git evidence"
        );
        assert_eq!(rows[0]["delivery"], "unmerged");
        assert_eq!(rows[0]["errorClass"], "worker_unresponsive");
    }

    #[test]
    fn waiting_delivery_age_uses_execution_terminal_time() {
        let rows = waiting_execution_rows_with(
            vec![execution(
                "wi_age",
                "bg_age",
                "completed",
                900,
                100,
                "integrated",
            )],
            1_000,
            facts,
        );

        assert_eq!(rows[0]["terminalAt"], 900);
        assert_eq!(rows[0]["ageMs"], 100);
    }
}

#[cfg(test)]
mod launch_base_tests {
    use super::*;
    use prefrontal_core_store::work_list::Query;
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore};
    use prefrontal_test_support::ScratchDir;
    use rusqlite::params;
    use serde_json::{json, Value};
    use std::path::Path;

    struct ItemSpec<'a> {
        item: &'a str,
        branch: &'a str,
        base_sha: &'a str,
        base_name: Option<&'a str>,
    }

    fn git_with(bin: &str, repo: &Path, args: &[&str]) -> String {
        let output = std::process::Command::new(bin)
            .current_dir(repo)
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "git {args:?}: {output:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }

    fn commit_file(bin: &str, repo: &Path, name: &str, contents: &str, message: &str) {
        std::fs::write(repo.join(name), contents).unwrap();
        git_with(bin, repo, &["add", name]);
        git_with(bin, repo, &["commit", "-qm", message]);
    }

    fn store_for(root: &Path) -> AlfonsoCoreStore {
        open_migrated_for_tests(&dev_descriptor(
            "work-list-base-branch",
            root.join("store.db").to_string_lossy(),
        ))
        .unwrap()
    }

    fn fill_store(store: &AlfonsoCoreStore, directory: &str, repo: &Path, specs: &[ItemSpec<'_>]) {
        let dir_key = prefrontal_core::directory_key(directory).to_string();
        store
            .with_board_write_for_test(|conn| {
                for (n, spec) in specs.iter().enumerate() {
                    let task = format!("bg_{}", spec.item);
                    let link = format!("wex_{n}");
                    let worktree_json = json!({
                        "path": repo.join("reclaimed").join(spec.branch).to_string_lossy(),
                        "repoRoot": repo.to_string_lossy(),
                        "branch": spec.branch,
                        "baseSha": spec.base_sha,
                    })
                    .to_string();
                    let run_defaults = spec
                        .base_name
                        .map(|base| json!({"base": base}).to_string());
                    let created = 10 + n as i64;
                    conn.execute(
                        "INSERT INTO work_items (id,type,title,status,origin_directory,created_at,updated_at,run_defaults_json)
                         VALUES (?1,'task',?1,'in_progress',?2,?3,?3,?4)",
                        params![spec.item, &dir_key, created, &run_defaults],
                    )?;
                    conn.execute(
                        "INSERT INTO manager_task (background_task_id,parent_session_id,session_id,parent_directory,
                           task_state,status_snapshot,worktree_json,started_at,completed_at,time_created,time_updated)
                         VALUES (?1,'owner',?1,?2,'completed','completed',?3,?4,?5,?4,?5)",
                        params![task, &dir_key, worktree_json, created, created + 90],
                    )?;
                    conn.execute(
                        "INSERT INTO work_item_executions (id,work_item_id,background_task_id,created_at,origin_directory)
                         VALUES (?1,?2,?3,?4,?5)",
                        params![link, spec.item, task, created, &dir_key],
                    )?;
                    conn.execute(
                        "INSERT INTO manager_task_result (background_task_id,declaration_ordinal,result_text,snapshotted_at,source_session_id)
                         VALUES (?1,1,?2,?3,'worker')",
                        params![
                            task,
                            "<alfonso_background_result>{\"status\":\"completed\"}</alfonso_background_result>",
                            created + 90
                        ],
                    )?;
                }
                Ok(())
            })
            .unwrap();
    }

    fn read_list(store: &AlfonsoCoreStore, directory: &str) -> (Vec<Value>, String) {
        let mut page = store
            .work_list_page(
                Query {
                    directory,
                    session: None,
                    campaign: None,
                    waiting: false,
                    blocked: None,
                    updated_since: None,
                },
                None,
            )
            .unwrap();
        assert!(page.continuation.is_none());
        populate_page_delivery_facts(&mut page);
        let mut value = serde_json::to_value(&page).unwrap();
        value["schema_version"] = json!(2);
        let entries = value["entries"].as_array().unwrap().clone();
        let rendered = crate::work_view_render::dispatch(
            crate::work_view_render::OP_RENDER_SCOPED_LIST,
            &json!({"value": value, "now_ms": 1_000_000}),
        )
        .unwrap();
        (
            entries,
            rendered["rendered_text"].as_str().unwrap().to_owned(),
        )
    }

    /// List again until `done` holds. On a slow computer some comparisons are ready only
    /// for a later listing.
    fn read_list_until(
        store: &AlfonsoCoreStore,
        directory: &str,
        done: impl Fn(&[Value]) -> bool,
    ) -> (Vec<Value>, String) {
        let mut listing = read_list(store, directory);
        for _ in 0..100 {
            if done(&listing.0) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(200));
            listing = read_list(store, directory);
        }
        listing
    }

    fn detail_of(rendered: &str, item: &str) -> String {
        let prefix = format!("settle {item} (");
        let line = rendered
            .lines()
            .find(|line| line.starts_with(&prefix))
            .unwrap_or_else(|| panic!("no list line for {item} in:\n{rendered}"));
        let after = line.split_once(" · delivery: ").unwrap().1;
        after.split_once(" · delivered").unwrap().0.to_owned()
    }

    #[test]
    fn list_does_not_promise_settlement_when_a_merged_path_was_reverted() {
        let scratch = ScratchDir::new("work-list-reverted-delivery");
        let root = scratch.path();
        let repo = root.join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        for args in [
            vec!["init", "-q", "-b", "main"],
            vec!["config", "user.name", "Test"],
            vec!["config", "user.email", "test@example.test"],
        ] {
            git_with("git", &repo, &args);
        }
        commit_file("git", &repo, "base.txt", "base\n", "base");
        let base = git_with("git", &repo, &["rev-parse", "HEAD"]);
        for (branch, path) in [("w_kept", "kept.txt"), ("w_reverted", "reverted.txt")] {
            git_with("git", &repo, &["checkout", "-qb", branch]);
            commit_file("git", &repo, path, "delivery\n", "delivery");
            git_with("git", &repo, &["checkout", "-q", "main"]);
            git_with("git", &repo, &["merge", "--ff-only", branch]);
        }
        git_with("git", &repo, &["revert", "--no-edit", "w_reverted"]);
        commit_file(
            "git",
            &repo,
            "kept.txt",
            "delivery\ncontinued work\n",
            "build on the delivery",
        );
        let store = store_for(root);
        let directory = root.to_string_lossy();
        fill_store(
            &store,
            &directory,
            &repo,
            &[
                ItemSpec {
                    item: "wi_kept",
                    branch: "w_kept",
                    base_sha: &base,
                    base_name: None,
                },
                ItemSpec {
                    item: "wi_reverted",
                    branch: "w_reverted",
                    base_sha: &base,
                    base_name: None,
                },
            ],
        );

        let (entries, body) = read_list_until(&store, &directory, |entries| {
            entries.iter().all(|entry| entry["delivery"] == "merged")
        });
        let row = |id| entries.iter().find(|row| row["id"] == id).unwrap();
        assert_eq!(row("wi_reverted")["delivery"], "merged");
        assert_eq!(row("wi_reverted")["readyToSettle"], false);
        assert!(!detail_of(&body, "wi_reverted").contains("ready to settle"));
        assert_eq!(row("wi_kept")["readyToSettle"], true);
    }

    /// The public branch is checked out while workers start on a private one far away from
    /// it: more than Git may print for a comparison lies between the two.
    #[test]
    fn a_far_checked_out_branch_does_not_hide_what_arrived_in_the_launch_branch() {
        let scratch = ScratchDir::new("work-list-far-branch");
        let root = scratch.path();
        let repo = root.join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        git_with("git", &repo, &["init", "-q", "-b", "master"]);
        git_with("git", &repo, &["config", "user.name", "Test"]);
        git_with("git", &repo, &["config", "user.email", "test@example.test"]);
        commit_file("git", &repo, "shared.txt", "base\n", "base");
        let large = |line: &str| format!("{line}\n").repeat(60_000);

        git_with("git", &repo, &["checkout", "-qb", "private"]);
        commit_file("git", &repo, "shared.txt", "private\n", "private");
        commit_file("git", &repo, "far.txt", &large("far away"), "far");
        let base = git_with("git", &repo, &["rev-parse", "HEAD"]);
        git_with("git", &repo, &["checkout", "-qb", "w_small"]);
        commit_file("git", &repo, "small.txt", "small\n", "small");
        git_with("git", &repo, &["checkout", "-qb", "w_large"]);
        commit_file("git", &repo, "large.txt", &large("delivered"), "large");
        git_with("git", &repo, &["checkout", "-q", "private"]);
        git_with("git", &repo, &["merge", "-q", "--ff-only", "w_large"]);
        git_with("git", &repo, &["checkout", "-q", "master"]);
        commit_file("git", &repo, "shared.txt", "public\n", "conflict");

        let store = store_for(root);
        let directory = root.to_string_lossy();
        let spec = |item, branch, base_name| ItemSpec {
            item,
            branch,
            base_sha: &base,
            base_name,
        };
        fill_store(
            &store,
            &directory,
            &repo,
            &[
                spec("wi_small", "w_small", Some("private")),
                spec("wi_large", "w_large", Some("private")),
                spec("wi_small_alone", "w_small", None),
                spec("wi_large_alone", "w_large", None),
            ],
        );
        // On a slow computer the list first shows the answer for the checked-out branch, and in a
        // later read the one for the branch that the worker started from.
        let (entries, body) = read_list_until(&store, &directory, |entries| {
            entries.iter().all(|entry| {
                let waits_for_launch_branch =
                    matches!(entry["id"].as_str(), Some("wi_small" | "wi_large"))
                        && entry["delivery"] != "merged";
                !waits_for_launch_branch
                    && !entry["deliveryDetail"]
                        .to_string()
                        .contains("in the background")
            })
        });
        let delivery = |id| {
            let row = entries.iter().find(|row| row["id"] == id).unwrap();
            row["delivery"].as_str().unwrap().to_owned()
        };
        assert_eq!(delivery("wi_small"), "merged");
        assert_eq!(delivery("wi_large"), "merged");
        assert_eq!(delivery("wi_small_alone"), "unmerged");
        // The delivery itself is too large to compare. The list says so and doesn't
        // promise an answer for the next time.
        assert_eq!(delivery("wi_large_alone"), "unknown");
        assert!(body
            .lines()
            .any(|line| line.contains("wi_large_alone") && line.contains("couldn't be read")));
    }

    #[test]
    fn list_compares_against_local_launch_base_when_unmerged_on_checked_out() {
        let scratch = ScratchDir::new("work-list-base-branch");
        let root = scratch.path();
        let repo = root.join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        git_with("git", &repo, &["init", "-q", "-b", "master"]);
        git_with("git", &repo, &["config", "user.name", "Test"]);
        git_with("git", &repo, &["config", "user.email", "test@example.test"]);
        commit_file("git", &repo, "base.txt", "base\n", "base");

        git_with("git", &repo, &["checkout", "-qb", "after-011"]);
        commit_file("git", &repo, "release.txt", "release\n", "release commit");
        let launch_b = git_with("git", &repo, &["rev-parse", "after-011"]);

        git_with("git", &repo, &["checkout", "-qb", "w_merge", &launch_b]);
        commit_file("git", &repo, "a_merge.txt", "a\n", "merge delivery");
        git_with("git", &repo, &["checkout", "-q", "after-011"]);
        git_with(
            "git",
            &repo,
            &["merge", "-q", "--no-ff", "w_merge", "-m", "merge delivery"],
        );
        let launch_b2 = git_with("git", &repo, &["rev-parse", "after-011"]);

        // Launched from after-011 after w_merge landed in it: its base commit is
        // ahead of master, which the ahead count against master includes.
        git_with("git", &repo, &["checkout", "-qb", "w_open", &launch_b2]);
        commit_file("git", &repo, "o1.txt", "1\n", "open 1");
        commit_file("git", &repo, "o2.txt", "2\n", "open 2");
        commit_file("git", &repo, "o3.txt", "3\n", "open 3");

        git_with("git", &repo, &["checkout", "-qb", "w_pick", &launch_b]);
        commit_file("git", &repo, "b_pick.txt", "pick\n", "picked delivery");
        let tip_pick = git_with("git", &repo, &["rev-parse", "HEAD"]);
        git_with("git", &repo, &["checkout", "-q", "after-011"]);
        git_with("git", &repo, &["cherry-pick", &tip_pick]);

        git_with("git", &repo, &["checkout", "-qb", "w_master", &launch_b]);
        commit_file("git", &repo, "wm.txt", "wm\n", "master delivery");
        git_with("git", &repo, &["checkout", "-q", "master"]);
        git_with(
            "git",
            &repo,
            &[
                "merge",
                "-q",
                "--no-ff",
                "w_master",
                "-m",
                "merge master delivery",
            ],
        );

        for branch in ["w_gone", "w_tag", "w_remote"] {
            git_with("git", &repo, &["checkout", "-qb", branch, &launch_b]);
            commit_file("git", &repo, &format!("{branch}.txt"), branch, branch);
        }
        git_with("git", &repo, &["checkout", "-qb", "w_sha", &launch_b]);
        commit_file("git", &repo, "sha1.txt", "1\n", "sha 1");
        commit_file("git", &repo, "sha2.txt", "2\n", "sha 2");

        git_with("git", &repo, &["tag", "rel-tag", &launch_b]);
        git_with(
            "git",
            &repo,
            &["update-ref", "refs/remotes/origin/after-011", &launch_b],
        );
        git_with("git", &repo, &["branch", "gone-release", &launch_b]);
        git_with("git", &repo, &["checkout", "-q", "master"]);
        git_with("git", &repo, &["pack-refs", "--all", "--prune"]);
        git_with("git", &repo, &["branch", "-D", "gone-release"]);

        let store = store_for(root);
        let dir = root.to_string_lossy().to_string();
        let specs = [
            ItemSpec {
                item: "wi_merge",
                branch: "w_merge",
                base_sha: &launch_b,
                base_name: Some("after-011"),
            },
            ItemSpec {
                item: "wi_pick",
                branch: "w_pick",
                base_sha: &launch_b,
                base_name: Some("after-011"),
            },
            ItemSpec {
                item: "wi_open",
                branch: "w_open",
                base_sha: &launch_b2,
                base_name: Some("after-011"),
            },
            ItemSpec {
                item: "wi_master",
                branch: "w_master",
                base_sha: &launch_b,
                base_name: Some("after-011"),
            },
            ItemSpec {
                item: "wi_gone",
                branch: "w_gone",
                base_sha: &launch_b,
                base_name: Some("gone-release"),
            },
            ItemSpec {
                item: "wi_sha",
                branch: "w_sha",
                base_sha: &launch_b,
                base_name: Some(launch_b.as_str()),
            },
            ItemSpec {
                item: "wi_tag",
                branch: "w_tag",
                base_sha: &launch_b,
                base_name: Some("rel-tag"),
            },
            ItemSpec {
                item: "wi_remote",
                branch: "w_remote",
                base_sha: &launch_b,
                base_name: Some("origin/after-011"),
            },
        ];
        fill_store(&store, &dir, &repo, &specs);
        struct Expected {
            item: &'static str,
            delivery: &'static str,
            ready_to_settle: bool,
            integration_ref: &'static str,
            commits_ahead: u64,
            launch_base_comparison: bool,
            detail: &'static str,
        }
        let expected = [
            Expected {
                item: "wi_merge",
                delivery: "merged",
                ready_to_settle: true,
                integration_ref: "after-011",
                commits_ahead: 0,
                launch_base_comparison: true,
                detail: "merged into after-011 · ready to settle with merged_ref \"after-011\"",
            },
            Expected {
                item: "wi_pick",
                delivery: "merged",
                ready_to_settle: true,
                integration_ref: "after-011",
                commits_ahead: 1,
                launch_base_comparison: true,
                detail: "merged into after-011 · ready to settle with merged_ref \"after-011\"",
            },
            Expected {
                item: "wi_open",
                delivery: "unmerged",
                ready_to_settle: false,
                integration_ref: "after-011",
                commits_ahead: 3,
                launch_base_comparison: true,
                detail: "unmerged (3 commits ahead of after-011)",
            },
            Expected {
                item: "wi_master",
                delivery: "merged",
                ready_to_settle: true,
                integration_ref: "master",
                commits_ahead: 0,
                launch_base_comparison: false,
                detail: "merged · ready to settle",
            },
            Expected {
                item: "wi_gone",
                delivery: "unmerged",
                ready_to_settle: false,
                integration_ref: "master",
                commits_ahead: 1,
                launch_base_comparison: false,
                detail: "unmerged (1 commits ahead of master)",
            },
            Expected {
                item: "wi_sha",
                delivery: "unmerged",
                ready_to_settle: false,
                integration_ref: "master",
                commits_ahead: 2,
                launch_base_comparison: false,
                detail: "unmerged (2 commits ahead of master)",
            },
            Expected {
                item: "wi_tag",
                delivery: "unmerged",
                ready_to_settle: false,
                integration_ref: "master",
                commits_ahead: 1,
                launch_base_comparison: false,
                detail: "unmerged (1 commits ahead of master)",
            },
            Expected {
                item: "wi_remote",
                delivery: "unmerged",
                ready_to_settle: false,
                integration_ref: "master",
                commits_ahead: 1,
                launch_base_comparison: false,
                detail: "unmerged (1 commits ahead of master)",
            },
        ];
        let (entries, rendered) = read_list_until(&store, &dir, |entries| {
            expected.iter().all(|want| {
                entries.iter().any(|entry| {
                    entry["id"] == want.item
                        && entry["delivery"] == want.delivery
                        && (!want.launch_base_comparison || entry["launchBaseComparison"] == true)
                })
            })
        });
        assert_eq!(entries.len(), specs.len());
        for want in expected {
            let row = entries
                .iter()
                .find(|entry| entry["id"] == want.item)
                .unwrap_or_else(|| panic!("missing row {}", want.item));
            assert_eq!(row["status"], "delivered", "{}: {row}", want.item);
            assert_eq!(row["delivery"], want.delivery, "{}", want.item);
            assert_eq!(row["readyToSettle"], want.ready_to_settle, "{}", want.item);
            assert_eq!(row["integrationRef"], want.integration_ref, "{}", want.item);
            assert_eq!(row["commitsAhead"], want.commits_ahead, "{}", want.item);
            assert_eq!(
                row.get("launchBaseComparison")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                want.launch_base_comparison,
                "{}",
                want.item
            );
            assert_eq!(
                detail_of(&rendered, want.item),
                want.detail,
                "{}",
                want.item
            );
        }

        // A slice names no base itself; its campaign names the branch for all slices.
        store
            .with_board_write_for_test(|conn| {
                conn.execute_batch(
                    "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_directory,prompt_json,
                       resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,
                       caller_project_id_provisional)
                       VALUES('ct_plan','spec','primary','/repo','{}','{}','dispatch',1,1,'/repo','project_fixture',0);
                     INSERT INTO campaign(campaign_id,phase,created_at,updated_at,integration_ref)
                       VALUES('ct_plan','dispatch',1,1,'after-011');
                     UPDATE work_items SET campaign_id='ct_plan',run_defaults_json=NULL
                       WHERE id='wi_merge';",
                )?;
                // The list finds slices through the folder of their campaign.
                conn.execute(
                    "UPDATE consult SET caller_directory=?1 WHERE consult_id='ct_plan'",
                    [&dir],
                )?;
                Ok(())
            })
            .unwrap();
        let (slices, rendered_slice) = read_list_until(&store, &dir, |entries| {
            entries
                .iter()
                .any(|entry| entry["id"] == "wi_merge" && entry["readyToSettle"] == true)
        });
        let slice = slices
            .iter()
            .find(|entry| entry["id"] == "wi_merge")
            .unwrap();
        assert_eq!(slice["integrationRef"], "after-011");
        assert_eq!(slice["readyToSettle"], true);
        assert_eq!(
            detail_of(&rendered_slice, "wi_merge"),
            "merged into after-011 · ready to settle with merged_ref \"after-011\""
        );

        // Moving the launch base branch invalidates the cached base verdict.
        git_with("git", &repo, &["checkout", "-q", "after-011"]);
        git_with(
            "git",
            &repo,
            &["merge", "-q", "--no-ff", "w_open", "-m", "merge open"],
        );
        git_with("git", &repo, &["checkout", "-q", "master"]);
        let (after_move, rendered_move) = read_list_until(&store, &dir, |entries| {
            entries
                .iter()
                .any(|entry| entry["id"] == "wi_open" && entry["delivery"] == "merged")
        });
        let open_row = after_move
            .iter()
            .find(|entry| entry["id"] == "wi_open")
            .unwrap();
        assert_eq!(open_row["delivery"], "merged");
        assert_eq!(
            detail_of(&rendered_move, "wi_open"),
            "merged into after-011 · ready to settle with merged_ref \"after-011\""
        );
    }

    #[cfg(unix)]
    #[test]
    fn slow_base_comparison_finishes_in_background_for_next_listing() {
        const CHILD: &str = "LIST_BASE_BUDGET_CHILD";
        const FOLDER: &str = "LIST_BASE_BUDGET_FOLDER";
        if std::env::var_os(CHILD).is_none() {
            let scratch = ScratchDir::new("list-base-budget-log");
            let script = b"#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$TMPDIR/git.log\"\nread -r slow_range < \"$TMPDIR/slow-range\"\ncase \"$*\" in\n  *\"rev-list --count $slow_range\"*)\n    /bin/sleep 2\n    test ! -f \"$TMPDIR/fail-second\" || exit 128\n    ;;\nesac\nexec /usr/bin/git \"$@\"\n";
            let bin = prefrontal_test_support::stable_executable_dir(&[("git", script)]);
            let path = std::env::var_os("PATH").unwrap_or_default();
            let path =
                std::env::join_paths(std::iter::once(bin).chain(std::env::split_paths(&path)))
                    .unwrap();
            for mode in ["merge", "fail"] {
                let tmp = scratch.path().join(mode);
                std::fs::create_dir(&tmp).unwrap();
                let output = std::process::Command::new(
                prefrontal_test_support::current_test_exe().unwrap(),
            )
            .args([
                "--exact",
                "task_lifecycle::work_list::launch_base_tests::slow_base_comparison_finishes_in_background_for_next_listing",
                "--nocapture",
            ])
            .env("PATH", &path)
            .env("TMPDIR", &tmp)
            .env(FOLDER, &tmp)
            .env(CHILD, mode)
            .output()
            .unwrap();
                assert!(
                    output.status.success(),
                    "{mode}: {}\n{}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            return;
        }

        let tmp = std::path::PathBuf::from(std::env::var_os(FOLDER).unwrap());
        let repo = tmp.join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        let git = |args: &[&str]| git_with("/usr/bin/git", &repo, args);
        git(&["init", "-q", "-b", "master"]);
        git(&["config", "user.name", "Test"]);
        git(&["config", "user.email", "test@example.test"]);
        commit_file("/usr/bin/git", &repo, "base.txt", "base\n", "base");
        git(&["checkout", "-qb", "after-011"]);
        commit_file("/usr/bin/git", &repo, "release.txt", "release\n", "release");
        let launch_b = git(&["rev-parse", "after-011"]);
        git(&["checkout", "-qb", "w_slow", &launch_b]);
        commit_file("/usr/bin/git", &repo, "slow.txt", "slow\n", "slow delivery");
        let tip_slow = git(&["rev-parse", "HEAD"]);
        git(&["checkout", "-q", "after-011"]);
        git(&["merge", "-q", "--no-ff", "w_slow", "-m", "merge slow"]);
        let base_tip_after_merge = git(&["rev-parse", "after-011"]);
        git(&["checkout", "-q", "master"]);

        // Only the ahead-of-base count is slow; the checked-out branch probe is fast.
        std::fs::write(
            tmp.join("slow-range"),
            format!("{base_tip_after_merge}..{tip_slow}\n"),
        )
        .unwrap();

        let store = store_for(&tmp);
        let dir = tmp.to_string_lossy().to_string();
        fill_store(
            &store,
            &dir,
            &repo,
            &[ItemSpec {
                item: "wi_slow",
                branch: "w_slow",
                base_sha: &launch_b,
                base_name: Some("after-011"),
            }],
        );
        let log = tmp.join("git.log");
        std::fs::write(&log, "").unwrap();
        let fail = std::env::var(CHILD).unwrap() == "fail";
        if fail {
            std::fs::write(tmp.join("fail-second"), "").unwrap();
        }

        let (first, _) = read_list(&store, &dir);
        let assert_first_facts = |row: &Value| {
            assert_eq!(row["delivery"], "unmerged", "{row:?}");
            assert_eq!(row["integrationRef"], "master", "{row:?}");
            assert_eq!(row["branch"], "w_slow", "{row:?}");
            assert_eq!(row["commitsAhead"], 2, "{row:?}");
        };
        assert_first_facts(&first[0]);

        if fail {
            let comparison = format!("rev-list --count {base_tip_after_merge}..{tip_slow}");
            let attempts = || {
                std::fs::read_to_string(&log)
                    .unwrap()
                    .matches(&comparison)
                    .count()
            };
            for _ in 0..30 {
                if attempts() >= 2 {
                    break;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
            assert_eq!(
                attempts(),
                2,
                "the second comparison retries in the background"
            );
            std::thread::sleep(Duration::from_millis(2200));
            let (cached, _) = read_list(&store, &dir);
            assert_first_facts(&cached[0]);
            assert_eq!(
                attempts(),
                2,
                "a failed background comparison must not retry"
            );
            return;
        }

        let mut finished = None;
        for _ in 0..30 {
            std::thread::sleep(Duration::from_millis(200));
            let (rows, text) = read_list(&store, &dir);
            if rows[0]["delivery"] == "merged" {
                finished = Some(text);
                break;
            }
        }
        let rendered = finished.expect("background finish never cached the base comparison");
        assert_eq!(
            detail_of(&rendered, "wi_slow"),
            "merged into after-011 · ready to settle with merged_ref \"after-011\""
        );

        // The next listing after the background finish reads the cache and spawns no Git.
        let log_lines = || std::fs::read_to_string(&log).unwrap().lines().count();
        let before = log_lines();
        let (cached, _) = read_list(&store, &dir);
        assert_eq!(cached[0]["delivery"], "merged", "{cached:?}");
        assert_eq!(
            log_lines(),
            before,
            "cached base comparison must spawn no Git"
        );
    }
}
