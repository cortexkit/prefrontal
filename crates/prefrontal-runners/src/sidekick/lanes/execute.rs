//! Session-level execution shared by the lane runners.

use crate::changed_text::{self, Capture, CaptureState, Subject};
use crate::llm_runner_consumer::SpendingWait;

use super::explore as explore_lane;
use super::map as map_lane;
use super::reply_declined::ANSWER_DECLINED;
use super::retry::{Next, RoutePlan};
use super::{
    task_first_message, CoverageEntry, CoverageState, Incomplete, InvalidReviewReply, Lane,
    LaneBackend, RouteFailure, RouteSettlement, RouteUse, SessionSpec, Slot, Task, TaskContext,
    TaskReport, TaskResult,
};

struct RouteInFlight<'a, B: LaneBackend + ?Sized> {
    backend: &'a B,
    route: &'a super::RouteChoice,
    settled: bool,
}

impl<B: LaneBackend + ?Sized> RouteInFlight<'_, B> {
    fn settle(&mut self, outcome: RouteSettlement) {
        self.settled = true;
        self.backend.settle_route(self.route, outcome);
    }

    /// The next attempt asks the same route again under the same routing
    /// decision, so that attempt settles the route, not this one.
    fn hand_over(&mut self) {
        self.settled = true;
    }
}

impl<B: LaneBackend + ?Sized> Drop for RouteInFlight<'_, B> {
    fn drop(&mut self) {
        if !self.settled {
            self.backend.settle_route(
                self.route,
                RouteSettlement::NotReached(super::StageError {
                    detail: None,
                    code: "cancelled".into(),
                    message: "The task was stopped.".into(),
                    transient: None,
                }),
            );
        }
    }
}

/// Reopen on the selected route until its runner is back, without asking
/// routing for another route. Each reopen counts as a new attempt of the slot.
/// The daemon's word that the runner is gone ends the wait with its error. So
/// does an interruption the plan won't wait out (see
/// [`RoutePlan::runner_pause`]); the plan's next route is then its failover pick.
async fn open_when_runner_available<B: LaneBackend + ?Sized>(
    backend: &B,
    plan: &mut RoutePlan,
    mut spec: SessionSpec,
) -> Result<Box<dyn super::LaneSession>, super::StageError> {
    spec.route_exclusions = plan.exclusions_before_route();
    loop {
        let started = tokio::time::Instant::now();
        match backend.open_session(spec.clone()).await {
            Ok(mut session) => {
                session.allow_silent_reroute(!plan.is_backstop_replacement());
                return Ok(session);
            }
            Err(error) if error.runner_interruption() && !plan.is_backstop_replacement() => {
                if !plan
                    .runner_open_pause(&spec.route, &error, started.elapsed())
                    .await
                {
                    return Err(error);
                }
                spec.attempt = plan.count_reopen();
            }
            result => return result,
        }
    }
}

/// Send `message` on `session` once the request's send gate lets it through.
///
/// When the runner refuses the send before starting a run and says it may be
/// tried again (a full concurrency cap, for example), the send never reached a
/// model: the slot asks routing once for another model, and without one waits
/// the time the refusal names and sends the same message again on the same
/// session, as often as it takes while the request lives. A refusal routing
/// gave for a full concurrency cap also shrinks the gate, so the request keeps
/// no more sends in flight than routing admits. Every other outcome returns as
/// it is; a refusal that left a replacement route returns too, and the caller
/// moves to the replacement.
async fn admitted_send<B: LaneBackend + ?Sized>(
    backend: &B,
    plan: &mut RoutePlan,
    route: &super::RouteChoice,
    session: &mut dyn super::LaneSession,
    message: String,
) -> Result<String, super::StageError> {
    let gate = super::gate::current();
    loop {
        let pass = match &gate {
            Some(gate) => Some(gate.admit().await),
            None => None,
        };
        let error = match session.send(message.clone()).await {
            Ok(text) => {
                if let Some(pass) = pass {
                    pass.answered();
                }
                return Ok(text);
            }
            Err(error) => error,
        };
        let Some(transient) = error
            .transient
            .clone()
            .filter(|t| t.admission_refused && t.same_route)
        else {
            return Err(error);
        };
        let reason = admission_refusal_reason(&error);
        match pass {
            Some(pass) if reason == crate::routing_wait::CONCURRENCY_FULL => {
                pass.refused_for_capacity()
            }
            pass => drop(pass),
        }
        if SpendingWait::from_code(&error.code).is_none()
            && plan.admission_switch(backend, route, &error).await
        {
            return Err(error);
        }
        let pause = plan.admission_pause(&transient);
        let retry_at_ms = crate::routing_wait::now_ms()
            .saturating_add(i64::try_from(pause.as_millis()).unwrap_or(i64::MAX));
        session.note_admission_wait(retry_at_ms, reason);
        tracing::info!(
            request_id = backend.request_id(),
            task = plan.slot.task,
            lane = plan.slot.lane.as_str(),
            group = ?plan.slot.group,
            route = route.model.route_key(),
            reason,
            wait_ms = pause.as_millis() as u64,
            "sidekick send refused at admission; waiting to send again on the same session",
        );
        tokio::time::sleep(pause).await;
    }
}

/// Routing's reason for an admission refusal (`concurrency_full` for a full
/// run cap), read from the runner's error detail, or the refusal's code when
/// the detail names none. The runner nests routing's detail one level deeper
/// when it reports the refusal on an ordered send's run status.
fn admission_refusal_reason(error: &super::StageError) -> &str {
    error
        .detail
        .as_ref()
        .and_then(|detail| {
            [
                &detail["routing_detail"]["reason"],
                &detail["detail"]["routing_detail"]["reason"],
            ]
            .into_iter()
            .find_map(serde_json::Value::as_str)
        })
        .unwrap_or(&error.code)
}

/// Route a task session or a review group independently. A failed sibling
/// never spends this slot's route attempts.
pub async fn run_session<B: LaneBackend + ?Sized>(
    backend: &B,
    context: &TaskContext,
    group: Option<usize>,
    message: String,
    report: &mut TaskReport,
) -> Result<String, super::StageError> {
    let slot = Slot {
        task: context.position,
        lane: context.task.lane(),
        group,
    };
    run_session_with_plan(backend, context, message, report, &mut RoutePlan::new(slot)).await
}

async fn run_session_with_plan<B: LaneBackend + ?Sized>(
    backend: &B,
    context: &TaskContext,
    message: String,
    report: &mut TaskReport,
    plan: &mut RoutePlan,
) -> Result<String, super::StageError> {
    let slot = plan.slot;
    loop {
        let (route, attempt) = match plan.next(backend).await {
            Next::Run { route, attempt } => (route, attempt),
            Next::Exhausted => break,
        };
        let mut in_flight = RouteInFlight {
            backend,
            route: &route,
            settled: false,
        };
        let key = route.model.route_key();
        report.note_route(RouteUse {
            slot,
            route: key.clone(),
        });
        let opened = open_when_runner_available(
            backend,
            plan,
            SessionSpec {
                slot,
                attempt,
                route: route.clone(),
                route_exclusions: Vec::new(),
                binding: context.binding.clone(),
            },
        )
        .await;
        let result = match opened {
            Ok(mut session) => {
                report.sessions_opened += 1;
                let mut reply =
                    admitted_send(backend, plan, &route, &mut *session, message.clone())
                        .await
                        .and_then(|text| super::reply_cut::check(slot.lane, text));
                if slot.lane == Lane::Review {
                    if let Ok(text) = &reply {
                        if !super::review::CONTRACT.reply_parses(text) {
                            reply = admitted_send(backend, plan, &route, &mut *session, "The reply was not a valid review object. Return one JSON object with a required flags array and optional notes array, no other members or code fences.".into()).await
                                .and_then(|text| super::reply_cut::check(slot.lane, text));
                            if let Ok(text) = &reply {
                                if !super::review::CONTRACT.reply_parses(text) {
                                    plan.last_invalid_review = Some(InvalidReviewReply {
                                        model: key.clone(),
                                        opening: review_reply_opening(text),
                                    });
                                    reply = Err(invalid_review_error());
                                }
                            }
                        }
                    }
                }
                match reply {
                    Ok(text) => {
                        in_flight.settle(RouteSettlement::Answered);
                        return Ok(text);
                    }
                    Err(error) => {
                        record_failure(report, slot, key, &error);
                        model_failed(plan, &mut in_flight, &route, &mut *session, error).await?;
                        continue;
                    }
                }
            }
            Err(error) => {
                // A runner interruption here is one the slot doesn't wait out; the
                // loop's next route is the failover pick, or the slot stops.
                if plan.is_backstop_replacement()
                    || error.catalog_role_refusal().is_some()
                    || matches!(
                        error.code.as_str(),
                        "runner_gone" | "lane_plan_unavailable" | "runner_capability_missing"
                    )
                {
                    in_flight.settle(RouteSettlement::NotReached(error.clone()));
                    record_failure(report, slot, key, &error);
                    return Err(plan.final_failure(error));
                }
                in_flight.settle(RouteSettlement::NotReached(error.clone()));
                error
            }
        };
        record_failure(report, slot, key, &result);
        plan.not_reached(&route, &result);
    }
    if let Some(error) = plan.incomplete_reply() {
        return Err(error.clone());
    }
    if let Some(refusal) = plan.runner_refusal() {
        return Err(refusal.clone());
    }
    report.routing_retry_at_ms.extend(plan.routing_retry());
    if plan.last_invalid_review.is_some() {
        return Err(invalid_review_error());
    }
    Err(super::StageError {
        detail: None,
        code: "routes_exhausted".into(),
        message: super::render::lane_routes_exhausted(&plan.exhaustion(), &plan.failure_lines()),
        transient: None,
    })
}

fn invalid_review_error() -> super::StageError {
    super::StageError {
        detail: None,
        code: "check_failed".into(),
        message: "The reviewer returned two invalid replies.".into(),
        transient: None,
    }
}

fn review_reply_opening(text: &str) -> String {
    let mut chars = text.trim().chars();
    let mut opening: String = chars
        .by_ref()
        .take(200)
        .map(|ch| {
            if ch.is_control() || ch.is_whitespace() {
                ' '
            } else {
                ch
            }
        })
        .collect();
    if chars.next().is_some() {
        opening.push('…');
    }
    prefrontal_core::wakes::render::sanitize_wake_value(&opening)
}

/// Record one failed attempt in the task's report.
fn record_failure(report: &mut TaskReport, slot: Slot, route: String, error: &super::StageError) {
    if SpendingWait::from_code(&error.code).is_some() {
        return;
    }
    if report.catalog_refusal.is_none() {
        report.catalog_refusal = error.catalog_role_refusal();
    }
    report.note_failure(RouteFailure {
        slot,
        route,
        cause: format!("{}: {}", error.code, error.message),
    });
}

pub async fn execute_task<B: LaneBackend + ?Sized>(
    backend: &B,
    context: TaskContext,
) -> TaskResult {
    execute_task_with_revision(backend, context, None).await
}

pub async fn execute_task_with_revision<B: LaneBackend + ?Sized>(
    backend: &B,
    context: TaskContext,
    revision: Option<super::review::PinnedRevision>,
) -> TaskResult {
    let started = tokio::time::Instant::now();
    if let Task::Review { review, files, .. } = &context.task {
        return review_task(
            backend,
            &context,
            review,
            files.as_deref().unwrap_or_default(),
            revision,
        )
        .await;
    }
    if context.task.lane() == Lane::Map {
        let mut result = map_task(backend, &context).await;
        if !result.answered {
            let reads = backend.reads(context.position).await;
            let raw = map_lane::render_raw_reads(&context.binding, &reads, map_budget(&context));
            if !raw.is_empty() {
                result.text.push_str("\n\n");
                result.text.push_str(&raw);
            }
        }
        return result;
    }
    if context.task.lane() == Lane::Explore {
        return explore_task(backend, &context).await;
    }
    // Every lane returns above; a new lane without a runner fails loudly here.
    no_submit(started, &super::SessionProgress::default(), true)
}

async fn review_task<B: LaneBackend + ?Sized>(
    backend: &B,
    context: &TaskContext,
    target: &str,
    files: &[String],
    revision: Option<super::review::PinnedRevision>,
) -> TaskResult {
    let root = context.binding.clone();
    let name = target.to_owned();
    let named = files.to_vec();
    let resolved = tokio::task::spawn_blocking(move || match revision {
        Some(revision) => {
            super::review::inventory(&root, revision, &named).map(super::review::Target::Commits)
        }
        None => super::review::resolve(&root, &name, &named),
    })
    .await;
    match resolved {
        Ok(Ok(super::review::Target::Changes(subject))) => {
            let capture = match capture_review(context, subject, files, Default::default()).await {
                Ok(capture) => capture,
                Err(result) => return result,
            };
            let skipped = (!capture.capture.skipped_untracked.is_empty()).then(|| {
                format!(
                    "Skipped untracked files that disappeared while the review was reading the checkout: {}",
                    capture.capture.skipped_untracked.join(", ")
                )
            });
            let parts = capture.parts.len();
            if !super::run::reserve_review_parts(parts) {
                return review_part_refusal(std::iter::once(&capture), parts);
            }
            let mut result =
                review_capture(backend, context, capture, 0, "", MAX_UNVERIFIED_FLAGS).await;
            result.report.review_extra_parts = parts.saturating_sub(1);
            if let Some(skipped) = skipped {
                result.text.push('\n');
                result.text.push_str(&skipped);
            }
            result
        }
        Ok(Ok(super::review::Target::Commits(range))) => {
            review_commits(backend, context, target, files, &range).await
        }
        Ok(Err(error)) => {
            TaskResult::refused("review_target_unresolved", format!("revision: {error}"))
        }
        Err(error) => TaskResult::failed("review_capture_failed", error),
    }
}

async fn review_commits<B: LaneBackend + ?Sized>(
    backend: &B,
    context: &TaskContext,
    target: &str,
    files: &[String],
    range: &super::review::RangeCommits,
) -> TaskResult {
    let commits = &range.commits;
    // Admit the entire revision set before opening its first reviewer. A range
    // spends time on each commit's files even when a path appears in several.
    let mut captures = Vec::with_capacity(commits.len());
    let cache = std::sync::Arc::new(std::sync::Mutex::new(
        changed_text::ReviewCaptureCache::default(),
    ));
    for revision in commits {
        captures.push(
            capture_review(
                context,
                Subject::Commit {
                    revision: revision.clone(),
                    parent: None,
                },
                files,
                cache.clone(),
            )
            .await,
        );
    }
    let captured = || captures.iter().filter_map(|capture| capture.as_ref().ok());
    let parts = range_part_count(captured());
    if !super::run::reserve_review_parts(parts) {
        return review_part_refusal(captured(), parts);
    }
    let excluded_data = super::render::excluded_data_summary(
        captured()
            .flat_map(|capture| &capture.capture.files)
            .filter_map(|file| file.excluded_review_data_bytes),
    );
    let mut results = vec![None; commits.len()];
    let mut groups_used = 0;
    let mut unverified_left = MAX_UNVERIFIED_FLAGS;
    for (index, (revision, capture)) in commits.iter().zip(captures).enumerate() {
        let capture = match capture {
            Ok(capture) => capture,
            Err(result) => {
                results[index] = Some(result);
                continue;
            }
        };
        let result = review_capture(
            backend,
            context,
            capture,
            groups_used,
            &format!("Reviewing commit {revision}, against its first parent (or the empty tree for a root commit).\n\n"),
            unverified_left,
        )
        .await;
        groups_used += result.report.groups.len();
        unverified_left -= result.report.unverified_flags.len();
        results[index] = Some(result);
    }
    let mut result = commit_result(&context.binding, target, range, &results, excluded_data);
    result.report.review_extra_parts = parts.saturating_sub(1);
    result
}

fn range_part_count<'a>(captures: impl Iterator<Item = &'a changed_text::ReviewCapture>) -> usize {
    // Ranges already run commits in order. Charge batches of whole commits
    // together, without splitting any commit that fits on its own.
    let mut completed = 0;
    let mut files_in_batch = 0;
    for capture in captures {
        if capture.parts.len() > 1 {
            completed += usize::from(files_in_batch > 0) + capture.parts.len();
            files_in_batch = 0;
        } else {
            let files = capture.parts.first().map_or(0, Vec::len);
            if files_in_batch + files > super::MAX_REVIEW_FILES {
                completed += 1;
                files_in_batch = 0;
            }
            files_in_batch += files;
        }
    }
    (completed + usize::from(files_in_batch > 0)).max(1)
}

fn commit_result(
    root: &std::path::Path,
    target: &str,
    range: &super::review::RangeCommits,
    results: &[Option<TaskResult>],
    excluded_data: Option<String>,
) -> TaskResult {
    let commits = &range.commits;
    let target = format!("{target} ({}) in {}", range.resolved_label, root.display());
    if commits.is_empty() {
        // Lead with the coverage: a caller skimming for findings must not read
        // an empty range as a clean review. A range named with HEAD or a branch
        // right after a commit or merge can resolve before git publishes the new
        // ref, so the reply shows what each end resolved to.
        return TaskResult::answered(if range.untouched > 0 {
            format!(
                "Nothing reviewed: none of the {} commits in {target} touch the named files.",
                range.untouched
            )
        } else {
            format!(
                "Nothing reviewed: the range {target} holds no commits. If you just committed or merged, name the base and tip as full commit SHAs and send the review again."
            )
        });
    }
    // One commit keeps its full section. A longer range lists only what needs
    // the caller: findings by commit, unfinished commits with their reasons, and
    // the clean commits as one line, so a long range stays short.
    let single = commits.len() == 1;
    let mut report = TaskReport::default();
    let mut sections = Vec::new();
    let mut unfinished_sections = Vec::new();
    let mut clean = Vec::new();
    let mut split_coverage = Vec::new();
    let mut reviewed = 0;
    let mut answered = false;
    let mut timed_out = false;
    for (revision, result) in commits.iter().zip(results) {
        let complete = result.as_ref().is_some_and(|result| {
            result.answered
                && !result.timed_out
                && !result
                    .report
                    .coverage
                    .iter()
                    .any(|entry| matches!(entry.state, CoverageState::Incomplete(_)))
        });
        reviewed += usize::from(complete);
        report.commits.push(super::CommitCoverage {
            revision: revision.clone(),
            reviewed: complete,
        });
        let status = if complete { "Reviewed" } else { "Not finished" };
        let short = super::render::short_revision(revision);
        let Some(result) = result else {
            unfinished_sections.push(format!("Not finished: commit {short}: not reached"));
            continue;
        };
        if single {
            sections.push(format!(
                "{status}: commit {revision}\n{}",
                commit_review_text(result)
            ));
        } else {
            if !result.report.capture_parts.is_empty() {
                split_coverage.extend(
                    part_coverage(&result.report)
                        .into_iter()
                        .map(|line| format!("{short}: {line}")),
                );
            }
            if !complete {
                let reasons = result
                    .report
                    .coverage
                    .iter()
                    .filter_map(|entry| match &entry.state {
                        CoverageState::Incomplete(why) => Some(format!(
                            "{}: {}",
                            entry.path,
                            super::render::incomplete_reason(why)
                        )),
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                let why = if reasons.is_empty() {
                    result
                        .text
                        .lines()
                        .next()
                        .unwrap_or("not finished")
                        .to_owned()
                } else {
                    super::render::compact_unfinished(reasons).join("; ")
                };
                unfinished_sections.push(format!("Not finished: commit {short}: {why}"));
            }
            if !result.report.flags.is_empty() || result.report.dropped_flags > 0 {
                let mut flags = result.report.flags.clone();
                flags.sort_by(|a, b| a.path.cmp(&b.path).then(a.line.cmp(&b.line)));
                let mut lines = flags
                    .iter()
                    .map(super::render::flag_line)
                    .collect::<Vec<_>>();
                lines.extend(super::render::unverified_flag_lines(
                    &result.report.unverified_flags,
                    result.report.dropped_flags,
                ));
                let detail = format!("Flagged in commit {short}:\n{}", lines.join("\n"));
                sections.push(if result.report.capture_parts.is_empty() {
                    bounded_detail(detail, result)
                } else {
                    detail
                });
            } else if complete {
                clean.push(short.to_owned());
            }
        }
        answered |= result.answered;
        timed_out |= result.timed_out;
        let part = &result.report;
        report.sessions_opened += part.sessions_opened;
        report.absorb_routes(part);
        report.groups.extend(part.groups.clone());
        report.coverage.extend(part.coverage.clone());
        report.flags.extend(part.flags.clone());
        report.dropped_flags += part.dropped_flags;
        report
            .unverified_flags
            .extend(part.unverified_flags.clone());
        report.notes.extend(part.notes.clone());
        report.subject_drift.extend(part.subject_drift.clone());
        report
            .routing_retry_at_ms
            .extend(part.routing_retry_at_ms.clone());
    }
    // Once every commit has its result, a range that checked nothing because
    // its routes ran out is a refusal, as a single review is.
    if results.iter().all(Option::is_some) {
        if let Some(reason) = super::render::routes_exhausted_refusal(&report.coverage, None) {
            let mut result = TaskResult::refused(super::render::ROUTES_EXHAUSTED_CODE, reason);
            if results
                .iter()
                .flatten()
                .any(|commit| !commit.report.capture_parts.is_empty())
            {
                if let Some(summary) = &excluded_data {
                    result.text.push('\n');
                    result.text.push_str(summary);
                }
            }
            for commit in results.iter().flatten() {
                for line in part_coverage(&commit.report) {
                    result.text.push('\n');
                    result.text.push_str(&line);
                }
            }
            result.report = report;
            return result;
        }
    }
    let mut notes = String::new();
    if let Some(excluded_data) = excluded_data.filter(|_| !single) {
        notes.push('\n');
        notes.push_str(&excluded_data);
    }
    match range.untouched {
        0 => {}
        1 => notes.push_str(
            "\n1 other commit in the range touches none of the named files and was left out.",
        ),
        n => notes.push_str(&format!(
            "\n{n} other commits in the range touch none of the named files and were left out."
        )),
    }
    if range.merges > 0 {
        notes.push_str(&format!(
            "\nThe range includes {} merge {}, so it also covers the commits merged in. To review only one branch's own commits, start the range at its merge base.",
            range.merges,
            if range.merges == 1 { "commit" } else { "commits" }
        ));
    }
    sections.extend(unfinished_sections);
    sections.extend(split_coverage);
    if !clean.is_empty() {
        sections.push(format!("Reviewed, nothing flagged: {}", clean.join(", ")));
    }
    if !single && report.flags.is_empty() && report.dropped_flags == 0 && reviewed > 0 {
        sections.push("No findings.".into());
    }
    let flagged = match (report.flags.len(), report.dropped_flags) {
        (0, n) if n > 0 => format!("{n} unverified"),
        (n, u) if u > 0 => format!("{n} flagged, {u} unverified"),
        (0, _) => "nothing flagged".to_owned(),
        (n, _) => format!("{n} flagged"),
    };
    TaskResult {
        text: format!(
            "Comment review of {target}: Reviewed {reviewed} of {} commits, {flagged}.{notes}\n{}",
            commits.len(),
            sections.join(if single { "\n\n" } else { "\n" })
        ),
        answered: answered && report.incomplete_reply.is_none(),
        timed_out,
        report,
    }
}

// Bound each commit's section rather than stopping review of later commits.
// Complete findings and coverage remain in the report even when the text is short.
const COMMIT_REVIEW_DETAIL_BYTES: usize = 4096;
const MAX_UNVERIFIED_FLAGS: usize = 20;

fn commit_review_text(result: &TaskResult) -> String {
    if result.report.capture_parts.is_empty() {
        bounded_detail(result.text.clone(), result)
    } else {
        result.text.clone()
    }
}

/// `detail` cut to whole lines within the per-commit bound, saying how much of
/// `result` the cut left out.
fn bounded_detail(detail: String, result: &TaskResult) -> String {
    if detail.len() <= COMMIT_REVIEW_DETAIL_BYTES {
        return detail;
    }
    let mut end = COMMIT_REVIEW_DETAIL_BYTES;
    while !detail.is_char_boundary(end) {
        end -= 1;
    }
    // Keep complete lines so a shortened quote cannot look like a full finding.
    end = detail[..end].rfind('\n').unwrap_or(0);
    format!(
        "{}\nThis commit's detail is shortened from {} bytes. In full it covers {} files and {} flags; review this commit alone, or name fewer files, to see the rest.",
        &detail[..end],
        detail.len(),
        result.report.coverage.len(),
        result.report.flags.len(),
    )
}

async fn capture_review(
    context: &TaskContext,
    subject: Subject,
    files: &[String],
    cache: std::sync::Arc<std::sync::Mutex<changed_text::ReviewCaptureCache>>,
) -> Result<changed_text::ReviewCapture, TaskResult> {
    let request = changed_text::Request {
        repo: context.binding.to_string_lossy().into_owned(),
        subject,
        paths: files.to_vec(),
        expect: None,
        include_strings: false,
    };
    let limits = context.limits.capture;
    let parts = super::run::available_review_parts();
    match tokio::task::spawn_blocking(move || {
        changed_text::capture_for_review(
            &request,
            limits,
            &cache,
            changed_text::ReviewPartLimits {
                files: super::MAX_REVIEW_FILES,
                parts,
            },
        )
    })
    .await
    {
        Ok(Ok(capture)) => Ok(capture),
        Ok(Err(error)) => {
            let reason = format!("{}: {}", error.code, error.message);
            Err(
                if [
                    "revision",
                    "commit_requires_commit",
                    "parent",
                    "merge_base",
                    "merge_base_requires_commits",
                ]
                .contains(&error.code.as_str())
                {
                    TaskResult::refused("review_target_unresolved", reason)
                } else {
                    TaskResult::failed("review_capture_failed", reason)
                },
            )
        }
        Err(error) => Err(TaskResult::failed("review_capture_failed", error)),
    }
}

fn review_part_refusal<'a>(
    captures: impl Iterator<Item = &'a changed_text::ReviewCapture> + Clone,
    parts: usize,
) -> TaskResult {
    let count_note =
        format!("Split into parts under the size limit, this review needs {parts} parts, more than the six one sidekick call can run. Send fewer tasks in the call, or narrow the review with `files`.");
    if let Some(error) = captures
        .clone()
        .find_map(|capture| capture.byte_overflow.as_ref())
    {
        return TaskResult::refused(&error.code, format!("{}\n{count_note}", error.message));
    }
    let files = captures
        .flat_map(|capture| &capture.capture.files)
        .filter(|file| file.review_eligible())
        .collect::<Vec<_>>();
    let count = files.len();
    let mut folders = std::collections::BTreeMap::<&str, (usize, usize)>::new();
    for file in &files {
        if let Some((folder, _)) = file.path.split_once('/') {
            let (total, untracked) = folders.entry(folder).or_default();
            *total += 1;
            *untracked += usize::from(file.status == changed_text::Status::Untracked);
        }
    }
    let majority = folders
        .iter()
        .find(|(_, (total, _))| *total > count / 2)
        .map(|(folder, (total, untracked))| {
            let status = if total == untracked {
                ", all untracked"
            } else {
                ""
            };
            format!(" {total} of the {count} are under `{folder}/`{status}.")
        })
        .unwrap_or_default();
    TaskResult::refused(
        "review_too_many_files",
        format!(
            "Nothing was reviewed: {count} files in this subject have comment or prose changes, more than the {} one review takes.{majority} Name the files you want checked with `files`.\n{count_note}",
            super::MAX_REVIEW_FILES
        ),
    )
}

async fn review_capture<B: LaneBackend + ?Sized>(
    backend: &B,
    context: &TaskContext,
    captured: changed_text::ReviewCapture,
    group_offset: usize,
    preamble: &str,
    unverified_limit: usize,
) -> TaskResult {
    let changed_text::ReviewCapture { capture, parts, .. } = captured;
    if capture.files.is_empty() && capture.named_paths.is_empty() {
        if let Subject::Commit { revision, .. } = &capture.subject {
            return TaskResult::answered(format!(
                "Comment review of commit {revision}: no changed files."
            ));
        }
        let unmatched = capture
            .unmatched_paths
            .iter()
            .map(|entry| entry.path.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        let mut note = capture.notes.join("; ");
        if !unmatched.is_empty() {
            note.push_str(&format!("; unmatched: {unmatched}"));
        }
        return TaskResult::refused("review_nothing_captured", note);
    }
    let mut report = TaskReport::default();
    let mut files = capture.files.iter().collect::<Vec<_>>();
    files.sort_by_key(|file| is_scratch(file));
    report.coverage = files
        .into_iter()
        .map(|file| CoverageEntry {
            path: file.path.clone(),
            state: if file.review_eligible() {
                CoverageState::Incomplete(Incomplete::NotReached)
            } else if file.capture == CaptureState::IdOnly
                && file.disposition == changed_text::Disposition::HasCommentOrProseHunks
            {
                CoverageState::Incomplete(Incomplete::CaptureLimit)
            } else {
                CoverageState::NotReviewed(file.disposition)
            },
        })
        .collect();
    for path in &capture.named_paths {
        if report.coverage.iter().any(|entry| &entry.path == path) {
            continue;
        }
        let exists_at_tip = capture
            .unmatched_paths
            .iter()
            .find(|entry| &entry.path == path)
            .map(|entry| entry.exists_at_tip)
            .unwrap_or(true);
        report.coverage.push(CoverageEntry {
            path: path.clone(),
            state: if exists_at_tip || matches!(&capture.subject, Subject::Commit { .. }) {
                CoverageState::NoChangesInRange
            } else {
                CoverageState::Incomplete(Incomplete::Unreadable)
            },
        });
    }
    let excluded_data = super::render::excluded_data_summary(
        capture
            .files
            .iter()
            .filter_map(|file| file.excluded_review_data_bytes),
    );
    let mut offset = group_offset;
    let tasks = parts.iter().map(|indices| {
        let mut files = indices
            .iter()
            .map(|index| &capture.files[*index])
            .collect::<Vec<_>>();
        // Keep tracked work ahead of scratch files within each reviewer part.
        files.sort_by_key(|file| is_scratch(file));
        let groups = review_groups(files.iter().copied(), context.limits.hunk_budget_tokens);
        let first = offset;
        offset += groups.len();
        let part = ReviewerPart {
            files,
            groups,
            group_offset: first,
        };
        review_part(
            backend,
            context,
            part,
            preamble,
            excluded_data.as_deref(),
            unverified_limit,
        )
    });
    let mut terminal_failures = Vec::new();
    for (part, failure) in super::run::ordered_tasks(tasks, |_| {}).await {
        terminal_failures.extend(failure);
        report.sessions_opened += part.sessions_opened;
        report.absorb_routes(&part);
        report.routing_retry_at_ms.extend(part.routing_retry_at_ms);
        report.groups.extend(part.groups);
        report.flags.extend(part.flags);
        report.notes.extend(part.notes);
        report.dropped_flags += part.dropped_flags;
        let unverified_left = unverified_limit - report.unverified_flags.len();
        report
            .unverified_flags
            .extend(part.unverified_flags.into_iter().take(unverified_left));
        for finished in part.coverage {
            if let Some(entry) = report
                .coverage
                .iter_mut()
                .find(|entry| entry.path == finished.path)
            {
                entry.state = finished.state;
            }
        }
    }
    if parts.len() > 1 {
        report.capture_parts = parts
            .into_iter()
            .map(|indices| {
                indices
                    .into_iter()
                    .map(|index| capture.files[index].path.clone())
                    .collect()
            })
            .collect();
    }
    let terminal_failure = (!terminal_failures.is_empty()).then(|| terminal_failures.join("; "));
    if !matches!(capture.subject, Subject::Uncommitted) {
        return review_result(&capture, report, terminal_failure.as_deref());
    }
    tokio::task::spawn_blocking(move || {
        let reviewed = report
            .coverage
            .iter()
            .filter(|entry| entry.state == CoverageState::Reviewed)
            .map(|entry| entry.path.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        report.subject_drift = capture
            .files
            .iter()
            .filter(|file| {
                reviewed.contains(file.path.as_str())
                    && file.worktree_content_changed(&capture.repository.toplevel)
            })
            .map(|file| file.path.clone())
            .collect();
        review_result(&capture, report, terminal_failure.as_deref())
    })
    .await
    .unwrap_or_else(|error| TaskResult::failed("review_capture_failed", error))
}

fn is_scratch(file: &changed_text::CapturedFile) -> bool {
    matches!(
        file.status,
        changed_text::Status::Untracked | changed_text::Status::IgnoredNamed
    )
}

struct ReviewerPart<'a> {
    files: Vec<&'a changed_text::CapturedFile>,
    groups: Vec<Vec<(String, String)>>,
    group_offset: usize,
}

async fn review_part<B: LaneBackend + ?Sized>(
    backend: &B,
    context: &TaskContext,
    part: ReviewerPart<'_>,
    preamble: &str,
    excluded_data: Option<&str>,
    unverified_limit: usize,
) -> (TaskReport, Option<String>) {
    let ReviewerPart {
        files,
        groups,
        group_offset,
    } = part;
    let review_files = files
        .into_iter()
        .filter(|file| file.review_eligible())
        .map(|file| {
            (
                file.path.as_str(),
                (
                    file,
                    (0..file.hunks.len())
                        .flat_map(|hunk| file.review_targets(hunk))
                        .collect::<Vec<_>>(),
                ),
            )
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    let mut terminal_failure = None;
    let mut report = TaskReport::default();
    report.groups = groups
        .iter()
        .map(|group| group.iter().map(|(path, _)| path.clone()).collect())
        .collect();
    report.coverage = report
        .groups
        .iter()
        .flatten()
        .map(|path| CoverageEntry {
            path: path.clone(),
            state: CoverageState::Incomplete(Incomplete::NotReached),
        })
        .collect();
    for (index, group) in groups.iter().enumerate() {
        // Each file group gets its own hunk budget. Commit metadata is fixed
        // overhead, not part of the file's changed text, and group ordinals are
        // diagnostic ids rather than a shared allowance for an entire range.
        if group
            .iter()
            .map(|(_, prompt)| prompt.len().div_ceil(4) as u64)
            .sum::<u64>()
            > context.limits.hunk_budget_tokens
        {
            set_coverage(
                &mut report,
                group,
                CoverageState::Incomplete(Incomplete::ReviewTooLarge),
            );
            continue;
        }
        let mut prompt = preamble.to_owned();
        if let Some(summary) = excluded_data {
            prompt.push_str(summary);
            prompt.push_str("\n\n");
        }
        prompt.extend(group.iter().map(|(_, prompt)| prompt.as_str()));
        let mut plan = RoutePlan::new(Slot {
            task: context.position,
            lane: Lane::Review,
            group: Some(index + group_offset + 1),
        });
        match run_session_with_plan(backend, context, prompt, &mut report, &mut plan).await {
            Ok(text) => {
                if let Ok(reply) = serde_json::from_str::<super::review::Reply>(&text) {
                    for mut flag in reply.flags {
                        let verified = |path: &str, flag: &changed_text::Flag| {
                            review_files[path]
                                .1
                                .iter()
                                .any(|target| target.contains_flag(flag))
                        };
                        let context_only = |path: &str, flag: &changed_text::Flag| {
                            super::review::quotes_unchanged_context(review_files[path].0, flag)
                        };
                        // A reviewer sometimes cites a reviewed file under a slightly wrong
                        // path: an extra leading folder, different leading folders
                        // (`crates/source/x.rs` for `src/source/x.rs`), or a dropped folder
                        // in the middle (`wire/x.rs` for `wire/observation/x.rs`). When the
                        // cited path isn't one of this group's files, the candidates are the
                        // group's files that are the same file by a path suffix or by their
                        // last folder and file name; when none is, the files with the same
                        // file name. If exactly one has the quote on the cited line, or the
                        // quote appears in exactly one changed comment among them, the
                        // remark belongs there.
                        if !group.iter().any(|(path, _)| path == &flag.path) {
                            let cited = flag.path.trim_start_matches("./").to_owned();
                            let last_two = |path: &str| -> Option<(String, String)> {
                                let mut parts = path.rsplitn(3, '/');
                                let file = parts.next()?;
                                Some((parts.next()?.to_owned(), file.to_owned()))
                            };
                            let same_file = |path: &str| {
                                cited == path
                                    || cited.ends_with(&format!("/{path}"))
                                    || path.ends_with(&format!("/{cited}"))
                                    || last_two(&cited)
                                        .is_some_and(|tail| last_two(path) == Some(tail))
                            };
                            let file_name = |path: &str| path.rsplit('/').next().map(str::to_owned);
                            let related = group.iter().any(|(path, _)| same_file(path));
                            let candidates = group.iter().filter(|(path, _)| {
                                if related {
                                    same_file(path)
                                } else {
                                    file_name(path) == file_name(&cited)
                                }
                            });
                            let mut matches =
                                candidates.clone().filter(|(path, _)| verified(path, &flag));
                            match (matches.next(), matches.next()) {
                                (Some((path, _)), None) => flag.path = path.clone(),
                                (None, _)
                                    if candidates
                                        .clone()
                                        .filter(|(path, _)| context_only(path, &flag))
                                        .count()
                                        == 1 =>
                                {
                                    continue
                                }
                                (None, _) => {
                                    let files = candidates.map(|(path, _)| {
                                        (path.as_str(), review_files[path.as_str()].1.as_slice())
                                    });
                                    if let Some((path, line)) =
                                        super::review::unique_quote_location(&flag.quote, files)
                                    {
                                        flag.path = path.to_owned();
                                        flag.line = line;
                                    }
                                }
                                _ => {}
                            }
                        }
                        let in_group = group.iter().any(|(path, _)| path == &flag.path);
                        if in_group && context_only(&flag.path, &flag) {
                            continue;
                        }
                        if in_group && verified(&flag.path, &flag) {
                            let targets = &review_files[flag.path.as_str()].1;
                            super::review::forget_repeated_suggestion(targets, &mut flag);
                            report.flags.push(flag);
                            continue;
                        }
                        // Only look for the misplaced quote in files this reviewer saw.
                        if in_group {
                            let other_files = group
                                .iter()
                                .filter(|(path, _)| path != &flag.path)
                                .map(|(path, _)| {
                                    (path.as_str(), review_files[path.as_str()].1.as_slice())
                                });
                            if let Some((path, line)) =
                                super::review::unique_quote_location(&flag.quote, other_files)
                            {
                                flag.path = path.to_owned();
                                flag.line = line;
                                report.flags.push(flag);
                                continue;
                            }
                        }
                        report.dropped_flags += 1;
                        if report.unverified_flags.len() < unverified_limit {
                            report.unverified_flags.push(flag);
                        }
                    }
                    report.notes.extend(reply.notes);
                    set_coverage(&mut report, group, CoverageState::Reviewed);
                } else {
                    set_coverage(
                        &mut report,
                        group,
                        CoverageState::Incomplete(Incomplete::CheckFailed {
                            routes_tried: plan.routes_tried,
                            last_reply: None,
                        }),
                    );
                }
            }
            Err(error) => {
                let why = match error.code.as_str() {
                    "check_failed" => Incomplete::CheckFailed {
                        routes_tried: plan.routes_tried,
                        last_reply: plan.last_invalid_review.take(),
                    },
                    _ if error.is_incomplete_reply() => {
                        report.incomplete_reply.get_or_insert(error.code.clone());
                        let mut exhaustion = plan.exhaustion();
                        exhaustion.last_attempt_failure =
                            Some(format!("{}: {}", error.code, error.message));
                        Incomplete::RoutesExhausted(exhaustion)
                    }
                    _ => {
                        let exhaustion = plan.exhaustion();
                        if error.code != "routes_exhausted"
                            && exhaustion.last_attempt_failure.is_none()
                        {
                            terminal_failure = Some(error.message);
                        }
                        Incomplete::RoutesExhausted(exhaustion)
                    }
                };
                set_coverage(&mut report, group, CoverageState::Incomplete(why));
            }
        }
    }
    (report, terminal_failure)
}

fn review_groups<'a>(
    files: impl Iterator<Item = &'a changed_text::CapturedFile>,
    budget: u64,
) -> Vec<Vec<(String, String)>> {
    let rendered = files
        .filter(|file| file.review_eligible())
        .map(|file| {
            let mut prompt = format!("{}\n", file.path);
            for (index, hunk) in file.hunks.iter().enumerate() {
                for line in hunk.start..=hunk.end {
                    if let Some(bytes) = file.line(line) {
                        if hunk.changed_lines.binary_search(&line).is_err() {
                            prompt.push_str("[context] ");
                        }
                        prompt.push_str(&format!("{line}: {}", String::from_utf8_lossy(bytes)));
                        if !bytes.ends_with(b"\n") {
                            prompt.push('\n');
                        }
                    }
                }
                for target in file.review_targets(index) {
                    prompt.push_str(&format!(
                        "{} lines {}-{}: {}\n",
                        target.id, target.start, target.end, target.text
                    ));
                }
            }
            prompt.push('\n');
            (file.path.clone(), prompt)
        })
        .collect::<Vec<_>>();
    let costs = rendered
        .iter()
        .map(|(path, prompt)| (path.clone(), prompt.len().div_ceil(4) as u64))
        .collect::<Vec<_>>();
    super::groups::fill_to_budget(&costs, budget)
        .into_iter()
        .map(|range| rendered[range].to_vec())
        .collect()
}

fn set_coverage(report: &mut TaskReport, group: &[(String, String)], state: CoverageState) {
    for entry in &mut report.coverage {
        if group.iter().any(|(path, _)| path == &entry.path) {
            entry.state = state.clone();
        }
    }
}

fn review_result(
    capture: &Capture,
    report: TaskReport,
    terminal_failure: Option<&str>,
) -> TaskResult {
    let has_reviewed = report
        .coverage
        .iter()
        .any(|entry| entry.state == CoverageState::Reviewed);
    let has_incomplete = report
        .coverage
        .iter()
        .any(|entry| matches!(entry.state, CoverageState::Incomplete(_)));
    // A review that checked nothing because its routes ran out is a refusal,
    // so a caller cannot mistake it for a finished pass.
    if let Some(reason) =
        super::render::routes_exhausted_refusal(&report.coverage, terminal_failure)
    {
        let mut result = TaskResult::refused(super::render::ROUTES_EXHAUSTED_CODE, reason);
        if !report.capture_parts.is_empty() {
            if let Some(summary) = super::render::excluded_data_summary(
                capture
                    .files
                    .iter()
                    .filter_map(|file| file.excluded_review_data_bytes),
            ) {
                result.text.push('\n');
                result.text.push_str(&summary);
            }
        }
        result.text.extend(
            part_coverage(&report)
                .into_iter()
                .map(|line| format!("\n{line}")),
        );
        result.report = report;
        return result;
    }
    let reasons = terminal_failure
        .map(|why| {
            vec![format!(
                "no model completed the review of the files marked not finished, so retry the review later. {why}"
            )]
        })
        .unwrap_or_default();
    let mut text = super::render_review(&super::RenderInput {
        capture: Some(capture),
        incomplete: &reasons,
        subject_drift: &report.subject_drift,
        unmatched: &capture.unmatched_paths,
        dropped_flags: report.dropped_flags,
        unverified_flags: &report.unverified_flags,
        coverage: &report.coverage,
        flags: &report.flags,
        budget: None,
    });
    text.extend(
        part_coverage(&report)
            .into_iter()
            .map(|line| format!("\n{line}")),
    );
    let answered = (has_reviewed || !has_incomplete) && report.incomplete_reply.is_none();
    TaskResult {
        text,
        answered,
        timed_out: false,
        report,
    }
}

fn part_coverage(report: &TaskReport) -> Vec<String> {
    let coverage = report
        .coverage
        .iter()
        .map(|entry| (entry.path.as_str(), &entry.state))
        .collect::<std::collections::BTreeMap<_, _>>();
    report
        .capture_parts
        .iter()
        .enumerate()
        .map(|(index, paths)| {
            let (reviewed, unfinished): (Vec<_>, Vec<_>) = paths
                .iter()
                .map(String::as_str)
                .partition(|path| coverage.get(path) == Some(&&CoverageState::Reviewed));
            let mut line = format!("Part {}:", index + 1);
            if !reviewed.is_empty() {
                line.push_str(&format!(" Reviewed: {}.", reviewed.join(", ")));
            }
            if !unfinished.is_empty() {
                line.push_str(&format!(" Not reviewed: {}.", unfinished.join(", ")));
            }
            line
        })
        .collect()
}

/// One map task: run one session, collect its `submit` ranges, validate them
/// with the two-stage check, merge and render excerpts under the task budget.
/// The first submit with invalid items gets its reasons back in the same
/// session; the next submit keeps valid excerpts and lists remaining invalid
/// items with their reasons. A run that ends without an accepted submit is `Failed
/// (no_submit)`. Route failures keep their own retries; an exhausted route
/// set is `Failed (routes_exhausted)`.
async fn map_task<B: LaneBackend + ?Sized>(backend: &B, context: &TaskContext) -> TaskResult {
    let started = tokio::time::Instant::now();
    let mut recovery_sent = false;
    let mut last_progress = super::SessionProgress::default();
    let slot = Slot {
        task: context.position,
        lane: Lane::Map,
        group: None,
    };
    let message = task_first_message(context.task.text(), &context.binding);
    let budget = map_budget(context);
    let mut report = TaskReport::default();
    let mut plan = RoutePlan::new(slot);
    loop {
        let (route, attempt) = match plan.next(backend).await {
            Next::Run { route, attempt } => (route, attempt),
            Next::Exhausted => break,
        };
        let mut in_flight = RouteInFlight {
            backend,
            route: &route,
            settled: false,
        };
        let key = route.model.route_key();
        report.note_route(RouteUse {
            slot,
            route: key.clone(),
        });
        let opened = open_when_runner_available(
            backend,
            &mut plan,
            SessionSpec {
                slot,
                attempt,
                route: route.clone(),
                route_exclusions: Vec::new(),
                binding: context.binding.clone(),
            },
        )
        .await;
        let mut session = match opened {
            Ok(session) => {
                report.sessions_opened += 1;
                session
            }
            Err(error) => {
                if plan.is_backstop_replacement() || error.code == "runner_gone" {
                    in_flight.settle(RouteSettlement::NotReached(error.clone()));
                    record_failure(&mut report, slot, key, &error);
                    return failed(plan.final_failure(error), report);
                }
                in_flight.settle(RouteSettlement::NotReached(error.clone()));
                record_failure(&mut report, slot, key, &error);
                // Plan composition is independent of the selected model, and
                // has not sent a model request. Rerouting cannot repair it.
                if error.catalog_role_refusal().is_some()
                    || matches!(
                        error.code.as_str(),
                        "lane_plan_unavailable" | "runner_capability_missing"
                    )
                {
                    return failed(plan.final_failure(error), report);
                }
                plan.not_reached(&route, &error);
                continue;
            }
        };
        let first = answer_turn(backend, &mut plan, &route, &mut *session, message.clone()).await;
        last_progress = session.progress();
        let first_text = match first {
            Ok(text) => text,
            Err(error) => {
                record_failure(&mut report, slot, key, &error);
                if let Err(error) =
                    model_failed(&mut plan, &mut in_flight, &route, &mut *session, error).await
                {
                    return failed(error, report);
                }
                continue;
            }
        };
        let submit_tool = session.uses_submit_tool();
        let reply = match map_first_reply(&context.binding, budget, &first_text, submit_tool) {
            MapSubmit::NoSubmit if !recovery_sent => {
                recovery_sent = true;
                MapSubmit::Retry {
                    feedback: if submit_tool {
                        format!(
                            "Your turn ended without calling {}. Call it now with the ranges you found so far.",
                            crate::structured_output::SUBMIT_RESULT_TOOL
                        )
                    } else {
                        "Your turn ended without calling submit. Call submit now with the ranges you found so far.".into()
                    },
                }
            }
            reply => reply,
        };
        match reply {
            MapSubmit::Accepted(answer) => {
                in_flight.settle(RouteSettlement::Answered);
                report.map_range_ends = answer.range_ends;
                let mut result = TaskResult::answered(answer.text);
                result.report = report;
                return result;
            }
            MapSubmit::Retry { feedback } => {
                let second = answer_turn(backend, &mut plan, &route, &mut *session, feedback).await;
                last_progress = session.progress();
                match second {
                    Ok(second_text) => {
                        match map_second_reply(&context.binding, budget, &second_text) {
                            MapSubmit::Accepted(answer) => {
                                in_flight.settle(RouteSettlement::Answered);
                                report.map_range_ends = answer.range_ends;
                                let mut result = TaskResult::answered(answer.text);
                                result.report = report;
                                return result;
                            }
                            MapSubmit::Retry { .. } | MapSubmit::NoSubmit => {
                                // The second submit is always accepted when it
                                // parses; reaching here means it did not parse
                                // as a submit at all.
                                in_flight.settle(RouteSettlement::Answered);
                                return no_submit_after_attempts(
                                    &plan,
                                    report,
                                    started,
                                    &last_progress,
                                    false,
                                );
                            }
                        }
                    }
                    Err(error) => {
                        record_failure(&mut report, slot, key, &error);
                        if let Err(error) =
                            model_failed(&mut plan, &mut in_flight, &route, &mut *session, error)
                                .await
                        {
                            return failed(error, report);
                        }
                        continue;
                    }
                }
            }
            MapSubmit::NoSubmit => {
                in_flight.settle(RouteSettlement::Answered);
                return no_submit_after_attempts(&plan, report, started, &last_progress, false);
            }
        }
    }
    exhausted(plan, report, started, &last_progress)
}

/// One `tracing::info!` line per answer the open-code-span cut check rejects,
/// so routing can count how often a route's answer is cut. The line carries
/// the request id, the task position, the route key the cut answer came from,
/// the cut code, and whether a retry on another route was started. Normal
/// answers log nothing, and the cut excerpt stays out of the log.
fn log_cut<B: LaneBackend + ?Sized>(
    backend: &B,
    plan: &RoutePlan,
    route: &super::RouteChoice,
    error: &super::StageError,
    retry_started: bool,
) {
    if error.code != super::reply_cut::OPEN_CODE_CUT {
        return;
    }
    tracing::info!(
        request_id = backend.request_id(),
        task = plan.slot.task,
        lane = plan.slot.lane.as_str(),
        group = ?plan.slot.group,
        route = route.model.route_key(),
        cut = error.code.as_str(),
        retry_started = retry_started,
        "sidekick reply cut inside an open code span",
    );
}

/// Settle a model failure and let the slot's retry policy pick the next attempt.
async fn model_failed<B: LaneBackend + ?Sized>(
    plan: &mut RoutePlan,
    in_flight: &mut RouteInFlight<'_, B>,
    route: &super::RouteChoice,
    session: &mut dyn super::LaneSession,
    error: super::StageError,
) -> Result<(), super::StageError> {
    if error.code == crate::llm_runner_consumer::spend_limit::SPEND_LIMIT_DECLINED {
        in_flight.settle(RouteSettlement::NotReached(error.clone()));
        return Err(error);
    }
    if let Some(replacement) = session.take_spend_retry_route() {
        plan.record_attempt_failure(&error);
        if replacement.decision_id == route.decision_id {
            in_flight.hand_over();
        } else {
            in_flight.settle(RouteSettlement::NotReached(error));
        }
        plan.take_backstop_replacement(replacement);
        return Ok(());
    }
    if SpendingWait::from_code(&error.code).is_some() || error.code == super::SPEND_LIMIT_NO_MODEL {
        in_flight.settle(RouteSettlement::NotReached(error.clone()));
        return Err(error);
    }
    if let Some(replacement) = session.take_silent_run_route() {
        plan.record_attempt_failure(&error);
        in_flight.settle(RouteSettlement::ModelFailed(error));
        plan.take_backstop_replacement(replacement);
        return Ok(());
    }
    if let Some(replacement) = session.take_provider_retry_route() {
        if plan.is_backstop_replacement() {
            // The backstop rerun was the last attempt. Release the provider
            // retry decision reserved during backoff, since no session will use it.
            in_flight
                .backend
                .settle_route(&replacement, RouteSettlement::NotReached(error.clone()));
            in_flight.settle(RouteSettlement::NotReached(error.clone()));
            return Err(plan.final_failure(error));
        }
        plan.reroute_to(replacement);
        in_flight.settle(RouteSettlement::NotReached(error));
        return Ok(());
    }
    if let Some(transient) = error.transient.as_ref().filter(|t| t.admission_refused) {
        // A refusal the lane can wait out never reaches here (see
        // `admitted_send`): this one either left a replacement route behind, or
        // only another model can answer it, as with a quota wall.
        plan.record_attempt_failure(&error);
        if plan.has_pending_route()
            || (!transient.same_route
                && plan
                    .admission_switch(in_flight.backend, route, &error)
                    .await)
        {
            in_flight.settle(RouteSettlement::NotReached(error));
            return Ok(());
        }
        in_flight.settle(RouteSettlement::NotReached(error.clone()));
        return Err(plan.final_failure(error));
    }
    if matches!(error.code.as_str(), "tool_loop" | ANSWER_DECLINED) {
        plan.record_attempt_failure(&error);
        in_flight.settle(RouteSettlement::ModelFailed(error.clone()));
        let replacement = plan
            .reroute_tool_loop(in_flight.backend, route, &error)
            .await;
        tracing::info!(
            request_id = in_flight.backend.request_id(),
            task = plan.slot.task,
            lane = plan.slot.lane.as_str(),
            group = ?plan.slot.group,
            route = route.model.route_key(),
            code = error.code.as_str(),
            replacement = replacement.as_deref(),
            retry_started = replacement.is_some(),
            "sidekick {}",
            if error.code == ANSWER_DECLINED {
                "model declined to answer"
            } else {
                "tool loop"
            },
        );
        return if replacement.is_some() {
            Ok(())
        } else {
            Err(plan.final_failure(error))
        };
    }
    if error.code == "runner_gone"
        || (plan.is_backstop_replacement() && error.runner_interruption())
    {
        in_flight.settle(RouteSettlement::NotReached(error.clone()));
        return Err(plan.final_failure(error));
    }
    if plan.is_backstop_replacement() || error.caller_or_content_failure() {
        plan.record_attempt_failure(&error);
        log_cut(in_flight.backend, plan, route, &error, false);
        in_flight.settle(RouteSettlement::ModelFailed(error.clone()));
        return Err(plan.final_failure(error));
    }
    if plan.failed(route, &error).await {
        in_flight.hand_over();
    } else if error.terminal_interruption() {
        in_flight.settle(RouteSettlement::ModelFailed(error.clone()));
        return Err(plan.final_failure(error));
    } else if error.runner_interruption() {
        // The runner, not the model, failed, and the slot doesn't wait it out.
        in_flight.settle(RouteSettlement::NotReached(error));
    } else {
        // A cut lands here: the plan never asks the cut route again, so another
        // route answers next when one is left; otherwise the stored cut becomes
        // the slot's final failure.
        log_cut(
            in_flight.backend,
            plan,
            route,
            &error,
            plan.has_route_attempt_left(),
        );
        in_flight.settle(RouteSettlement::ModelFailed(error));
    }
    Ok(())
}

fn failed(error: super::StageError, mut report: TaskReport) -> TaskResult {
    if error.is_incomplete_reply() {
        report.incomplete_reply = Some(error.code.clone());
    }
    let mut result = TaskResult::failed(&error.code, error.message);
    result.report = report;
    result
}

/// The result of a map or explore task whose attempts all failed.
fn exhausted(
    plan: RoutePlan,
    mut report: TaskReport,
    started: tokio::time::Instant,
    progress: &super::SessionProgress,
) -> TaskResult {
    if let Some(error) = plan.incomplete_reply() {
        return failed(error.clone(), report);
    }
    if let Some(refusal) = plan.runner_refusal() {
        return failed(refusal.clone(), report);
    }
    report.routing_retry_at_ms.extend(plan.routing_retry());
    // Route selection or every attempt failed at transport level.
    let exhaustion = plan.exhaustion();
    let failures = plan.failure_lines();
    let mut result = if failures.is_empty() && exhaustion.routing_reason.is_none() {
        no_submit(started, progress, false)
    } else {
        TaskResult::failed(
            "routes_exhausted",
            super::render::lane_routes_exhausted(&exhaustion, &failures),
        )
    };
    result.report = report;
    result
}

/// Whether a send error means the run ended without usable text (the model
/// ran out of steps or wrote no text), rather than a transport failure worth
/// another route attempt. A run that ends this way resolves through final
/// text, a rejected submit or `no_submit`; it never retries a new route.
fn run_ended_without_text(error: &super::StageError) -> bool {
    matches!(error.code.as_str(), "no_output" | "max_steps")
}

async fn answer_turn<B: LaneBackend + ?Sized>(
    backend: &B,
    plan: &mut RoutePlan,
    route: &super::RouteChoice,
    session: &mut dyn super::LaneSession,
    message: String,
) -> Result<String, super::StageError> {
    match admitted_send(backend, plan, route, session, message).await {
        Err(error) if !plan.is_backstop_replacement() && run_ended_without_text(&error) => {
            Ok(String::new())
        }
        Ok(text) if map_lane::unterminated_submit(&text) => {
            Err(super::StageError::incomplete_reply(
                "unterminated_submit",
                "The reply stopped before its submit call was complete, so the answer is missing.",
                Some(&text),
            ))
        }
        Ok(text) => super::reply_cut::check(plan.slot.lane, text),
        Err(error) => Err(error),
    }
}

async fn citation_reads<B: LaneBackend + ?Sized>(
    backend: &B,
    session: &mut dyn super::LaneSession,
    task: usize,
) -> Vec<super::reads::SourceRead> {
    match session.citation_reads().await {
        Some(reads) => reads,
        None => backend.reads(task).await,
    }
}

fn no_submit(
    started: tokio::time::Instant,
    progress: &super::SessionProgress,
    without_answer: bool,
) -> TaskResult {
    let seconds = started.elapsed().as_secs();
    let what = if without_answer {
        "an answer"
    } else {
        "an accepted submit"
    };
    let mut message = format!(
        "The session ended without {what} after {}m {}s",
        seconds / 60,
        seconds % 60
    );
    if let Some(calls) = progress.tool_calls {
        message.push_str(&format!(" and {calls} tool calls"));
    }
    if let Some(ending) = progress.ending {
        message.push_str(&format!(" ({ending})"));
    }
    message.push('.');
    if let Some(text) = progress
        .last_text
        .as_ref()
        .filter(|text| !text.trim().is_empty())
    {
        let excerpt: String = text
            .chars()
            .take(400)
            .map(|ch| if matches!(ch, '\n' | '\r') { ' ' } else { ch })
            .collect();
        message.push_str(&format!(" Its last text: \"{excerpt}\""));
    }
    TaskResult::failed("no_submit", message)
}

fn no_submit_after_attempts(
    plan: &RoutePlan,
    report: TaskReport,
    started: tokio::time::Instant,
    progress: &super::SessionProgress,
    without_answer: bool,
) -> TaskResult {
    if let Some(error) = plan.incomplete_reply() {
        return failed(error.clone(), report);
    }
    let mut result = no_submit(started, progress, without_answer);
    result.report = report;
    result
}

/// One explore task: run one session, collect its `submit` answer, and run
/// the citation check inside that submit. The first failing submit gets its
/// failures back in the same session; the second submit is always accepted
/// with remaining failures added as the caller note. A run that ends without
/// an accepted submit delivers its final text, checked once, or the rejected
/// submit's answer with its failures as the caller note. A run that ends with
/// neither is `Failed (no_submit)`. Route failures keep their own retries; an
/// exhausted route set is `Failed (routes_exhausted)`.
async fn explore_task<B: LaneBackend + ?Sized>(backend: &B, context: &TaskContext) -> TaskResult {
    let started = tokio::time::Instant::now();
    let mut recovery_sent = false;
    let mut last_progress = super::SessionProgress::default();
    let slot = Slot {
        task: context.position,
        lane: Lane::Explore,
        group: None,
    };
    let message = task_first_message(context.task.text(), &context.binding);
    let mut report = TaskReport::default();
    let mut plan = RoutePlan::new(slot);
    loop {
        let (route, attempt) = match plan.next(backend).await {
            Next::Run { route, attempt } => (route, attempt),
            Next::Exhausted => break,
        };
        let mut in_flight = RouteInFlight {
            backend,
            route: &route,
            settled: false,
        };
        let key = route.model.route_key();
        report.note_route(RouteUse {
            slot,
            route: key.clone(),
        });
        let opened = open_when_runner_available(
            backend,
            &mut plan,
            SessionSpec {
                slot,
                attempt,
                route: route.clone(),
                route_exclusions: Vec::new(),
                binding: context.binding.clone(),
            },
        )
        .await;
        let mut session = match opened {
            Ok(session) => {
                report.sessions_opened += 1;
                session
            }
            Err(error) => {
                if plan.is_backstop_replacement() || error.code == "runner_gone" {
                    in_flight.settle(RouteSettlement::NotReached(error.clone()));
                    record_failure(&mut report, slot, key, &error);
                    return failed(plan.final_failure(error), report);
                }
                in_flight.settle(RouteSettlement::NotReached(error.clone()));
                record_failure(&mut report, slot, key, &error);
                // A lane plan fails before any model request; selecting a
                // different model cannot change the provider composition.
                if error.catalog_role_refusal().is_some()
                    || matches!(
                        error.code.as_str(),
                        "lane_plan_unavailable" | "runner_capability_missing"
                    )
                {
                    return failed(plan.final_failure(error), report);
                }
                plan.not_reached(&route, &error);
                continue;
            }
        };
        let first = answer_turn(backend, &mut plan, &route, &mut *session, message.clone()).await;
        last_progress = session.progress();
        let first_text = match first {
            Ok(text) => text,
            Err(error) => {
                record_failure(&mut report, slot, key, &error);
                if let Err(error) =
                    model_failed(&mut plan, &mut in_flight, &route, &mut *session, error).await
                {
                    return failed(error, report);
                }
                continue;
            }
        };
        let reads = citation_reads(backend, &mut *session, context.position).await;
        let reply = match explore_first_reply(&context.binding, &reads, &first_text) {
            ExploreSubmit::NoText if !recovery_sent => {
                recovery_sent = true;
                ExploreSubmit::Retry {
                    feedback: "Your turn ended without an answer. Write your answer to the task now, with citations.".into(),
                    failures: Vec::new(),
                    answer: None,
                }
            }
            reply => reply,
        };
        match reply {
            ExploreSubmit::Accepted { answer } => {
                in_flight.settle(RouteSettlement::Answered);
                let mut result = TaskResult::answered(answer);
                result.report = report;
                return result;
            }
            ExploreSubmit::Retry {
                feedback,
                failures: rejected_failures,
                answer: rejected_answer,
            } => {
                if !rejected_failures.is_empty() {
                    report.citation_failures.push(rejected_failures.clone());
                }
                let second = answer_turn(backend, &mut plan, &route, &mut *session, feedback).await;
                last_progress = session.progress();
                match second {
                    Ok(second_text) => {
                        let reads = citation_reads(backend, &mut *session, context.position).await;
                        match explore_second_reply(&context.binding, &reads, &second_text) {
                            SecondReply::Accepted { answer, failures } => {
                                in_flight.settle(RouteSettlement::Answered);
                                if !failures.is_empty() {
                                    report.citation_failures.push(failures);
                                }
                                let mut result = TaskResult::answered(answer);
                                result.report = report;
                                return result;
                            }
                            SecondReply::FinalText { text } => {
                                in_flight.settle(RouteSettlement::Answered);
                                let (answer, failures) = explore_lane::handle_second_submit(
                                    &context.binding,
                                    &reads,
                                    &text,
                                );
                                if !failures.is_empty() {
                                    report.citation_failures.push(failures);
                                }
                                let mut result = TaskResult::answered(answer);
                                result.report = report;
                                return result;
                            }
                            SecondReply::NoText => {
                                in_flight.settle(RouteSettlement::Answered);
                                if rejected_answer.is_none() {
                                    return no_submit_after_attempts(
                                        &plan,
                                        report,
                                        started,
                                        &last_progress,
                                        true,
                                    );
                                }
                                let mut result = rejected_fallback(
                                    &context.binding,
                                    &reads,
                                    rejected_answer,
                                    started,
                                    &last_progress,
                                );
                                result.report = report;
                                return result;
                            }
                        }
                    }
                    Err(error) => {
                        record_failure(&mut report, slot, key, &error);
                        if let Err(error) =
                            model_failed(&mut plan, &mut in_flight, &route, &mut *session, error)
                                .await
                        {
                            return failed(error, report);
                        }
                        continue;
                    }
                }
            }
            ExploreSubmit::FinalText { text } => {
                in_flight.settle(RouteSettlement::Answered);
                let (answer, failures) =
                    explore_lane::handle_second_submit(&context.binding, &reads, &text);
                if !failures.is_empty() {
                    report.citation_failures.push(failures);
                }
                let mut result = TaskResult::answered(answer);
                result.report = report;
                return result;
            }
            ExploreSubmit::NoText => {
                in_flight.settle(RouteSettlement::Answered);
                return no_submit_after_attempts(&plan, report, started, &last_progress, true);
            }
        }
    }
    exhausted(plan, report, started, &last_progress)
}

/// What one explore reply means: accepted with its answer, a retry with
/// feedback for the same session, final text that stands on its own, or no
/// text at all.
enum ExploreSubmit {
    Accepted {
        answer: String,
    },
    Retry {
        feedback: String,
        failures: Vec<super::citations::CitationFailure>,
        answer: Option<String>,
    },
    FinalText {
        text: String,
    },
    NoText,
}

/// What a reply after a rejected submit means: a second submit (always
/// accepted), final text, or no text. A terminal state returns at once; none
/// of them waits for the call's ceiling.
enum SecondReply {
    Accepted {
        answer: String,
        failures: Vec<super::citations::CitationFailure>,
    },
    FinalText {
        text: String,
    },
    NoText,
}

fn explore_first_reply(
    binding: &std::path::Path,
    reads: &[super::reads::SourceRead],
    text: &str,
) -> ExploreSubmit {
    let value = match map_lane::parse_submit_text(text) {
        Ok(value) => value,
        Err(_) => {
            return if text.trim().is_empty() {
                ExploreSubmit::NoText
            } else {
                ExploreSubmit::FinalText {
                    text: text.to_string(),
                }
            };
        }
    };
    // The reply is submit-shaped. A malformed submit is still a submit
    // attempt: the session gets the shape back, not a silent final text.
    let answer = match explore_lane::decode_submit(&value) {
        Ok(answer) => answer,
        Err(reason) => {
            return ExploreSubmit::Retry {
                feedback: format!(
                    "That submit was not accepted: {reason}. Return one JSON object with the complete markdown answer as answer, no other members."
                ),
                failures: Vec::new(),
                answer: None,
            };
        }
    };
    match explore_lane::handle_first_submit(binding, reads, &answer) {
        explore_lane::FirstSubmit::Accepted { answer } => ExploreSubmit::Accepted { answer },
        explore_lane::FirstSubmit::Rejected {
            feedback,
            failures,
            answer,
        } => ExploreSubmit::Retry {
            feedback,
            failures,
            answer: Some(answer),
        },
    }
}

/// A rejected submit followed by a run end with no further text: deliver the
/// rejected answer with its failures as the caller note. The first rejection
/// already recorded those failures, so this adds no new round. With no
/// rejected answer the task is `Failed (no_submit)`.
fn rejected_fallback(
    binding: &std::path::Path,
    reads: &[super::reads::SourceRead],
    rejected_answer: Option<String>,
    started: tokio::time::Instant,
    progress: &super::SessionProgress,
) -> TaskResult {
    match rejected_answer {
        Some(answer) => {
            let (answer, _) = explore_lane::handle_second_submit(binding, reads, &answer);
            TaskResult::answered(answer)
        }
        None => no_submit(started, progress, true),
    }
}

fn explore_second_reply(
    binding: &std::path::Path,
    reads: &[super::reads::SourceRead],
    text: &str,
) -> SecondReply {
    if let Ok(value) = map_lane::parse_submit_text(text) {
        if let Ok(answer) = explore_lane::decode_submit(&value) {
            let (answer, failures) = explore_lane::handle_second_submit(binding, reads, &answer);
            return SecondReply::Accepted { answer, failures };
        }
    }
    if text.trim().is_empty() {
        SecondReply::NoText
    } else {
        SecondReply::FinalText {
            text: text.to_string(),
        }
    }
}

/// What one map reply means: accepted with its answer, a retry with feedback
/// for the same session, or no submit at all.
fn map_budget(context: &TaskContext) -> u64 {
    context
        .limits
        .map_inline_tokens
        .unwrap_or_else(|| super::default_map_inline_tokens(std::slice::from_ref(&context.task)))
}

enum MapSubmit {
    Accepted(map_lane::RenderedMap),
    Retry { feedback: String },
    NoSubmit,
}

fn map_first_reply(
    binding: &std::path::Path,
    budget: u64,
    text: &str,
    submit_tool: bool,
) -> MapSubmit {
    let value = match map_lane::parse_submit_text(text) {
        Ok(value) => value,
        Err(_) => return MapSubmit::NoSubmit,
    };
    let items = match map_lane::decode_submit(&value) {
        Ok(items) => items,
        Err(reason) => {
            return MapSubmit::Retry {
                feedback: if submit_tool {
                    format!(
                        "That submission was not accepted: {reason}. Call {} again with ranges holding path, start_line, end_line and why, and no other members.",
                        crate::structured_output::SUBMIT_RESULT_TOOL
                    )
                } else {
                    format!(
                        "That submit was not accepted: {reason}. Return one JSON object with ranges holding path, start_line, end_line and why, no other members."
                    )
                },
            };
        }
    };
    match map_lane::handle_first_submit(binding, &items, budget) {
        map_lane::SubmitOutcome::Accepted {
            answer, range_ends, ..
        } => MapSubmit::Accepted(map_lane::RenderedMap {
            text: answer,
            range_ends,
        }),
        map_lane::SubmitOutcome::Rejected { errors } => {
            let listed = errors
                .iter()
                .map(|item| format!("- {item}"))
                .collect::<Vec<_>>()
                .join("\n");
            MapSubmit::Retry {
                feedback: if submit_tool {
                    format!(
                        "That submission was not accepted:\n{listed}\nFix the listed ranges and call {} again with the complete list of ranges.",
                        crate::structured_output::SUBMIT_RESULT_TOOL
                    )
                } else {
                    format!(
                        "That submit was not accepted:\n{listed}\nFix the listed ranges and call submit again in this run."
                    )
                },
            }
        }
    }
}

fn map_second_reply(binding: &std::path::Path, budget: u64, text: &str) -> MapSubmit {
    let value = match map_lane::parse_submit_text(text) {
        Ok(value) => value,
        Err(_) => {
            return MapSubmit::Retry {
                feedback: String::new(),
            }
        }
    };
    let items = match map_lane::decode_submit(&value) {
        Ok(items) => items,
        Err(_) => {
            return MapSubmit::Retry {
                feedback: String::new(),
            }
        }
    };
    let (answer, _) = map_lane::render_second_submit(binding, &items, budget);
    MapSubmit::Accepted(answer)
}

#[cfg(test)]
mod tests;
