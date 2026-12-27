//! Checks the catalog for held sidekick turns and starts their requests again.
//!
//! A held request has no engine and no in-flight entry, only its open item and its
//! journals. The pass claims the in-flight entry before it changes a hold or starts an
//! engine, so one request never has two of either.

use std::collections::BTreeMap;

use prefrontal_core_store::awaited_work::sidekick::SidekickRecovery;
use prefrontal_core_store::inbox::InboxTarget;

use super::*;
use crate::llm_runner_consumer::catalog_policy::{
    CatalogHint, CatalogHold, CatalogHoldState, CatalogPolicy, CatalogSurface, CatalogTrustCheck,
};
use crate::sidekick::inflight::InflightSidekick;

/// How often the pass looks again at a request it cannot act on: one with a running
/// engine, or one whose agent sleeps. It sends nothing and reads no trust record.
const RECHECK: Duration = Duration::from_secs(30);
/// How long a released turn waits before its request is opened again, when the last
/// attempt could not send it.
const REOPEN_AFTER_MS: i64 = 60_000;

/// The requests this process knows to have a held turn, with the time each was last
/// started again. Lets the pass retire one that was cancelled while nothing ran it.
#[derive(Default)]
pub(crate) struct HeldRequests {
    known: Mutex<BTreeMap<String, Option<i64>>>,
    changed: tokio::sync::Notify,
}

impl HeldRequests {
    pub(super) fn note(&self, request: &str) {
        self.known
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(request.to_owned())
            .or_default();
    }

    fn known(&self) -> BTreeMap<String, Option<i64>> {
        self.known.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn started(&self, request: &str, at: i64) {
        self.known
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(request.to_owned(), Some(at));
    }

    fn forget(&self, request: &str) {
        self.known
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(request);
    }
}

/// One held request without an engine.
struct Suspended {
    row: SidekickRecovery,
    lanes: Vec<(String, lane_resume::Journal)>,
}

impl Suspended {
    fn holds(&self) -> impl Iterator<Item = &CatalogHold> {
        self.lanes
            .iter()
            .flat_map(|(_, journal)| &journal.turns)
            .filter_map(lane_resume::Turn::pending_hold)
    }
}

/// What one look at the store found.
#[derive(Default)]
struct Scan {
    /// Requests the pass may act on.
    ready: Vec<Suspended>,
    /// An open request that is running, or whose agent sleeps or moves.
    waiting: bool,
}

impl ManagerRuntime {
    /// Wake the pass after a request with a held turn left the in-flight registry.
    pub(in super::super) fn wake_held_sidekicks(&self) {
        self.sidekick_tools.held_requests.changed.notify_one();
    }

    /// Runs until the process ends, also when no policy is composed: a request that was
    /// held earlier can still be cancelled then.
    pub(crate) async fn serve_held_sidekick_lanes(self: Arc<Self>) {
        let policy = self.catalog_policy.clone();
        let mut hints = policy.as_ref().map(|policy| policy.subscribe_hints());
        let changes = self.store.change_feed().subscribe(Some(&["awaited_work"]));
        let tools = Arc::clone(&self.sidekick_tools);
        changes.set_waker(Arc::new(move || tools.held_requests.changed.notify_one()));
        loop {
            let hint = hints.as_mut().and_then(|hints| *hints.borrow_and_update());
            let _ = changes.take();
            let next = self
                .run_cadence_pass("held_sidekick_lanes", self.check_held_sidekick_lanes(hint))
                .await
                .flatten();
            let delay = next.map(|at| {
                let now = policy
                    .as_ref()
                    .map_or_else(now_ms, |policy| policy.now_ms());
                Duration::from_millis(u64::try_from(at.saturating_sub(now)).unwrap_or(0))
                    .max(Duration::from_millis(250))
            });
            tokio::select! {
                () = async {
                    match delay {
                        Some(delay) => tokio::time::sleep(delay).await,
                        None => std::future::pending().await,
                    }
                } => {}
                () = self.sidekick_tools.held_requests.changed.notified() => {}
                changed = async {
                    match &mut hints {
                        Some(hints) => hints.changed().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if changed.is_err() {
                        hints = None;
                    }
                }
            }
        }
    }

    /// Retire held turns whose request ended, check the catalog for the others that are
    /// due, and start each request with a released turn. Returns when to look again.
    pub(crate) async fn check_held_sidekick_lanes(
        self: &Arc<Self>,
        hint: Option<CatalogHint>,
    ) -> Option<i64> {
        let runtime = Arc::clone(self);
        let scan = match tokio::task::spawn_blocking(move || runtime.scan_held_sidekicks()).await {
            Ok(Ok(scan)) => scan,
            Ok(Err(error)) => {
                tracing::warn!(%error, "held sidekick turns could not be read");
                return Some(self.held_clock().saturating_add(RECHECK.as_millis() as i64));
            }
            Err(error) => {
                tracing::warn!(%error, "the held sidekick scan stopped");
                return Some(self.held_clock().saturating_add(RECHECK.as_millis() as i64));
            }
        };
        let recheck = scan
            .waiting
            .then(|| self.held_clock().saturating_add(RECHECK.as_millis() as i64));
        let Some(policy) = self.catalog_policy.clone() else {
            return recheck;
        };
        let holds: Vec<&CatalogHold> = scan.ready.iter().flat_map(Suspended::holds).collect();
        let check = policy.check_batch(&holds, hint).await;
        let mut next = recheck;
        for request in scan.ready {
            let runtime = Arc::clone(self);
            let (policy, check) = (Arc::clone(&policy), check.clone());
            let handle = tokio::runtime::Handle::current();
            let due = tokio::task::spawn_blocking(move || {
                runtime.advance_held_sidekick(&handle, &policy, check.as_ref(), request)
            })
            .await
            .unwrap_or_else(|error| Err(error.to_string()));
            let due = due.unwrap_or_else(|error| {
                tracing::warn!(%error, "a held sidekick request could not be checked");
                Some(self.held_clock().saturating_add(RECHECK.as_millis() as i64))
            });
            next = next.into_iter().chain(due).min();
        }
        next
    }

    fn held_clock(&self) -> i64 {
        self.catalog_policy
            .as_ref()
            .map_or_else(now_ms, |policy| policy.now_ms())
    }

    fn scan_held_sidekicks(&self) -> Result<Scan, String> {
        let known = self.sidekick_tools.held_requests.known();
        if self.catalog_policy.is_none() && known.is_empty() {
            return Ok(Scan::default());
        }
        let open = self
            .store
            .sidekick_items_to_recover()
            .map_err(|error| error.to_string())?;
        for request in known.into_keys() {
            if !self.sidekick_inflight.contains(&request)
                && !open.iter().any(|row| row.key == request)
            {
                self.retire_held_sidekick(&request)?;
                self.sidekick_tools.held_requests.forget(&request);
            }
        }
        let mut scan = Scan::default();
        for row in open {
            if self.sidekick_inflight.contains(&row.key) {
                scan.waiting = true;
                continue;
            }
            let request = Suspended {
                lanes: self.held_lanes_of(&row.key)?,
                row,
            };
            if request.holds().next().is_none() {
                continue;
            }
            self.sidekick_tools.held_requests.note(&request.row.key);
            if self.held_sidekick_owner_is_away(&request.row.key, request.row.session.as_deref())? {
                scan.waiting = true;
                continue;
            }
            scan.ready.push(request);
        }
        Ok(scan)
    }

    /// The journals of a request that still have a turn to send, one per unanswered task.
    fn held_lanes_of(&self, request: &str) -> Result<Vec<(String, lane_resume::Journal)>, String> {
        let recovery = lane_resume::Recovery::load(&self.store, request)?;
        let mut held = Vec::new();
        for (session, journal) in recovery.journals {
            if !journal
                .turns
                .iter()
                .any(|turn| turn.pending_hold().is_some())
            {
                continue;
            }
            let task = journal
                .slot
                .split(' ')
                .nth(1)
                .and_then(|task| task.parse::<u32>().ok());
            let answered = match task {
                Some(task) => self
                    .store
                    .sidekick_lane_answer(request, task)
                    .map_err(|error| error.to_string())?
                    .is_some(),
                None => false,
            };
            if !answered {
                held.push((session, journal));
            }
        }
        Ok(held)
    }

    /// Whether the agent that asked is asleep or moving. A worker's own research goes on,
    /// as its messages do.
    pub(super) fn held_sidekick_owner_is_away(
        &self,
        request: &str,
        session: Option<&str>,
    ) -> Result<bool, String> {
        let Some(session) = session else {
            return Ok(true);
        };
        if request.starts_with("sk_worker_") {
            return Ok(false);
        }
        let Some(agent) = worker_role::reader_agent_checked(self.store.as_ref(), session)? else {
            return Ok(false);
        };
        let owner = InboxTarget::Head(agent);
        let asleep = self
            .store
            .inbox_dnd_hold(&owner)
            .and_then(|hold| Ok(hold.is_active() || self.store.inbox_move_hold_active(&owner)?));
        asleep.map_err(|error| error.to_string())
    }

    /// Apply one trust answer to a request's holds, and start the request if one of them
    /// may send. Returns when the request needs another look.
    fn advance_held_sidekick(
        self: &Arc<Self>,
        handle: &tokio::runtime::Handle,
        policy: &Arc<CatalogPolicy>,
        check: Option<&CatalogTrustCheck>,
        seen: Suspended,
    ) -> Result<Option<i64>, String> {
        let now = policy.now_ms();
        let id = seen.row.key.clone();
        let changes = |hold: &CatalogHold| {
            check.is_some_and(|check| {
                policy.apply_check(&mut hold.clone(), check, CatalogSurface::Lane)
            })
        };
        let sendable = |hold: &CatalogHold| {
            hold.state() == CatalogHoldState::Released
                && (hold.active_send().is_some() || policy.can_dispatch(hold, CatalogSurface::Lane))
        };
        let reopen_at = self
            .sidekick_tools
            .held_requests
            .known()
            .get(&id)
            .copied()
            .flatten()
            .map_or(now, |at| at.saturating_add(REOPEN_AFTER_MS));
        let next = |holds: &mut dyn Iterator<Item = &CatalogHold>| {
            holds
                .filter_map(|hold| match hold.state() {
                    CatalogHoldState::Waiting => hold.next_check_at_ms(),
                    _ => sendable(hold).then(|| reopen_at.max(now + 1_000)),
                })
                .min()
        };
        if !seen.holds().any(changes) && !(reopen_at <= now && seen.holds().any(sendable)) {
            return Ok(next(&mut seen.holds()));
        }
        let (Some(request), Some(directory), Some(session)) = (
            seen.row
                .request_json
                .as_deref()
                .and_then(crate::manager_runtime::sidekick_tool::review_inputs::decode_recovery),
            seen.row.caller_directory.clone(),
            seen.row.session.clone(),
        ) else {
            return Ok(None);
        };
        let Ok(cancellation) = self.sidekick_inflight.begin_resumed_detached(
            InflightSidekick {
                caller_session: session.clone(),
                caller_harness: seen.row.harness.clone(),
                detached: true,
                call_key: None,
                stopped: false,
                request_json: seen.row.request_json.clone(),
                caller_directory: Some(directory.clone()),
            },
            &id,
        ) else {
            return Ok(Some(now.saturating_add(RECHECK.as_millis() as i64)));
        };
        // From here on this request has an owner; every way out starts it or lets it go.
        let advanced = (|| {
            if !self
                .store
                .resume_sidekick_item(&id)
                .map_err(|error| error.to_string())?
            {
                return Ok(None);
            }
            let mut lanes = self.held_lanes_of(&id)?;
            let mut released = false;
            for (session, journal) in &mut lanes {
                let mut changed = false;
                for hold in journal.turns.iter_mut().filter_map(|turn| {
                    turn.pending_hold()?;
                    turn.catalog.as_mut()?.hold.as_mut()
                }) {
                    // The answer was read for the hold as the scan saw it.
                    let current = seen
                        .holds()
                        .any(|old| old.id == hold.id && old.revision() == hold.revision());
                    if let Some(check) = check.filter(|_| current) {
                        let was_released = hold.state() == CatalogHoldState::Released;
                        changed |= policy.apply_check(hold, check, CatalogSurface::Lane);
                        released |= !was_released && sendable(hold);
                    }
                    released |= reopen_at <= now && sendable(hold);
                }
                if changed {
                    self.store
                        .save_sidekick_lane_journal(
                            &id,
                            session,
                            &serde_json::to_string(journal).expect("lane journal serializes"),
                            false,
                        )
                        .map_err(|error| error.to_string())?;
                }
            }
            let due = next(
                &mut lanes
                    .iter()
                    .flat_map(|(_, journal)| &journal.turns)
                    .filter_map(lane_resume::Turn::pending_hold),
            );
            Ok::<_, String>(Some((released, due)))
        })();
        match advanced {
            Ok(Some((true, _))) => {
                self.sidekick_tools.held_requests.started(&id, now);
                handle.spawn(Arc::clone(self).rerun_detached_sidekick(
                    id,
                    session,
                    request,
                    PathBuf::from(directory),
                    cancellation,
                    true,
                ));
                // The engine wakes the pass when it ends.
                Ok(None)
            }
            Ok(Some((false, due))) => {
                let _ = self.sidekick_inflight.settle(&id);
                Ok(due)
            }
            // The request ended meanwhile; the next pass retires its turns.
            Ok(None) => {
                let _ = self.sidekick_inflight.settle(&id);
                Ok(Some(now))
            }
            Err(error) => {
                let _ = self.sidekick_inflight.settle(&id);
                Err(error)
            }
        }
    }

    /// Give up the held turns of a request that ended while nothing ran it, and end what
    /// their sessions kept open. Nothing is sent.
    fn retire_held_sidekick(&self, request: &str) -> Result<(), String> {
        let now = now_ms();
        let mut retired = false;
        for (session, mut journal) in self.held_lanes_of(request)? {
            for turn in &mut journal.turns {
                if turn.pending_hold().is_some() {
                    turn.reply = Some(Err(cancelled_error()));
                }
            }
            self.store
                .save_sidekick_lane_journal(
                    request,
                    &session,
                    &serde_json::to_string(&journal).expect("lane journal serializes"),
                    false,
                )
                .map_err(|error| error.to_string())?;
            retired = true;
            session_scope::end_held(&self.store, &session);
            let placement = journal
                .route
                .runner
                .as_ref()
                .map(|runner| runner.placement())
                .unwrap_or_default();
            crate::runner_session_release::record_placed_releases(
                &self.store,
                &[(
                    journal.root.to_string_lossy().into_owned(),
                    session.clone(),
                    placement,
                )],
                prefrontal_core_store::runner_session_release::reason::REQUEST_FINISHED,
                now,
            )
            .map_err(|error| error.to_string())?;
            crate::entorhinal_session_sync::mark_run_finished(self.store.as_ref(), &session, now);
            if let Some(decision) = &journal.route.decision_id {
                crate::routing_report::enqueue_outcome(
                    &self.store,
                    decision,
                    &format!("settlement:{request}"),
                    request,
                    RouteOutcome::Interrupted,
                    None,
                    None,
                    now,
                    false,
                )?;
            }
        }
        if retired {
            self.store
                .finish_agent_sidekick_work(request, "cancelled", now)
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    }
}
