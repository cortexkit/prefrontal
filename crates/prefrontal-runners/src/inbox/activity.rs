//! Recover unknown head activity from the host's existing status read when
//! the inbox has work whose other delivery holds have ended. No activity from
//! a previous core boot is trusted.
//! Pending wake items also refresh known activity so a busy-to-idle transition
//! can release them without a separate host event. Aged scheduler busy notes
//! also force a bounded refresh for notices that may join, but not start, a turn.
//! OpenCode's successful directory-scoped status map omits idle sessions. Only
//! a failed status read needs the transcript fallback. Pi heads are not probed:
//! the scheduler sends their wakes as steers, which Pi applies to a running turn
//! or starts as a new turn when the session is idle.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use cortexkit_role_agent_inbox::post::Attention;
use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart, TranscriptOrder};
use prefrontal_core::manager::{CanonicalStatus, TerminalKind};
use prefrontal_core_store::address_value_session;
use prefrontal_core_store::inbox::{InboxItem, InboxResidence, InboxTarget};
use prefrontal_core_store::AlfonsoCoreStore;

use super::scheduler::{HoldLogs, InboxError, Readiness};
use crate::session_activity::{SessionActivity, SessionActivityTracker};

// A missed idle event must not leave ride-only work relying on the head's next
// turn. Recheck scheduler busy notes at least once a minute, without removing
// the normal backoff for heads with no recorded busy wait.
const BUSY_NOTE_REFRESH_INTERVAL_MS: i64 = 60_000;

pub type ProbeAdmission<'a> =
    dyn Fn(&InboxItem, i64) -> Result<Readiness, InboxError> + Send + Sync + 'a;

fn admitted_due<'a>(
    items: &'a [InboxItem],
    now: i64,
    admission: &ProbeAdmission<'_>,
) -> Result<Vec<&'a InboxItem>, InboxError> {
    let mut due = Vec::new();
    for item in items {
        if i128::from(item.notice.deliver_after_ms.unwrap_or(0)) <= i128::from(now)
            && item
                .notice
                .expires_at_ms
                .is_none_or(|at| i128::from(at) > i128::from(now))
            && admission(item, now)? == Readiness::Ready
        {
            due.push(item);
        }
    }
    Ok(due)
}

#[derive(Debug, Clone)]
pub enum TranscriptReadError {
    /// The host explicitly reported that the bound session does not exist.
    SessionMissing,
    /// Transport, timeout, unsupported, and unreadable replies prove no absence.
    Unavailable(String),
}

impl From<String> for TranscriptReadError {
    fn from(error: String) -> Self {
        Self::Unavailable(error)
    }
}

impl From<&str> for TranscriptReadError {
    fn from(error: &str) -> Self {
        Self::Unavailable(error.into())
    }
}

#[async_trait]
pub trait HeadActivityReader: Send + Sync {
    /// Read the bound session on its owning server, scoped to its directory.
    /// Idle requires positive evidence; an unsupported or ambiguous reply is
    /// unknown, never permission to send a prompt.
    async fn read(&self, residence: &InboxResidence) -> Result<HeadActivityReading, String>;

    /// Read the bound OpenCode session's recent canonical transcript. Asked
    /// only after the status read failed. Readers
    /// without a transcript path keep the default, which leaves the head
    /// unknown. Only a definite host not-found reply is `SessionMissing`.
    async fn read_transcript(
        &self,
        _residence: &InboxResidence,
    ) -> Result<Vec<CanonicalMessage>, TranscriptReadError> {
        Err("host transcript read unsupported".into())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeadActivityReading {
    Idle,
    Busy,
    Unknown,
}

impl From<Option<CanonicalStatus>> for HeadActivityReading {
    fn from(status: Option<CanonicalStatus>) -> Self {
        match status {
            Some(
                CanonicalStatus::Idle
                | CanonicalStatus::Terminal {
                    kind: TerminalKind::Interrupted,
                },
            ) => Self::Idle,
            Some(CanonicalStatus::Active) => Self::Busy,
            _ => Self::Unknown,
        }
    }
}

/// Whether a transcript shows a finished turn: its newest message is an
/// ordinary assistant message the host marked completed, ending with a turn
/// end or an error. This fallback is used only when the status read failed.
/// A user message, an unfinished assistant message, a step that ended in tool calls, or a
/// compaction message all leave activity unknown, because the session may be
/// starting or continuing a turn.
pub fn transcript_shows_idle(messages: &[CanonicalMessage]) -> bool {
    let Some(newest) = TranscriptOrder::oldest_first(messages).pop() else {
        return false;
    };
    newest.role == "assistant"
        && !newest.is_compaction
        && newest.completed_at.is_some()
        && (newest.error.is_some()
            || newest
                .parts
                .iter()
                .any(|part| matches!(part, CanonicalPart::TurnEnd { .. })))
}

#[derive(Default)]
struct Probe {
    address: String,
    epoch: i64,
    failures: u32,
    next_at_ms: i64,
    last_at_ms: Option<i64>,
    reason: String,
    /// Newest wake-capable item seen: a newer arrival forces a current probe
    /// even inside the normal poll interval.
    active_seq: i64,
}
prefrontal_core::held_bytes!(Probe { address, reason });

/// Shared across scheduler passes so failed reads back off and each held target
/// produces only one diagnostic during a core boot.
#[derive(Default)]
pub struct ActivityRecovery {
    pub(super) scheduler_pass: Arc<tokio::sync::Mutex<Option<super::scheduler::CompletedPass>>>,
    refresh_lock: tokio::sync::Mutex<()>,
    probes: Mutex<HashMap<String, Probe>>,
    pub(super) hold_logs: HoldLogs,
    pub(super) account_gate: std::sync::OnceLock<Arc<super::account_gate::AccountGate>>,
}

impl ActivityRecovery {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("inbox.probes", &self.probes);
    }
}

impl ActivityRecovery {
    /// Probe state is process-local; only currently due pending targets keep
    /// their clock armed. A delivered target must not leave a polling timer.
    pub fn next_action_at(
        &self,
        store: &AlfonsoCoreStore,
        tracker: &SessionActivityTracker,
        now: i64,
        admission: &ProbeAdmission<'_>,
    ) -> Result<Option<i64>, InboxError> {
        let mut next = None;
        for target in store.inbox_native_activity_targets()? {
            let InboxTarget::Head(ref head) = target else {
                continue;
            };
            let items = store.inbox_pending_items_shared(&target)?;
            let due = admitted_due(&items, now, admission)?;
            if due.is_empty() {
                continue;
            }
            let Some(residence) = store.inbox_target_residence(&target)? else {
                continue;
            };
            if residence.harness != "opencode" {
                continue;
            }
            let active = due.iter().any(|item| {
                item.family == "peer_message" || item.notice.attention == Attention::Wake
            });
            let unknown = address_value_session(&residence.address)
                .is_some_and(|session| tracker.get(session.as_str()).is_none());
            let busy = store
                .inbox_head_busy_note_since(&target, residence.epoch)?
                .is_some();
            if !(active || unknown || busy) {
                continue;
            }
            if let Some(probe) = self.probes.lock().expect("inbox probes poisoned").get(head) {
                let at = if active || unknown {
                    probe.next_at_ms
                } else {
                    probe.next_at_ms.max(probe.last_at_ms.map_or(now, |last| {
                        last.saturating_add(BUSY_NOTE_REFRESH_INTERVAL_MS)
                    }))
                };
                next = next.into_iter().chain(Some(at.max(now))).min();
            }
        }
        Ok(next)
    }

    pub(super) fn has_timed_probe(&self, now_ms: i64, through_ms: i64) -> bool {
        self.probes
            .lock()
            .expect("inbox probes poisoned")
            .values()
            .any(|probe| {
                let crosses = |at| at > now_ms && at <= through_ms;
                crosses(probe.next_at_ms)
                    || probe.last_at_ms.is_some_and(|last| {
                        crosses(last.saturating_add(BUSY_NOTE_REFRESH_INTERVAL_MS))
                    })
            })
    }

    /// Low-level activity recovery without delivery-policy admission. The
    /// inbox scheduler uses `refresh_admitted` so held deliveries do not poll.
    pub async fn refresh(
        &self,
        store: &AlfonsoCoreStore,
        tracker: &SessionActivityTracker,
        reader: &dyn HeadActivityReader,
        now_ms: i64,
    ) -> Result<usize, InboxError> {
        self.refresh_admitted(store, tracker, reader, now_ms, &|_, _| Ok(Readiness::Ready))
            .await
    }

    /// The delivery owner supplies the same admission rules used by selection.
    /// A quiet, muted, paused, DND-held or backed-off item cannot keep a host
    /// activity timer armed merely because it remains pending.
    pub async fn refresh_admitted(
        &self,
        store: &AlfonsoCoreStore,
        tracker: &SessionActivityTracker,
        reader: &dyn HeadActivityReader,
        now_ms: i64,
        admission: &ProbeAdmission<'_>,
    ) -> Result<usize, InboxError> {
        let _refresh = self.refresh_lock.lock().await;
        let mut warnings = 0;
        let targets = store.inbox_native_activity_targets()?;
        self.retain_pending_probes(&targets);
        for target in targets {
            let InboxTarget::Head(ref head) = target else {
                continue;
            };
            let items = store.inbox_pending_items_shared(&target)?;
            let due = admitted_due(&items, now_ms, admission)?;
            if due.is_empty() {
                continue;
            }
            let Some(residence) = store
                .inbox_target_residence(&target)?
                .filter(|residence| residence.harness == "opencode")
            else {
                continue;
            };
            let busy_note_since = store.inbox_head_busy_note_since(&target, residence.epoch)?;
            let refresh_busy = busy_note_since
                .is_some_and(|since| now_ms.saturating_sub(since) >= BUSY_NOTE_REFRESH_INTERVAL_MS);
            let mut session_missing =
                store.inbox_reconcile_head_session(&target, &residence, None, now_ms)?;
            // A queued OpenCode user prompt needs no activity probe. Send it
            // first; pending notices can recover activity on a later pass.
            if !session_missing && due.iter().any(|item| item.is_user_turn()) {
                // No probe runs while the prompt waits, so no probe clock may
                // stay armed for it: `next_action_at` would report the old,
                // elapsed clock as due now and the owner would run back to back.
                self.probes
                    .lock()
                    .expect("inbox probes poisoned")
                    .remove(head);
                continue;
            }
            // The address was resolved when the target was created; the claim
            // layer enforces liveness, so a blank session only skips the probe.
            let Some(session) = address_value_session(&residence.address) else {
                continue;
            };
            let peer_seq = due
                .iter()
                .filter(|item| item.family == "peer_message")
                .map(|item| item.insert_seq)
                .max()
                .unwrap_or(0);
            // Any due item that can open a delivery refreshes known activity,
            // not only peers: a due wake-capable item from any family can be
            // held behind a busy head, and the busy-to-idle transition must
            // release each of them without waiting for that head's next turn.
            // Ride-only and silent items normally wait for another delivery;
            // an aged busy note also probes so it cannot outlive the turn.
            let wake_seq = due
                .iter()
                .filter(|item| item.notice.attention == Attention::Wake)
                .map(|item| item.insert_seq)
                .max()
                .unwrap_or(0);
            let active_seq = peer_seq.max(wake_seq);
            let refresh_peer = peer_seq > 0;
            let refresh_active = active_seq > 0;
            if tracker.get(session.as_str()).is_some()
                && !refresh_active
                && !refresh_busy
                && !session_missing
            {
                self.probes
                    .lock()
                    .expect("inbox probes poisoned")
                    .remove(head);
                continue;
            }
            let reason = {
                let address = residence.address.to_string();
                let mut reason;
                let should_probe = {
                    let mut probes = self.probes.lock().expect("inbox probes poisoned");
                    let probe = probes.entry(head.clone()).or_default();
                    if probe.address != address || probe.epoch != residence.epoch {
                        *probe = Probe {
                            address,
                            epoch: residence.epoch,
                            ..Probe::default()
                        };
                    }
                    reason = probe.reason.clone();
                    // A newly accepted wake item needs a current probe even if an
                    // earlier item was checked within the normal poll interval.
                    let busy_probe_due = refresh_busy
                        && probe.last_at_ms.is_none_or(|last| {
                            now_ms.saturating_sub(last) >= BUSY_NOTE_REFRESH_INTERVAL_MS
                        });
                    if now_ms < probe.next_at_ms
                        && active_seq <= probe.active_seq
                        && !busy_probe_due
                    {
                        false
                    } else {
                        // Reserve the read before awaiting, including against another pass.
                        probe.next_at_ms = now_ms.saturating_add(5_000);
                        probe.last_at_ms = Some(now_ms);
                        probe.active_seq = active_seq;
                        probe.reason = "host status read in progress".into();
                        true
                    }
                };
                if should_probe {
                    let started = std::time::Instant::now();
                    let probe = tracker.begin_probe(session.as_str());
                    let status = tokio::time::timeout(
                        std::time::Duration::from_secs(2),
                        reader.read(&residence),
                    )
                    .await
                    .unwrap_or_else(|_| Err("host status read timed out after 2s".into()));
                    // OpenCode omits idle sessions from a successful status
                    // map. Reading a large transcript in that case can time
                    // out forever and strand an otherwise deliverable wake.
                    let transcript = if status.is_err() {
                        Some(
                            tokio::time::timeout(
                                std::time::Duration::from_secs(5),
                                reader.read_transcript(&residence),
                            )
                            .await
                            .unwrap_or_else(|_| {
                                Err("host transcript read timed out after 5s".into())
                            }),
                        )
                    } else {
                        None
                    };
                    if store.inbox_target_residence(&target)?.as_ref() != Some(&residence) {
                        continue;
                    }
                    let missing =
                        matches!(&transcript, Some(Err(TranscriptReadError::SessionMissing)));
                    let present = matches!(
                        &status,
                        Ok(HeadActivityReading::Idle | HeadActivityReading::Busy)
                    ) || matches!(&transcript, Some(Ok(_)));
                    if missing || present {
                        session_missing = store.inbox_reconcile_head_session(
                            &target,
                            &residence,
                            Some(missing),
                            now_ms,
                        )?;
                    }
                    let transcript_idle = matches!(
                        &transcript,
                        Some(Ok(messages)) if transcript_shows_idle(messages)
                    );
                    let activity = match &status {
                        Ok(HeadActivityReading::Idle) => Some(SessionActivity::Idle),
                        Ok(HeadActivityReading::Busy) => Some(SessionActivity::Busy),
                        Err(_) if transcript_idle => Some(SessionActivity::Idle),
                        _ => None,
                    };
                    reason = match &status {
                        Ok(status) => {
                            format!("host status did not establish activity: {status:?}")
                        }
                        Err(error) => match &transcript {
                            Some(Err(TranscriptReadError::SessionMissing)) =>
                                "host confirmed the target session is missing".into(),
                            Some(Err(TranscriptReadError::Unavailable(transcript_error))) => format!(
                                "host status read failed: {error}; transcript read failed: {transcript_error}"
                            ),
                            _ => format!("host status read failed: {error}; transcript shows no finished turn"),
                        },
                    };
                    // Peers keep the established fail-closed rule: a failed read
                    // clears known activity to unknown rather than delivering on
                    // a stale idle reading. A confirmed-missing session clears
                    // the same way so its wait ends instead of stranding. A
                    // successful read that leaves an aged busy wait unknown
                    // likewise invalidates the old turn, but grants no idle
                    // permission to deliver.
                    if refresh_peer || missing || (refresh_busy && status.is_ok()) {
                        probe.refresh(activity, now_ms);
                    } else if refresh_active || refresh_busy {
                        // Any other due wake item refreshes known activity so a
                        // busy-to-idle transition can release it without waiting
                        // for that head's next turn. A failed read proves nothing
                        // either way: without the missing flag there is nothing
                        // to clear to, and it must never wipe activity a host
                        // event already established.
                        if let Some(activity) = activity {
                            probe.refresh(Some(activity), now_ms);
                        }
                    } else if let Some(activity) = activity {
                        probe.restore_if_unknown(activity, now_ms);
                        reason = "host status superseded by a newer session observation".into();
                    }
                    // Busy notes describe core's own turn observation, not a
                    // host refusal. Idle or unknown activity ends that note even
                    // when ride-only work cannot make a claim. A newer busy
                    // lifecycle event still wins over the probe.
                    if !matches!(
                        tracker.get(session.as_str()),
                        Some((SessionActivity::Busy, _))
                    ) {
                        store.inbox_clear_head_busy_notes(&target, residence.epoch)?;
                    }
                    let mut probes = self.probes.lock().expect("inbox probes poisoned");
                    let probe = probes.get_mut(head).expect("reserved inbox probe");
                    probe.failures = if activity.is_some() {
                        0
                    } else {
                        probe.failures.saturating_add(1)
                    };
                    let delay = (5_000_i64 * (1_i64 << probe.failures.saturating_sub(1).min(6)))
                        .min(300_000);
                    // A slow status read plus transcript fallback can outlast the
                    // first delay, which would leave the clock already elapsed at
                    // pass end; keep it at least a second past the reads.
                    let elapsed = i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX);
                    probe.next_at_ms =
                        now_ms.saturating_add(delay.max(elapsed.saturating_add(1_000)));
                    probe.reason = reason.clone();
                }
                reason
            };
            if session_missing || tracker.get(session.as_str()).is_some() {
                continue;
            }
            warnings += usize::from(
                self.hold_logs
                    .log(&target, &format!("activity_unknown: {reason}")),
            );
        }
        Ok(warnings)
    }

    fn retain_pending_probes(&self, targets: &[InboxTarget]) {
        let heads: std::collections::HashSet<_> = targets
            .iter()
            .filter_map(|target| match target {
                InboxTarget::Head(head) => Some(head.as_str()),
                InboxTarget::Worker(_) => None,
            })
            .collect();
        self.probes
            .lock()
            .expect("inbox probes poisoned")
            .retain(|head, _| heads.contains(head.as_str()));
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn retired_inbox_targets_release_activity_probes() {
        let recovery = ActivityRecovery::default();
        let live = InboxTarget::Head("still-pending".into());
        recovery
            .probes
            .lock()
            .unwrap()
            .insert("still-pending".into(), Probe::default());
        let baseline = recovery.probes.lock().unwrap().len();
        for generation in 0..64 {
            let head = format!("head-{generation}");
            recovery
                .probes
                .lock()
                .unwrap()
                .insert(head.clone(), Probe::default());
            recovery.retain_pending_probes(&[live.clone(), InboxTarget::Head(head)]);
            assert_eq!(recovery.probes.lock().unwrap().len(), baseline + 1);
            recovery.retain_pending_probes(std::slice::from_ref(&live));
            assert_eq!(recovery.probes.lock().unwrap().len(), baseline);
        }
    }

    #[test]
    fn coalescing_window_keeps_activity_poll_and_busy_refresh_deadlines() {
        let recovery = super::ActivityRecovery::default();
        recovery.probes.lock().unwrap().insert(
            "head".into(),
            super::Probe {
                next_at_ms: 5_010,
                last_at_ms: Some(10),
                ..Default::default()
            },
        );
        assert!(!recovery.has_timed_probe(3_009, 5_009));
        assert!(recovery.has_timed_probe(3_010, 5_010));
        assert!(!recovery.has_timed_probe(5_010, 7_010));
        assert!(recovery.has_timed_probe(60_009, 60_010));
        assert!(!recovery.has_timed_probe(60_010, 62_010));
    }

    use super::*;
    use std::sync::Arc;

    struct ScriptedReader {
        status: Mutex<Option<CanonicalStatus>>,
        fail: Mutex<bool>,
    }

    #[async_trait::async_trait]
    impl HeadActivityReader for ScriptedReader {
        async fn read(&self, _residence: &InboxResidence) -> Result<HeadActivityReading, String> {
            if *self.fail.lock().expect("flag poisoned") {
                return Err("no host channel".into());
            }
            Ok(self.status.lock().expect("reader poisoned").clone().into())
        }
    }

    fn status_event(
        session: &str,
        state: &str,
    ) -> prefrontal_core::manager::canonical::CanonicalEvent {
        serde_json::from_value(serde_json::json!({
            "type": "session_status",
            "sessionID": session,
            "status": {"state": state},
        }))
        .expect("fixture status decodes")
    }

    /// A busy-known head with a pending wake item that is not a peer message
    /// still gets its activity re-probed: the idle reading ends the busy wait
    /// instead of stranding the item behind a turn that already ended.
    #[tokio::test]
    async fn busy_known_wake_item_without_peers_refreshes_to_idle() {
        let dir = prefrontal_core_store::ScratchDir::new("activity-refresh-wake");
        let descriptor = prefrontal_core_store::dev_descriptor(
            "activity-refresh-wake",
            dir.join("store.db").to_string_lossy(),
        );
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&descriptor)
                .expect("open a migrated store")
                .with_test_scratch(dir),
        );
        store
            .register_inbox_test_head("agent_act", "opencode", "ses_act")
            .unwrap();
        let now = 20_000_000;
        // The tracker already saw this head busy; without a re-probe nothing
        // would ever clear it.
        let tracker = SessionActivityTracker::default();
        tracker.observe(&status_event("ses_act", "active"), now);
        assert_eq!(
            tracker.get("ses_act").map(|(activity, _)| activity),
            Some(SessionActivity::Busy)
        );
        // A flow owner notice is wakeful, due, and not a peer message.
        let outcome = store
            .insert_owner_direct_notice_for_session(
                "ses_act",
                "owner-1".into(),
                "Watch installed.".into(),
                "flow watch".into(),
                serde_json::json!({}),
                now - 30_000,
            )
            .unwrap();
        assert!(matches!(
            outcome,
            prefrontal_core_store::inbox::CoreNoticeOutcome::Inserted { .. }
        ));
        let reader = ScriptedReader {
            status: Mutex::new(Some(CanonicalStatus::Idle)),
            fail: Mutex::new(false),
        };
        let recovery = ActivityRecovery::default();
        let warned = recovery
            .refresh(&store, &tracker, &reader, now + 1)
            .await
            .unwrap();
        assert_eq!(warned, 0);
        assert_eq!(
            tracker.get("ses_act").map(|(activity, _)| activity),
            Some(SessionActivity::Idle),
            "the idle reading refreshes known busy activity even with no peer pending"
        );
    }

    /// A failed status read proves nothing: it must never wipe activity a
    /// host event already established. Otherwise a head whose status endpoint
    /// is unreachable would lose its known-idle reading and its due wake
    /// items would stop claiming.
    #[tokio::test]
    async fn failed_probe_never_wipes_known_activity() {
        let dir = prefrontal_core_store::ScratchDir::new("activity-failed-probe");
        let descriptor = prefrontal_core_store::dev_descriptor(
            "activity-failed-probe",
            dir.join("store.db").to_string_lossy(),
        );
        let store = std::sync::Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&descriptor)
                .expect("open a migrated store")
                .with_test_scratch(dir),
        );
        store
            .register_inbox_test_head("agent_act", "opencode", "ses_act")
            .unwrap();
        let now = 20_000_000;
        let tracker = SessionActivityTracker::default();
        tracker.observe(&status_event("ses_act", "active"), now);
        tracker.observe(&status_event("ses_act", "idle"), now + 1);
        assert_eq!(
            tracker.get("ses_act").map(|(activity, _)| activity),
            Some(SessionActivity::Idle)
        );
        // A flow owner notice is wakeful, due, and not a peer message.
        let outcome = store
            .insert_owner_direct_notice_for_session(
                "ses_act",
                "owner-1".into(),
                "Watch installed.".into(),
                "flow watch".into(),
                serde_json::json!({}),
                now - 30_000,
            )
            .unwrap();
        assert!(matches!(
            outcome,
            prefrontal_core_store::inbox::CoreNoticeOutcome::Inserted { .. }
        ));
        let reader = ScriptedReader {
            status: Mutex::new(None),
            fail: Mutex::new(true),
        };
        let recovery = ActivityRecovery::default();
        // The host channel is down, so every probe fails: known idle activity
        // must survive both the first read and the retry past the backoff.
        for at in [now + 2, now + 13_000] {
            let warned = recovery
                .refresh(&store, &tracker, &reader, at)
                .await
                .unwrap();
            assert_eq!(warned, 0);
            assert_eq!(
                tracker.get("ses_act").map(|(activity, _)| activity),
                Some(SessionActivity::Idle),
                "a failed read must not wipe known activity"
            );
        }
    }
}
