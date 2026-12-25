use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::borrow::Borrow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Bound;
use std::sync::Mutex;

use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_state::{parse_state_token, CanonicalTaskState};

/// Whether a task row is finished as far as the working set is concerned.
///
/// This must match the filter the store's `list_non_terminal_tasks` query
/// applies (`recovery_state != 'terminal'` and a task state outside the four
/// terminal lifecycle states), because memory is meant to hold exactly the rows
/// that query returns. A wider or narrower test here would make every
/// reconcile pass report the difference as a divergence. Every add/remove
/// decision in this file goes through this one predicate.
fn is_terminal(recovery_state: &str, task_state: Option<&str>) -> bool {
    recovery_state == "terminal"
        || task_state
            .and_then(parse_state_token)
            .is_some_and(CanonicalTaskState::is_terminal)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkingSetEntry {
    pub task_id: String,
    pub task_state: Option<String>,
    pub recovery_state: String,
    pub session_id: Option<String>,
    pub owner_provider_id: Option<String>,
}
prefrontal_core::held_bytes!(WorkingSetEntry {
    task_id,
    task_state,
    recovery_state,
    session_id,
    owner_provider_id
});

impl WorkingSetEntry {
    pub fn from_record(task: &ManagerTaskRecord) -> Self {
        Self {
            task_id: task.background_task_id.clone(),
            task_state: task.task_state.clone(),
            recovery_state: task.recovery_state.clone(),
            session_id: task.session_id.clone(),
            owner_provider_id: task.owner_provider_id.clone(),
        }
    }
    /// Requiring the task state to be exactly `running` already excludes the
    /// `detached_*` states, so they need no separate check.
    pub fn can_be_status_polled(&self) -> bool {
        self.recovery_state != "terminal"
            && self.task_state.as_deref() == Some("running")
            && self.session_id.as_deref().is_some_and(|s| !s.is_empty())
    }
}

/// Render the compared values before a reconcile repairs memory. Keeping the
/// pass kind and both values in the health detail and log makes a stale
/// in-memory entry distinguishable from a lifecycle write racing the store read.
fn divergence_detail(
    id: &str,
    kind: &str,
    pass: &str,
    memory: Option<&WorkingSetEntry>,
    store: Option<&WorkingSetEntry>,
) -> String {
    let fields = match (memory, store) {
        (Some(memory), Some(store)) => {
            let mut fields = Vec::new();
            macro_rules! compare_field {
                ($field:ident) => {
                    if memory.$field != store.$field {
                        fields.push(format!(
                            "{} store={:?} memory={:?}",
                            stringify!($field),
                            &store.$field,
                            &memory.$field
                        ));
                    }
                };
            }
            compare_field!(task_id);
            compare_field!(task_state);
            compare_field!(recovery_state);
            compare_field!(session_id);
            compare_field!(owner_provider_id);
            fields.join("; ")
        }
        (None, Some(_)) => "entry store=present memory=absent".to_owned(),
        (Some(_), None) => "entry store=absent memory=present".to_owned(),
        (None, None) => "entry store=absent memory=absent".to_owned(),
    };
    format!("task {id} ({kind}, pass={pass}, fields={fields})")
}

#[derive(Debug, Default)]
pub struct DetectionLedger {
    counted_entities: HashSet<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DivergenceSnapshot {
    /// Cumulative since boot: history for metrics, never a health driver. A
    /// creation racing the reconcile snapshot produces a one-tick divergence
    /// that the same pass repairs; a cumulative gauge would hold the module
    /// degraded forever afterwards.
    pub total: u64,
    pub latest: Option<String>,
    /// Tasks the MOST RECENT reconcile pass found diverged that were ALSO
    /// diverged in the pass before it: the live health signal.
    ///
    /// Every pass repairs memory from the store, so an ordinary lifecycle
    /// write that lands in the store before memory hears of it (a launch, a
    /// `claim_follow_up` revival of a terminal task, a finalize) shows up in
    /// exactly one pass and is gone by the next. Only a task that is diverged
    /// again after that repair means memory keeps losing track of it. Zero
    /// here means no task has stayed diverged across two consecutive passes.
    pub active: u64,
    /// Names the most recent task counted in `active`; `None` when `active`
    /// is zero. `latest` may name a one-pass transient instead.
    pub persistent: Option<String>,
}

/// Divergence bookkeeping: the published snapshot plus the per-pass task sets
/// that decide whether a divergence persisted.
#[derive(Debug, Default)]
struct DivergenceState {
    snapshot: DivergenceSnapshot,
    /// Tasks noted diverged by the pass that finished before the current one.
    previous_pass: HashSet<String>,
    /// Tasks noted diverged so far by the current pass.
    current_pass: HashSet<String>,
}

/// A point in the working set's memory-write history, taken by
/// [`NonTerminalTaskWorkingSet::write_mark`]. Take it BEFORE reading the store
/// for a reconcile pass: any task memory writes after the mark may be newer
/// than the store rows that pass compares against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteMark(u64);

/// The in-memory task map plus the bookkeeping that tells a reconcile pass
/// which tasks memory wrote after the pass read the store.
#[derive(Debug, Default)]
struct Entries {
    /// Keyed by task id and kept ordered, so `cross_check_one` can step to the
    /// next id without collecting and sorting every key on each call.
    tasks: BTreeMap<String, WorkingSetEntry>,
    /// Sequence number of the latest memory write (insert, update or removal)
    /// per task. Records a reconcile pass has already covered are dropped by
    /// that pass, so only writes newer than the latest pass's mark stay here.
    written_at: HashMap<String, u64>,
    /// Sequence number of the latest memory write to any task. Only grows.
    last_write: u64,
}
prefrontal_core::held_bytes!(entries(tasks) Entries { tasks, written_at });

impl Entries {
    fn record_write(&mut self, task_id: &str) {
        self.last_write += 1;
        self.written_at.insert(task_id.to_owned(), self.last_write);
    }
    /// Whether memory wrote this task after `mark` was taken.
    fn written_after(&self, task_id: &str, mark: WriteMark) -> bool {
        self.written_at
            .get(task_id)
            .is_some_and(|seq| *seq > mark.0)
    }
}

#[derive(Debug)]
pub struct NonTerminalTaskWorkingSet {
    entries: Mutex<Entries>,
    /// The task id `cross_check_one` checked last; the next call checks the
    /// first id after it, wrapping to the start. Tracking the id rather than a
    /// position keeps the rotation fair when tasks are added or removed
    /// between calls: no task is skipped or checked twice in one round.
    cursor: Mutex<Option<String>>,
    divergence: Mutex<DivergenceState>,
    /// Test-only: records that `note_divergence` writes into memory through
    /// `remember` before noting anything. It stands in for a lifecycle write
    /// racing a reconcile pass at the point where the pass has finished
    /// comparing memory with the store.
    #[cfg(any(test, feature = "test-support"))]
    writes_racing_divergence_notes: Mutex<Vec<ManagerTaskRecord>>,
}

impl NonTerminalTaskWorkingSet {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("work.open_tasks", &self.entries);
    }
}

impl Default for NonTerminalTaskWorkingSet {
    fn default() -> Self {
        Self {
            entries: Mutex::new(Entries::default()),
            cursor: Mutex::new(None),
            divergence: Mutex::new(DivergenceState::default()),
            #[cfg(any(test, feature = "test-support"))]
            writes_racing_divergence_notes: Mutex::new(Vec::new()),
        }
    }
}

impl NonTerminalTaskWorkingSet {
    pub fn hydrate(&self, tasks: &[ManagerTaskRecord]) {
        // Hydration starts a new daemon boot epoch; divergence health is scoped to that boot.
        *self.divergence.lock().expect("divergence state poisoned") = DivergenceState::default();
        let mut entries = self.entries.lock().expect("working set poisoned");
        entries.tasks.clear();
        entries.tasks.extend(tasks.iter().map(|t| {
            (
                t.background_task_id.clone(),
                WorkingSetEntry::from_record(t),
            )
        }));
        // Hydration reads the store as a whole, so earlier write records no
        // longer tell a pass anything. `last_write` keeps growing, so a mark
        // taken before hydration still compares correctly with later writes.
        entries.written_at.clear();
        drop(entries);
        *self.cursor.lock().expect("working set cursor poisoned") = None;
    }
    pub fn remember(&self, task: &ManagerTaskRecord) {
        if is_terminal(&task.recovery_state, task.task_state.as_deref()) {
            self.remove(&task.background_task_id);
        } else {
            let mut entries = self.entries.lock().expect("working set poisoned");
            entries.record_write(&task.background_task_id);
            entries.tasks.insert(
                task.background_task_id.clone(),
                WorkingSetEntry::from_record(task),
            );
        }
    }
    pub fn remove(&self, task_id: &str) {
        let mut entries = self.entries.lock().expect("working set poisoned");
        entries.record_write(task_id);
        entries.tasks.remove(task_id);
    }
    pub fn remove_by_session(&self, session_id: &str) {
        let mut entries = self.entries.lock().expect("working set poisoned");
        let removed = entries
            .tasks
            .iter()
            .filter(|(_, e)| e.session_id.as_deref() == Some(session_id))
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        for id in removed {
            entries.record_write(&id);
            entries.tasks.remove(&id);
        }
    }
    pub fn update_state(
        &self,
        task_id: &str,
        task_state: Option<&str>,
        recovery_state: Option<&str>,
    ) {
        let mut entries = self.entries.lock().expect("working set poisoned");
        let Some(e) = entries.tasks.get_mut(task_id) else {
            return;
        };
        if let Some(s) = task_state {
            e.task_state = Some(s.to_string());
        }
        if let Some(s) = recovery_state {
            e.recovery_state = s.to_string();
        }
        if is_terminal(&e.recovery_state, e.task_state.as_deref()) {
            entries.tasks.remove(task_id);
        }
        entries.record_write(task_id);
    }
    pub fn update_session(&self, task_id: &str, session_id: Option<&str>) {
        let mut entries = self.entries.lock().expect("working set poisoned");
        if let Some(e) = entries.tasks.get_mut(task_id) {
            e.session_id = session_id.map(str::to_owned);
            entries.record_write(task_id);
        }
    }
    pub fn update_provider(&self, task_id: &str, provider_id: Option<&str>) {
        let mut entries = self.entries.lock().expect("working set poisoned");
        if let Some(e) = entries.tasks.get_mut(task_id) {
            e.owner_provider_id = provider_id.map(str::to_owned);
            entries.record_write(task_id);
        }
    }
    pub fn status_targets(&self) -> Vec<WorkingSetEntry> {
        let mut v = self
            .entries
            .lock()
            .expect("working set poisoned")
            .tasks
            .values()
            .filter(|e| e.can_be_status_polled())
            .cloned()
            .collect::<Vec<_>>();
        v.sort_by(|a, b| a.task_id.cmp(&b.task_id));
        v
    }
    pub fn contains_current(&self, target: &WorkingSetEntry) -> bool {
        self.entries
            .lock()
            .expect("working set poisoned")
            .tasks
            .get(&target.task_id)
            .is_some_and(|e| e == target)
    }
    pub fn detached_targets(&self) -> Vec<WorkingSetEntry> {
        let mut targets = self
            .entries
            .lock()
            .expect("working set poisoned")
            .tasks
            .values()
            .filter(|entry| entry.recovery_state == "detached")
            .cloned()
            .collect::<Vec<_>>();
        targets.sort_by(|a, b| a.task_id.cmp(&b.task_id));
        targets
    }
    pub fn begin_detection(&self) -> DetectionLedger {
        DetectionLedger::default()
    }
    /// Marks the current point in memory's write history. Take the mark
    /// before reading the store rows handed to [`Self::reconcile`].
    pub fn write_mark(&self) -> WriteMark {
        WriteMark(
            self.entries
                .lock()
                .expect("working set poisoned")
                .last_write,
        )
    }
    /// Repairs memory from `durable`, the store's non-terminal rows read after
    /// `mark` was taken. A task memory wrote after `mark` is left as memory
    /// has it and is not compared: its store row may predate that write, and
    /// the next pass, with a later mark, compares it.
    pub fn reconcile(
        &self,
        mark: WriteMark,
        durable: &[impl Borrow<ManagerTaskRecord>],
        ledger: &mut DetectionLedger,
    ) {
        // Each reconcile pass opens a fresh ACTIVE window and compares its
        // divergences (including those `cross_check_one` notes later in the
        // same pass) with the previous pass's. A task diverged in both counts
        // as active: the repair between the passes did not hold. Older
        // divergences were healed by an earlier clear-and-replace below.
        {
            let mut d = self.divergence.lock().expect("divergence state poisoned");
            d.previous_pass = std::mem::take(&mut d.current_pass);
            d.snapshot.active = 0;
            d.snapshot.persistent = None;
        }
        let durable = durable
            .iter()
            .map(Borrow::borrow)
            .map(|t| {
                (
                    t.background_task_id.clone(),
                    WorkingSetEntry::from_record(t),
                )
            })
            .collect::<BTreeMap<_, _>>();
        // Compare and replace under ONE hold of the entries lock. If the lock
        // were released between the two, a `remember`, `update_state` or
        // `remove` landing in that gap would be overwritten by the replace and
        // memory would hold this pass's store copy instead of the newer write.
        // Divergences are noted after the lock is released, so the warning
        // output never runs while memory writers are blocked.
        let mut diffs = Vec::new();
        {
            let mut entries = self.entries.lock().expect("working set poisoned");
            // Writes at or before the mark happened before the store read, so
            // the store rows already reflect them.
            entries.written_at.retain(|_, seq| *seq > mark.0);
            for (id, d) in &durable {
                if entries.written_after(id, mark) {
                    continue;
                }
                match entries.tasks.get(id) {
                    None => diffs.push((
                        id.clone(),
                        divergence_detail(id, "durable-only", "full", None, Some(d)),
                    )),
                    Some(m) if m != d => diffs.push((
                        id.clone(),
                        divergence_detail(id, "mismatched", "full", Some(m), Some(d)),
                    )),
                    _ => {}
                }
            }
            for (id, memory) in entries
                .tasks
                .iter()
                .filter(|(id, _)| !durable.contains_key(*id) && !entries.written_after(id, mark))
            {
                diffs.push((
                    id.clone(),
                    divergence_detail(id, "memory-only", "full", Some(memory), None),
                ));
            }
            let mut next = durable;
            next.retain(|id, _| !entries.written_after(id, mark));
            for (id, entry) in &entries.tasks {
                if entries.written_after(id, mark) {
                    next.insert(id.clone(), entry.clone());
                }
            }
            entries.tasks = next;
        }
        for (id, detail) in diffs {
            self.note_divergence(ledger, &id, detail);
        }
    }
    pub fn cross_check_one<E, F>(&self, ledger: &mut DetectionLedger, read: F) -> Result<bool, E>
    where
        F: FnOnce(&str) -> Result<Option<ManagerTaskRecord>, E>,
    {
        // As in the full pass, the mark predates the store read. A newer memory
        // write may therefore be ahead of the row this check just read.
        let mark = self.write_mark();
        let id = {
            let entries = self.entries.lock().expect("working set poisoned");
            let mut cursor = self.cursor.lock().expect("working set cursor poisoned");
            let next = cursor
                .as_deref()
                .and_then(|last| {
                    entries
                        .tasks
                        .range::<str, _>((Bound::Excluded(last), Bound::Unbounded))
                        .next()
                })
                .or_else(|| entries.tasks.iter().next());
            let Some((id, _)) = next else {
                return Ok(false);
            };
            *cursor = Some(id.clone());
            id.clone()
        };
        let durable = read(&id)?;
        let divergence = {
            // Keep the fence check, comparison and repair under one lock. In
            // particular, do not repair after releasing it: a lifecycle write
            // landing in that gap must survive this older store observation.
            let mut entries = self.entries.lock().expect("working set poisoned");
            if entries.written_after(&id, mark) {
                None
            } else {
                let current = entries.tasks.get(&id).cloned();
                let next = durable.as_ref().map(WorkingSetEntry::from_record);
                if current == next {
                    None
                } else {
                    let kind = match (current.as_ref(), next.as_ref()) {
                        (Some(_), Some(_)) => "mismatched",
                        (None, Some(_)) => "durable-only",
                        (Some(_), None) => "memory-only",
                        (None, None) => unreachable!("equal entries returned above"),
                    };
                    let detail = divergence_detail(
                        &id,
                        kind,
                        "cross-check",
                        current.as_ref(),
                        next.as_ref(),
                    );
                    match next {
                        Some(next)
                            if is_terminal(&next.recovery_state, next.task_state.as_deref()) =>
                        {
                            entries.record_write(&id);
                            entries.tasks.remove(&id);
                        }
                        Some(next) => {
                            entries.record_write(&id);
                            entries.tasks.insert(id.clone(), next);
                        }
                        None => {
                            entries.record_write(&id);
                            entries.tasks.remove(&id);
                        }
                    }
                    Some(detail)
                }
            }
        };
        if let Some(detail) = divergence {
            self.note_divergence(ledger, &id, detail);
        }
        Ok(true)
    }
    fn note_divergence(&self, ledger: &mut DetectionLedger, id: &str, detail: String) {
        #[cfg(any(test, feature = "test-support"))]
        for task in std::mem::take(
            &mut *self
                .writes_racing_divergence_notes
                .lock()
                .expect("racing writes poisoned"),
        ) {
            self.remember(&task);
        }
        if !ledger.counted_entities.insert(id.to_string()) {
            return;
        }
        let mut d = self.divergence.lock().expect("divergence state poisoned");
        d.current_pass.insert(id.to_string());
        d.snapshot.total = d.snapshot.total.saturating_add(1);
        d.snapshot.latest = Some(detail.clone());
        if d.previous_pass.contains(id) {
            d.snapshot.active = d.snapshot.active.saturating_add(1);
            d.snapshot.persistent = Some(detail.clone());
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: memory/store divergence persisted across consecutive passes for {detail}"
            );
        } else {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: memory/store divergence detected for {detail}"
            );
        }
    }
    #[cfg(test)]
    fn entry_state_for_test(&self, task_id: &str) -> Option<String> {
        self.entries
            .lock()
            .expect("working set poisoned")
            .tasks
            .get(task_id)
            .and_then(|entry| entry.task_state.clone())
    }

    pub fn divergence_snapshot(&self) -> DivergenceSnapshot {
        self.divergence
            .lock()
            .expect("divergence state poisoned")
            .snapshot
            .clone()
    }
}

#[cfg(test)]
mod tests {
    use super::{NonTerminalTaskWorkingSet, WorkingSetEntry};
    use prefrontal_core::manager::task_record::ManagerTaskRecord;

    const NO_TASKS: [ManagerTaskRecord; 0] = [];

    fn task(id: &str, state: &str) -> ManagerTaskRecord {
        ManagerTaskRecord {
            background_task_id: id.to_owned(),
            task_state: Some(state.to_owned()),
            recovery_state: "live".to_owned(),
            session_id: Some(format!("session-{id}")),
            owner_provider_id: Some("provider-test".to_owned()),
            ..Default::default()
        }
    }

    #[test]
    fn a_repaired_divergence_clears_active_while_total_keeps_the_history() {
        // The degraded gate keys on ACTIVE (tasks still diverged after a
        // repair). Pass 1 finds a durable-only task: total counts it, active
        // does not yet (one pass is the expected transition window). Pass 2
        // sees agreement (the clear-and-replace healed memory): active stays
        // zero, while total keeps the boot's count for metrics.
        let set = NonTerminalTaskWorkingSet::default();
        set.hydrate(&[]);
        let durable = [task("racer", "running")];

        let mut first_pass = set.begin_detection();
        set.reconcile(set.write_mark(), &durable, &mut first_pass);
        assert_eq!(set.divergence_snapshot().active, 0);
        assert_eq!(set.divergence_snapshot().total, 1);

        let mut second_pass = set.begin_detection();
        set.reconcile(set.write_mark(), &durable, &mut second_pass);
        assert_eq!(
            set.divergence_snapshot().active,
            0,
            "a healed divergence must leave the active window"
        );
        assert_eq!(
            set.divergence_snapshot().total,
            1,
            "boot history is metrics, not health"
        );
    }

    /// A terminal task leaves memory; `claim_follow_up` then flips its store
    /// row back to running without telling memory, so the next pass sees it
    /// durable-only. That pass repairs memory, so the divergence lasts one pass
    /// and must not degrade health.
    #[test]
    fn a_revival_diverged_for_one_pass_does_not_degrade_health() {
        let set = NonTerminalTaskWorkingSet::default();
        let revived = task("revived", "running");
        set.hydrate(&[]);

        let mut revival_pass = set.begin_detection();
        set.reconcile(
            set.write_mark(),
            std::slice::from_ref(&revived),
            &mut revival_pass,
        );
        let snap = set.divergence_snapshot();
        assert_eq!(snap.total, 1, "the transient is still recorded as history");
        assert_eq!(
            snap.active, 0,
            "a one-pass revival window must not degrade health"
        );
        assert_eq!(snap.persistent, None);

        let mut next_pass = set.begin_detection();
        set.reconcile(
            set.write_mark(),
            std::slice::from_ref(&revived),
            &mut next_pass,
        );
        assert_eq!(set.divergence_snapshot().active, 0);
    }

    /// A task launched between the store write and the in-memory insert is
    /// durable-only for one pass; the same rule applies.
    #[test]
    fn a_launch_diverged_for_one_pass_does_not_degrade_health() {
        let set = NonTerminalTaskWorkingSet::default();
        set.hydrate(&[task("existing", "running")]);
        let durable = [task("existing", "running"), task("launched", "running")];

        let mut launch_pass = set.begin_detection();
        set.reconcile(set.write_mark(), &durable, &mut launch_pass);
        assert_eq!(set.divergence_snapshot().active, 0);
        assert_eq!(set.divergence_snapshot().total, 1);
    }

    /// A task that is diverged again in the pass right after the one that
    /// repaired it means memory keeps losing track of it: that must degrade
    /// health exactly as a single divergence used to, naming the task.
    #[test]
    fn a_divergence_persisting_past_one_pass_degrades_health_naming_the_task() {
        let set = NonTerminalTaskWorkingSet::default();
        set.hydrate(&[]);
        let stuck = task("stuck", "running");

        let mut first_pass = set.begin_detection();
        set.reconcile(
            set.write_mark(),
            std::slice::from_ref(&stuck),
            &mut first_pass,
        );
        assert_eq!(set.divergence_snapshot().active, 0);

        // Simulate memory losing the task again before the next pass.
        set.remove("stuck");
        let mut second_pass = set.begin_detection();
        set.reconcile(
            set.write_mark(),
            std::slice::from_ref(&stuck),
            &mut second_pass,
        );
        let snap = set.divergence_snapshot();
        assert_eq!(
            snap.active, 1,
            "a divergence that outlives its repair is live"
        );
        assert_eq!(
            snap.persistent.as_deref(),
            Some("task stuck (durable-only, pass=full, fields=entry store=present memory=absent)")
        );

        // Once memory stays repaired the reading clears.
        let mut third_pass = set.begin_detection();
        set.reconcile(
            set.write_mark(),
            std::slice::from_ref(&stuck),
            &mut third_pass,
        );
        assert_eq!(set.divergence_snapshot().active, 0);
        assert_eq!(set.divergence_snapshot().persistent, None);
    }

    /// Persistence is per task and per consecutive pass: two different tasks
    /// in consecutive passes, or one task in non-adjacent passes, are separate
    /// transients.
    #[test]
    fn unrelated_or_non_adjacent_transients_do_not_add_up_to_a_persistent_divergence() {
        let set = NonTerminalTaskWorkingSet::default();
        set.hydrate(&[]);
        let a = task("a", "running");
        let b = task("b", "running");

        let mut pass = set.begin_detection();
        set.reconcile(set.write_mark(), std::slice::from_ref(&a), &mut pass);
        let mut pass = set.begin_detection();
        set.reconcile(set.write_mark(), &[a.clone(), b.clone()], &mut pass);
        assert_eq!(set.divergence_snapshot().active, 0, "different tasks");

        let mut pass = set.begin_detection();
        set.reconcile(set.write_mark(), &[a.clone(), b.clone()], &mut pass);
        set.remove("a");
        let mut pass = set.begin_detection();
        set.reconcile(set.write_mark(), &[a, b], &mut pass);
        assert_eq!(
            set.divergence_snapshot().active,
            0,
            "a clean pass in between"
        );
        assert_eq!(set.divergence_snapshot().total, 3);
    }

    #[test]
    fn divergence_fixture_memory_only_counts_once_and_reconcile_removes_it() {
        let set = NonTerminalTaskWorkingSet::default();
        set.hydrate(&[task("memory_only", "running")]);
        let mut ledger = set.begin_detection();

        set.reconcile(set.write_mark(), &NO_TASKS, &mut ledger);
        set.reconcile(set.write_mark(), &NO_TASKS, &mut ledger);

        assert_eq!(set.divergence_snapshot().total, 1);
        assert!(!set.contains_current(&WorkingSetEntry::from_record(&task(
            "memory_only",
            "running",
        ))));
    }

    #[test]
    fn divergence_fixture_durable_only_counts_once_and_store_value_wins() {
        let set = NonTerminalTaskWorkingSet::default();
        set.hydrate(&[]);
        let durable = task("durable_only", "running");
        let mut ledger = set.begin_detection();

        set.reconcile(
            set.write_mark(),
            std::slice::from_ref(&durable),
            &mut ledger,
        );
        set.reconcile(
            set.write_mark(),
            std::slice::from_ref(&durable),
            &mut ledger,
        );

        assert_eq!(set.divergence_snapshot().total, 1);
        assert_eq!(set.status_targets()[0].task_id, "durable_only");
    }

    #[test]
    fn divergence_fixture_mismatch_counts_once_and_store_state_wins() {
        let set = NonTerminalTaskWorkingSet::default();
        set.hydrate(&[task("mismatch", "running")]);
        let durable = task("mismatch", "completing");
        let mut ledger = set.begin_detection();

        set.reconcile(
            set.write_mark(),
            std::slice::from_ref(&durable),
            &mut ledger,
        );
        set.reconcile(
            set.write_mark(),
            std::slice::from_ref(&durable),
            &mut ledger,
        );

        assert_eq!(set.divergence_snapshot().total, 1);
        assert_eq!(
            set.entry_state_for_test("mismatch"),
            Some("completing".to_owned())
        );
        assert_eq!(
            set.divergence_snapshot().latest.as_deref(),
            Some(
                "task mismatch (mismatched, pass=full, fields=task_state store=Some(\"completing\") memory=Some(\"running\"))"
            )
        );
    }

    #[test]
    fn clean_reconcile_is_a_zero_divergence_control() {
        let set = NonTerminalTaskWorkingSet::default();
        let clean = task("same", "running");
        set.hydrate(std::slice::from_ref(&clean));
        let mut ledger = set.begin_detection();

        set.reconcile(set.write_mark(), std::slice::from_ref(&clean), &mut ledger);

        assert_eq!(set.divergence_snapshot().total, 0);
    }

    #[test]
    fn clean_boot_hydration_resets_the_per_boot_divergence_counter() {
        let set = NonTerminalTaskWorkingSet::default();
        set.hydrate(&[task("old", "running")]);
        let mut ledger = set.begin_detection();
        set.reconcile(set.write_mark(), &NO_TASKS, &mut ledger);
        assert_eq!(set.divergence_snapshot().total, 1);

        set.hydrate(&[task("new", "running")]);

        assert_eq!(set.divergence_snapshot().total, 0);
    }

    #[test]
    fn stale_status_candidate_is_not_polled_or_revived_after_terminalization() {
        let set = NonTerminalTaskWorkingSet::default();
        let running = task("stale", "running");
        set.hydrate(std::slice::from_ref(&running));
        let snapshot = set.status_targets();
        assert_eq!(snapshot.len(), 1);

        set.remove("stale");

        assert!(!set.contains_current(&snapshot[0]));
        assert!(set.status_targets().is_empty());
    }

    struct CountingStoreShim {
        list_non_terminal_tasks_calls: usize,
    }

    impl CountingStoreShim {
        fn list_non_terminal_tasks(&mut self) -> Vec<ManagerTaskRecord> {
            self.list_non_terminal_tasks_calls += 1;
            Vec::new()
        }

        fn slow_status_targets(
            &self,
            working_set: &NonTerminalTaskWorkingSet,
        ) -> Vec<WorkingSetEntry> {
            working_set.status_targets()
        }
    }

    #[test]
    fn slow_status_tick_does_not_call_list_non_terminal_tasks() {
        let set = NonTerminalTaskWorkingSet::default();
        set.hydrate(&[task("slow", "running")]);
        let store = CountingStoreShim {
            list_non_terminal_tasks_calls: 0,
        };

        let targets = store.slow_status_targets(&set);

        assert_eq!(targets.len(), 1);
        assert_eq!(store.list_non_terminal_tasks_calls, 0);
        // Keep the shim's forbidden operation exercised by name so changing this fixture to call
        // the durable enumeration makes the assertion fail loudly.
        let _ = CountingStoreShim::list_non_terminal_tasks;
    }

    #[test]
    fn slow_status_tick_source_guard_rejects_durable_enumeration() {
        // The physical lifecycle owner carries the slow sweep body; inspect that source rather
        // than the composition-root forwarding shim so the guard follows the production code.
        let source = include_str!("task_lifecycle/service_recovery_passes.rs");
        let sweep = source
            .split("pub async fn task_lifecycle_run_status_sweep")
            .nth(1)
            .and_then(|tail| tail.split("pub async fn ").next())
            .expect("run_status_sweep source must exist");

        assert!(
            sweep.contains("self.working_set.status_targets()"),
            "slow_status_tick_source_guard: SLOW sweep must enumerate the working set"
        );
        assert!(
            !sweep.contains("list_non_terminal_tasks"),
            "slow_status_tick_source_guard: SLOW sweep must not enumerate durable tasks"
        );
    }

    /// A lifecycle write that reaches memory while a reconcile pass is between
    /// comparing memory with the store and replacing memory with the store copy
    /// must survive the pass. The racing write is injected when the pass starts
    /// noting its divergences.
    #[test]
    fn a_memory_write_racing_the_reconcile_pass_survives_the_replace() {
        let set = NonTerminalTaskWorkingSet::default();
        set.hydrate(&[task("stale_in_memory", "running")]);
        set.writes_racing_divergence_notes
            .lock()
            .unwrap()
            .push(task("launched_during_pass", "running"));
        let mut ledger = set.begin_detection();

        // The store copy lacks the memory-only task, so the pass has a
        // divergence to note, which is where the racing write lands.
        set.reconcile(set.write_mark(), &NO_TASKS, &mut ledger);

        assert_eq!(
            set.entry_state_for_test("launched_during_pass"),
            Some("running".to_owned()),
            "a write landing during the pass must not be overwritten by the store snapshot"
        );
        assert_eq!(set.entry_state_for_test("stale_in_memory"), None);
    }

    /// Memory writes that land after the pass read the store but before it
    /// reconciles (a launch, a state change, a removal) keep memory's copy for
    /// this pass instead of the older store rows, and are not counted as
    /// divergences. The next pass, with a later mark, compares them.
    #[test]
    fn memory_writes_between_the_store_read_and_reconcile_survive_the_pass() {
        let set = NonTerminalTaskWorkingSet::default();
        set.hydrate(&[task("advancing", "running"), task("finishing", "running")]);
        let mut ledger = set.begin_detection();

        let mark = set.write_mark();
        // The store read: both hydrated tasks are still running there.
        let read_before_writes = [task("advancing", "running"), task("finishing", "running")];
        set.update_state("advancing", Some("completing"), None);
        set.remember(&task("launched", "running"));
        set.remove("finishing");
        set.reconcile(mark, &read_before_writes, &mut ledger);

        assert_eq!(
            set.entry_state_for_test("advancing"),
            Some("completing".to_owned()),
            "a state change after the store read must not be rolled back"
        );
        assert_eq!(
            set.entry_state_for_test("launched"),
            Some("running".to_owned()),
            "a launch after the store read must not be dropped as memory-only"
        );
        assert_eq!(
            set.entry_state_for_test("finishing"),
            None,
            "a removal after the store read must not be undone"
        );
        assert_eq!(set.divergence_snapshot().total, 0);

        // The next pass reads a store that has caught up and compares
        // everything again: memory agrees, so it is still clean.
        let mut ledger = set.begin_detection();
        let mark = set.write_mark();
        let caught_up = [task("advancing", "completing"), task("launched", "running")];
        set.reconcile(mark, &caught_up, &mut ledger);
        assert_eq!(set.divergence_snapshot().total, 0);

        // With no new writes, a later store disagreement is compared and the
        // store wins again.
        let mut ledger = set.begin_detection();
        let mark = set.write_mark();
        set.reconcile(mark, &[task("advancing", "completing")], &mut ledger);
        assert_eq!(set.entry_state_for_test("launched"), None);
        assert_eq!(set.divergence_snapshot().total, 1);
    }

    /// The one-row check has the same write fence as the full reconcile. The
    /// closure returns a store row read before a newer memory update landed.
    #[test]
    fn cross_check_does_not_repair_over_a_newer_memory_write() {
        let set = NonTerminalTaskWorkingSet::default();
        set.hydrate(&[task("racer", "starting")]);
        let newer_memory = task("racer", "running");
        let expected = WorkingSetEntry::from_record(&newer_memory);
        let mut stale_store = task("racer", "starting");
        stale_store.session_id = None;
        let mut ledger = set.begin_detection();

        let checked = set
            .cross_check_one::<(), _>(&mut ledger, |_| {
                set.remember(&newer_memory);
                Ok(Some(stale_store.clone()))
            })
            .unwrap();

        assert!(checked);
        assert!(
            set.contains_current(&expected),
            "the stale store row must not roll back the newer memory entry"
        );
        assert_eq!(
            set.divergence_snapshot().total,
            0,
            "a write fenced by the pass mark is not a divergence"
        );
    }

    /// The cross-check reads one task from the store; when that row has a
    /// terminal task state the task leaves memory, even though its recovery
    /// state is not `terminal`.
    #[test]
    fn cross_check_drops_a_task_whose_store_row_has_a_terminal_task_state() {
        for terminal_state in ["completed", "error", "cancelled", "interrupt"] {
            let set = NonTerminalTaskWorkingSet::default();
            set.hydrate(&[task("finished", "running")]);
            let mut ledger = set.begin_detection();

            let checked = set
                .cross_check_one::<(), _>(&mut ledger, |id| Ok(Some(task(id, terminal_state))))
                .unwrap();

            assert!(checked);
            assert_eq!(
                set.entry_state_for_test("finished"),
                None,
                "a store row in `{terminal_state}` must leave the working set"
            );
            assert_eq!(set.divergence_snapshot().total, 1);
            assert_eq!(
                set.divergence_snapshot().latest,
                Some(format!(
                    "task finished (mismatched, pass=cross-check, fields=task_state store=Some(\"{terminal_state}\") memory=Some(\"running\"))"
                ))
            );
        }
    }

    /// The terminal test is the store's non-terminal query filter turned
    /// around: exactly the four terminal lifecycle states, or a `terminal`
    /// recovery state.
    #[test]
    fn terminal_predicate_matches_the_store_filter() {
        for state in ["completed", "error", "cancelled", "interrupt"] {
            assert!(super::is_terminal("live", Some(state)), "{state}");
        }
        for state in [
            "pending",
            "starting",
            "running",
            "completing",
            "detached_pending",
            "detached_running",
        ] {
            assert!(!super::is_terminal("live", Some(state)), "{state}");
        }
        assert!(!super::is_terminal("live", None));
        assert!(super::is_terminal("terminal", Some("running")));
    }

    /// The cross-check rotation steps by task id, so a task added between two
    /// calls does not shift the rotation onto a task that was just checked.
    #[test]
    fn cross_check_rotation_does_not_repeat_a_task_when_one_is_added() {
        let set = NonTerminalTaskWorkingSet::default();
        set.hydrate(&[task("b", "running"), task("c", "running")]);
        let mut ledger = set.begin_detection();
        let mut checked = Vec::new();
        let mut check = |checked: &mut Vec<String>| {
            set.cross_check_one::<(), _>(&mut ledger, |id| {
                checked.push(id.to_owned());
                Ok(Some(task(id, "running")))
            })
            .unwrap()
        };

        assert!(check(&mut checked));
        set.remember(&task("a", "running"));
        assert!(check(&mut checked));
        assert!(check(&mut checked));

        assert_eq!(checked, ["b", "c", "a"]);
    }

    /// Only a running task with a session is polled; the detached states are
    /// excluded by the `running` requirement alone.
    #[test]
    fn only_running_tasks_with_a_session_are_status_polled() {
        let entry = |state: &str| WorkingSetEntry::from_record(&task("t", state));
        assert!(entry("running").can_be_status_polled());
        for state in [
            "detached_running",
            "detached_pending",
            "pending",
            "completing",
        ] {
            assert!(!entry(state).can_be_status_polled(), "{state}");
        }
        let mut sessionless = entry("running");
        sessionless.session_id = Some(String::new());
        assert!(!sessionless.can_be_status_polled());
        let mut terminal = entry("running");
        terminal.recovery_state = "terminal".to_owned();
        assert!(!terminal.can_be_status_polled());
    }

    #[test]
    fn detached_notice_targets_follow_working_set_state_and_boot_hydration() {
        let working_set = NonTerminalTaskWorkingSet::default();
        let mut parked = task("parked", "detached_running");
        parked.recovery_state = "detached".into();
        let running = task("running", "running");
        working_set.hydrate(&[parked.clone(), running]);
        assert_eq!(
            working_set.detached_targets(),
            vec![WorkingSetEntry::from_record(&parked)]
        );
        working_set.update_state("parked", Some("running"), Some("attached"));
        assert!(working_set.detached_targets().is_empty());
    }
}
