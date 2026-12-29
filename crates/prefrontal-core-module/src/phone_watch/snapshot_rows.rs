use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tokio::time::Instant;

use super::room_replies::{split_extras, RoomExtras};
use super::{
    blocking, digest, injected_failure, op_failure, pending_ask_row, snapshot_version,
    terminal_records, Baseline, Evaluation, ReadFailure, SnapshotKind, Watch,
};

/// The longest a watch reuses a row without reading every row again. A change
/// token or a room fingerprint cannot see every edit (a write from a connection
/// that publishes nothing, an edit below a room's head), so a full read at
/// least this often bounds how long one stays unserved.
const FULL_READ_EVERY: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub(super) struct SnapshotRow {
    pub id: String,
    value: SnapshotValue,
}

#[derive(Clone)]
enum SnapshotValue {
    Owned(Value),
    Cached(Option<Arc<Value>>, blake3::Hash),
}

impl SnapshotRow {
    fn new(id: String, value: Value) -> Self {
        Self {
            id,
            value: SnapshotValue::Owned(value),
        }
    }

    fn cached(id: String, value: Value) -> Self {
        let hash = digest(&value);
        Self {
            id,
            value: SnapshotValue::Cached(Some(Arc::new(value)), hash),
        }
    }

    pub(super) fn digest(&self) -> blake3::Hash {
        match &self.value {
            SnapshotValue::Owned(value) => digest(value),
            SnapshotValue::Cached(_, hash) => *hash,
        }
    }

    pub(super) fn value(&self) -> Option<&Value> {
        match &self.value {
            SnapshotValue::Owned(value) => Some(value),
            SnapshotValue::Cached(value, _) => value.as_deref(),
        }
    }
}

/// Rows a snapshot watch keeps between evaluations, so an evaluation reads
/// again only what moved: pending asks by change token, rooms by fingerprint.
#[derive(Default)]
pub(super) struct WatchRows {
    asks: AskWatchRows,
    rooms: RoomWatchRows,
}

impl WatchRows {
    pub(super) fn discard_delivered(&mut self, baseline: &Baseline) {
        self.asks.discard_delivered(baseline);
    }
}

#[derive(Default)]
struct AskWatchRows {
    rows: HashMap<String, (blake3::Hash, SnapshotRow)>,
    last_full: Option<Instant>,
    last_read: Option<LastAskRead>,
}

/// What the ask watch's last store read served, so a wake that cannot have
/// changed it is answered without reading again (`AskWatchRows::unchanged`).
struct LastAskRead {
    /// The admitted read params the window was read with.
    params: Value,
    /// The feed cursor sampled before that read: every commit up to it is in
    /// the rows.
    seq: u64,
    /// The window's ask ids, in its order.
    order: Vec<String>,
    /// Some ask in the window has a parent session, so its record reads the
    /// receipt inputs.
    reads_receipts: bool,
}

/// The room-list watch's rows by room id, with the listing fingerprint each
/// was read at (`room_list_watch_page`).
#[derive(Default)]
struct RoomWatchRows {
    rows: HashMap<String, (blake3::Hash, SnapshotRow)>,
    last_full: Option<Instant>,
}

pub(super) fn injected_read_failure() -> ReadFailure {
    ReadFailure::Transient(super::error_end(
        "storage_error",
        "injected evaluation failure",
    ))
}

impl AskWatchRows {
    fn discard_delivered(&mut self, baseline: &Baseline) {
        // Keep values only while they could appear in an undelivered diff.
        // A caught-up watch retains tokens and digests, not ask bodies.
        for (id, (_, row)) in &mut self.rows {
            if let SnapshotValue::Cached(value, hash) = &mut row.value {
                if baseline.get(id) == Some(&*hash) {
                    *value = None;
                }
            }
        }
    }

    /// The last read's rows and the feed cursor it reflects, when nothing
    /// committed since can have changed them: only receipt inputs changed
    /// (inbox items, send attempts, effects), no ask in the window has a parent
    /// session (only such an ask's record reads them), the admitted params are
    /// the same, and the last full read is under `FULL_READ_EVERY` old. The old
    /// cursor goes with the rows: a commit published after `changed` was taken
    /// is not in them, and it wakes the watch again.
    fn unchanged(
        &self,
        params: &Value,
        changed: &BTreeSet<String>,
    ) -> Option<(Vec<SnapshotRow>, u64)> {
        let last = self.last_read.as_ref()?;
        if last.reads_receipts
            || last.params != *params
            || !prefrontal_core_store::change_journal::pending_ask_receipts_only(changed)
            || self
                .last_full
                .is_none_or(|at| at.elapsed() >= FULL_READ_EVERY)
        {
            return None;
        }
        let rows = last
            .order
            .iter()
            .map(|id| self.rows.get(id).map(|(_, row)| row.clone()))
            .collect::<Option<Vec<_>>>()?;
        Some((rows, last.seq))
    }

    /// The window's rows and the feed cursor they reflect: `seq`, sampled
    /// before this read, or the last read's cursor when its rows are reused
    /// without reading.
    async fn read(
        &mut self,
        watch: &Watch,
        changed: BTreeSet<String>,
        seq: u64,
    ) -> Result<(Vec<SnapshotRow>, u64), ReadFailure> {
        let params = watch.readmit().map_err(ReadFailure::Refusal)?;
        if let Some(unchanged) = self.unchanged(&params, &changed) {
            return Ok(unchanged);
        }
        let read_params = params.clone();
        let binding = watch
            .route
            .as_ref()
            .and_then(super::RouteContext::binding_snapshot);
        let store = Arc::clone(&watch.state.store);
        let mut previous = std::mem::take(self);
        let include_hire_change_titles = watch.hire_change_titles();
        let (next, ordered) = blocking(move || {
            crate::dispatch::ask_route_project_id(binding.as_ref()).map_err(op_failure)?;
            let scope = crate::dispatch::ask::app_ask_scope(&params).map_err(op_failure)?;
            // Periodically revalidate when the watch runs a read, even if the
            // table feed missed a write from another connection.
            if previous
                .last_full
                .is_none_or(|at| at.elapsed() >= FULL_READ_EVERY)
            {
                previous.rows.clear();
                previous.last_full = Some(Instant::now());
            }
            let tokens = previous
                .rows
                .iter()
                .map(|(id, (token, _))| (id.clone(), *token))
                .collect();
            let page = store
                .pending_ask_watch_page(scope, &tokens, &changed, include_hire_change_titles)
                .map_err(|error| op_failure(crate::dispatch::store_err(error.to_string())))?;
            let mut rows = HashMap::with_capacity(page.len());
            let mut ordered = Vec::with_capacity(page.len());
            let mut order = Vec::with_capacity(page.len());
            let mut reads_receipts = false;
            for entry in page {
                reads_receipts |= entry.reads_receipts;
                let row = if let Some(mut value) = entry.projected {
                    pending_ask_row(&mut value);
                    SnapshotRow::cached(entry.id.clone(), value)
                } else {
                    previous
                        .rows
                        .remove(&entry.id)
                        .ok_or_else(ReadFailure::worker_failed)?
                        .1
                };
                ordered.push(row.clone());
                order.push(entry.id.clone());
                rows.insert(entry.id, (entry.token, row));
            }
            Ok::<_, ReadFailure>((
                Self {
                    rows,
                    last_full: previous.last_full,
                    last_read: Some(LastAskRead {
                        params: read_params,
                        seq,
                        order,
                        reads_receipts,
                    }),
                },
                ordered,
            ))
        })
        .await
        .ok_or_else(ReadFailure::worker_failed)??;
        *self = next;
        Ok((ordered, seq))
    }
}

impl RoomWatchRows {
    /// The caller's listed rooms in the listing's order, with the listing's
    /// pending and hub extras. A room whose fingerprint did not move keeps the
    /// row it was last read with, so it costs no unread or mention count.
    async fn read(
        &mut self,
        watch: &Watch,
        changed: BTreeSet<String>,
    ) -> Result<(Vec<SnapshotRow>, RoomExtras), ReadFailure> {
        if injected_failure() {
            return Err(injected_read_failure());
        }
        let params = watch.readmit().map_err(ReadFailure::Refusal)?;
        let state = Arc::clone(&watch.state);
        let mut previous = std::mem::take(self);
        let (next, ordered, extras) = blocking(move || {
            if previous
                .last_full
                .is_none_or(|at| at.elapsed() >= FULL_READ_EVERY)
            {
                previous.rows.clear();
                previous.last_full = Some(Instant::now());
            }
            let fingerprints = previous
                .rows
                .iter()
                .map(|(id, (fingerprint, _))| (id.clone(), *fingerprint))
                .collect();
            let (entries, value) = crate::dispatch::read_wire::room_list_watch_read(
                &params,
                &state.store,
                &fingerprints,
                &changed,
            )
            .map_err(op_failure)?;
            let (_, extras) = split_extras(&state, value).map_err(op_failure)?;
            let mut rows = HashMap::with_capacity(entries.len());
            let mut ordered = Vec::with_capacity(entries.len());
            for entry in entries {
                let row = match entry.row {
                    Some(value) => SnapshotRow::cached(entry.room_id.clone(), value),
                    None => {
                        previous
                            .rows
                            .remove(&entry.room_id)
                            .ok_or_else(ReadFailure::worker_failed)?
                            .1
                    }
                };
                ordered.push(row.clone());
                rows.insert(entry.room_id, (entry.fingerprint, row));
            }
            Ok::<_, ReadFailure>((
                Self {
                    rows,
                    last_full: previous.last_full,
                },
                ordered,
                extras,
            ))
        })
        .await
        .ok_or_else(ReadFailure::worker_failed)??;
        *self = next;
        Ok((ordered, extras))
    }
}

impl Watch {
    /// Sample the feed cursor first, so it never claims commits absent from the rows.
    pub(super) async fn evaluate_snapshot(
        &self,
        kind: SnapshotKind,
        baseline: Option<&Baseline>,
        watch_rows: &mut WatchRows,
        changed: BTreeSet<String>,
    ) -> Result<Evaluation, ReadFailure> {
        let mut clock = if kind != SnapshotKind::Rooms {
            Some(self.registry.snapshot_clock().await)
        } else {
            None
        };
        let mut seq = self.state.store.change_feed().current_seq();
        let (rows, pending) = if kind == SnapshotKind::Asks {
            if injected_failure() {
                return Err(injected_read_failure());
            }
            let (rows, read_seq) = watch_rows.asks.read(self, changed, seq).await?;
            seq = read_seq;
            (rows, Default::default())
        } else if kind == SnapshotKind::Rooms {
            watch_rows.rooms.read(self, changed).await?
        } else {
            let (rows, pending) = self.read_rows(kind).await?;
            (
                rows.into_iter()
                    .map(|(id, value)| SnapshotRow::new(id, value))
                    .collect(),
                pending,
            )
        };
        let mut terminal = Vec::new();
        if kind == SnapshotKind::Asks {
            if let Some(baseline) = baseline {
                let current: std::collections::HashSet<&str> =
                    rows.iter().map(|row| row.id.as_str()).collect();
                let departed = baseline
                    .keys()
                    .filter(|id| !current.contains(id.as_str()))
                    .cloned()
                    .collect();
                terminal =
                    terminal_records(&self.state, departed, self.hire_change_titles()).await?;
            }
        }
        let version = clock
            .as_mut()
            .map(|clock| snapshot_version(clock, &self.state.store));
        Ok(Evaluation {
            seq,
            version,
            rows,
            terminal,
            pending,
        })
    }
}
