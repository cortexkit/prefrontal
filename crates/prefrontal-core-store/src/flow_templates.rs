//! Basal's retained template instances, ordered by per-instance sequence.
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};

mod expiry;
mod retirement;

pub use retirement::TemplateRetirementCandidate;

/// Event and live-snapshot records use Unix milliseconds, not seconds.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct InstanceRecord {
    pub flow_id: String,
    pub template: String,
    pub version: i64,
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
    pub seq: i64,
    /// Missing preserves the retained schedule; null explicitly clears it.
    #[serde(
        default,
        deserialize_with = "present_fire_time",
        skip_serializing_if = "Option::is_none"
    )]
    pub next_fire_at_ms: Option<Option<i64>>,
    /// True when the fire time is a due date, not a watch's next check for changes.
    /// Absent (an older Basal) reads as false; Basal always sends the field, so
    /// core writes it back the same way.
    #[serde(default)]
    pub fire_is_due: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
}

fn present_fire_time<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<Option<i64>>, D::Error> {
    Option::<i64>::deserialize(d).map(Some)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstanceEvent {
    Created,
    Extended,
    Rescheduled,
    Ended,
    Expired,
}
impl InstanceEvent {
    pub fn name(self) -> &'static str {
        match self {
            Self::Created => "flow_instance_created",
            Self::Extended => "flow_instance_extended",
            Self::Rescheduled => "flow_instance_rescheduled",
            Self::Ended => "flow_instance_ended",
            Self::Expired => "flow_instance_expired",
        }
    }
    pub fn state(self) -> &'static str {
        match self {
            Self::Created | Self::Extended | Self::Rescheduled => "live",
            Self::Ended => "ended",
            Self::Expired => "expired",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct InstanceRow {
    pub record: InstanceRecord,
    pub state: String,
    pub expiry_notified: bool,
}

fn read_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<InstanceRow> {
    let params: Option<String> = row.get(8)?;
    Ok(InstanceRow {
        record: InstanceRecord {
            flow_id: row.get(0)?,
            template: row.get(1)?,
            version: row.get(2)?,
            agent_id: row.get(3)?,
            expires_at: row.get(4)?,
            seq: row.get(5)?,
            next_fire_at_ms: row.get::<_, Option<i64>>(9)?.map(Some),
            fire_is_due: row.get(10)?,
            params: params
                .map(|s| serde_json::from_str(&s))
                .transpose()
                .map_err(|_| rusqlite::Error::InvalidQuery)?,
        },
        state: row.get(6)?,
        expiry_notified: row.get(7)?,
    })
}
pub(crate) fn lookup(conn: &Connection, id: &str) -> rusqlite::Result<Option<InstanceRow>> {
    conn.query_row("SELECT flow_id,template,version,agent_id,expires_at,seq,state,expiry_notified,params_json,next_fire_at_ms,fire_is_due FROM flow_template_instance WHERE flow_id=?1", [id], read_row).optional()
}

impl InstanceRecord {
    pub fn is_valid(&self) -> bool {
        !self.flow_id.is_empty()
            && !self.template.is_empty()
            && !self.agent_id.is_empty()
            && self.version > 0
            && self.seq >= 0
            && self.expires_at.is_none_or(|end| end >= 0)
    }
}

fn validate(event: InstanceEvent, r: &InstanceRecord) -> rusqlite::Result<()> {
    if !r.is_valid() || (event == InstanceEvent::Expired && r.expires_at.is_none()) {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(())
}

struct PreparedRecord<'a> {
    record: &'a InstanceRecord,
    params_json: Option<String>,
}

impl<'a> PreparedRecord<'a> {
    fn new(record: &'a InstanceRecord) -> Self {
        Self {
            record,
            params_json: record.params.as_ref().map(Value::to_string),
        }
    }
}

fn apply(
    conn: &Connection,
    event: InstanceEvent,
    input: &PreparedRecord<'_>,
) -> rusqlite::Result<bool> {
    let r = input.record;
    let changed = conn.prepare_cached("INSERT INTO flow_template_instance(flow_id,template,version,agent_id,expires_at,seq,state,params_json,next_fire_at_ms,fire_is_due) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?10,?12)
        ON CONFLICT(flow_id) DO UPDATE SET template=excluded.template,version=excluded.version,agent_id=excluded.agent_id,expires_at=excluded.expires_at,seq=excluded.seq,state=excluded.state,
        params_json=coalesce(excluded.params_json,params_json),
        next_fire_at_ms=CASE WHEN ?11 THEN excluded.next_fire_at_ms ELSE next_fire_at_ms END,
        fire_is_due=excluded.fire_is_due,
        expiry_notified=CASE WHEN ?9 OR excluded.expires_at>expires_at
          OR (excluded.expires_at IS NULL) != (expires_at IS NULL) THEN 0 ELSE expiry_notified END
        WHERE excluded.seq>flow_template_instance.seq")?.execute(
        params![r.flow_id,r.template,r.version,r.agent_id,r.expires_at,r.seq,event.state(),input.params_json,event == InstanceEvent::Created,r.next_fire_at_ms.flatten(),r.next_fire_at_ms.is_some(),r.fire_is_due])?;
    if changed == 0 {
        return Ok(false);
    }
    if matches!(event, InstanceEvent::Ended | InstanceEvent::Expired) {
        crate::persona_flow_binding::lose_ownership(conn, &r.flow_id)?;
    } else {
        conn.prepare_cached("DELETE FROM flow_wait_end WHERE flow_id=?1")?
            .execute([&r.flow_id])?;
    }
    Ok(true)
}

fn retained_seq(conn: &Connection, id: &str) -> rusqlite::Result<Option<i64>> {
    conn.prepare_cached("SELECT seq FROM flow_template_instance WHERE flow_id=?1")?
        .query_row([id], |row| row.get(0))
        .optional()
}

type LifecycleEvent = (InstanceEvent, InstanceRecord);

const RECONCILE_CHUNK: usize = 32;

pub struct InstanceSnapshot<'a> {
    pub instances: &'a [InstanceRecord],
    /// Two ways a bad row can prevent absence from proving that a flow ended:
    /// a known ID protects that flow, and an unknown ID could be any omitted flow.
    pub unreadable_ids: &'a [String],
    pub has_unidentified_row: bool,
}

enum ReconcileChange<'a> {
    End {
        id: String,
        seq: i64,
    },
    Snapshot {
        input: PreparedRecord<'a>,
        advance: bool,
    },
    Buffered(InstanceEvent, PreparedRecord<'a>),
}

#[derive(Default)]
struct ReconcileChanges<'a> {
    ordered: Vec<ReconcileChange<'a>>,
}

impl<'a> ReconcileChanges<'a> {
    fn load(
        conn: &Connection,
        snapshot: Option<InstanceSnapshot<'a>>,
        buffered: &'a [LifecycleEvent],
        now: i64,
    ) -> rusqlite::Result<Self> {
        let mut changes = Self::default();
        let mut planned = HashMap::new();
        if let Some(snapshot) = snapshot {
            if !snapshot.has_unidentified_row {
                let live: HashSet<_> = snapshot
                    .instances
                    .iter()
                    .map(|r| r.flow_id.as_str())
                    .chain(snapshot.unreadable_ids.iter().map(String::as_str))
                    .collect();
                let mut present = conn.prepare(
                    "SELECT flow_id,seq FROM flow_template_instance WHERE state IS NOT 'ended'",
                )?;
                for row in present.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get(1)?)))? {
                    let (id, seq) = row?;
                    if !live.contains(id.as_str()) {
                        changes.ordered.push(ReconcileChange::End { id, seq });
                    }
                }
            }
            let mut inspect = conn.prepare(
                "SELECT seq, params_json, fire_is_due, next_fire_at_ms,
                    state IS NOT 'live' AND (expires_at IS NULL OR expires_at>?2)
                 FROM flow_template_instance WHERE flow_id=?1",
            )?;
            for r in snapshot.instances {
                // A repeated ID can depend on an earlier record in this snapshot.
                // Keep those records in input order and re-check them on the writer.
                if let Some(seq) = planned.get_mut(r.flow_id.as_str()) {
                    if r.seq != *seq {
                        validate(InstanceEvent::Extended, r)?;
                    }
                    if r.seq >= *seq {
                        changes.ordered.push(ReconcileChange::Snapshot {
                            input: PreparedRecord::new(r),
                            advance: r.seq > *seq,
                        });
                        *seq = r.seq;
                    }
                    continue;
                }
                let old = inspect
                    .query_row(params![r.flow_id, now], |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, Option<String>>(1)?,
                            row.get::<_, bool>(2)?,
                            row.get::<_, Option<i64>>(3)?,
                            row.get::<_, bool>(4)?,
                        ))
                    })
                    .optional()?;
                let input = PreparedRecord::new(r);
                let advance = old.as_ref().is_none_or(|(seq, ..)| r.seq > *seq);
                let changed = match old {
                    Some((seq, params, due, time, restore)) if seq == r.seq => {
                        input.params_json.is_some() && input.params_json != params
                            || r.fire_is_due != due
                            || r.next_fire_at_ms.is_some_and(|incoming| incoming != time)
                            || restore
                    }
                    _ => {
                        validate(InstanceEvent::Extended, r)?;
                        advance
                    }
                };
                if changed {
                    changes
                        .ordered
                        .push(ReconcileChange::Snapshot { input, advance });
                    planned.insert(r.flow_id.as_str(), r.seq);
                }
            }
        }
        for (event, r) in buffered {
            validate(*event, r)?;
            let seq = match planned.get(r.flow_id.as_str()) {
                Some(&seq) => Some(seq),
                None => retained_seq(conn, &r.flow_id)?,
            };
            if seq.is_none_or(|seq| r.seq > seq) {
                changes
                    .ordered
                    .push(ReconcileChange::Buffered(*event, PreparedRecord::new(r)));
                planned.insert(r.flow_id.as_str(), r.seq);
            }
        }
        Ok(changes)
    }
}

fn apply_snapshot(
    conn: &Connection,
    input: &PreparedRecord<'_>,
    advance: bool,
    now: i64,
) -> rusqlite::Result<()> {
    if advance && apply(conn, InstanceEvent::Extended, input)? {
        return Ok(());
    }
    // A snapshot can restore an instance the local clock expired early, but not
    // one already past its expiry: the flow engine (Basal) keeps listing an
    // expired instance until it ends it, and reviving it here would flap its state.
    let r = input.record;
    conn.prepare_cached(
        "UPDATE flow_template_instance SET
         params_json=coalesce(?3,params_json), fire_is_due=?4,
         next_fire_at_ms=CASE WHEN ?5 THEN ?6 ELSE next_fire_at_ms END,
         state=CASE WHEN expires_at IS NULL OR expires_at>?7 THEN 'live' ELSE state END
         WHERE flow_id=?1 AND seq=?2 AND ((?3 IS NOT NULL AND params_json IS NOT ?3)
         OR fire_is_due IS NOT ?4 OR (?5 AND next_fire_at_ms IS NOT ?6)
          OR (state IS NOT 'live' AND (expires_at IS NULL OR expires_at>?7)))",
    )?
    .execute(params![
        r.flow_id,
        r.seq,
        input.params_json,
        r.fire_is_due,
        r.next_fire_at_ms.is_some(),
        r.next_fire_at_ms.flatten(),
        now
    ])?;
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn flow_template_instance(&self, id: &str) -> Result<Option<InstanceRow>, CoreStoreError> {
        self.with_read(|c| lookup(c, id))
    }
    pub fn flow_template_apply_event(
        &self,
        event: InstanceEvent,
        record: &InstanceRecord,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        let input = PreparedRecord::new(record);
        let _lifecycle = self.flow_template_lifecycle_gate.lock().unwrap();
        let applied = self.with_conn(|c| {
            validate(event, record)?;
            let tx = crate::board_generations::transaction(c)?;
            let applied = apply(&tx, event, &input)?;
            if applied {
                expiry::repair_event(&tx, &record.flow_id, now)?;
            }
            tx.commit_at(now)?;
            Ok(applied)
        })?;
        self.repair_template_expiry(now)?;
        Ok(applied)
    }
    pub fn flow_template_expire(&self, now: i64) -> Result<usize, CoreStoreError> {
        let _lifecycle = self.flow_template_lifecycle_gate.lock().unwrap();
        self.repair_template_expiry(now)
    }
    /// Apply a complete live snapshot before buffered events. The snapshot is
    /// authoritative about absence, but must not rewind a retained watermark.
    pub fn flow_template_snapshot(
        &self,
        instances: &[InstanceRecord],
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.flow_template_reconcile(Some(instances), &[], now)
    }
    pub fn flow_template_reconcile(
        &self,
        instances: Option<&[InstanceRecord]>,
        buffered: &[(InstanceEvent, InstanceRecord)],
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.flow_template_reconcile_snapshot(
            instances.map(|instances| InstanceSnapshot {
                instances,
                unreadable_ids: &[],
                has_unidentified_row: false,
            }),
            buffered,
            now,
        )
    }

    pub fn flow_template_reconcile_snapshot(
        &self,
        snapshot: Option<InstanceSnapshot<'_>>,
        buffered: &[LifecycleEvent],
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.reconcile_with_chunk_hook(snapshot, buffered, now, || {})
    }

    fn reconcile_with_chunk_hook(
        &self,
        snapshot: Option<InstanceSnapshot<'_>>,
        buffered: &[LifecycleEvent],
        now: i64,
        after_chunk: impl FnMut(),
    ) -> Result<(), CoreStoreError> {
        let _lifecycle = self.flow_template_lifecycle_gate.lock().unwrap();
        let changes = self.with_read(|c| ReconcileChanges::load(c, snapshot, buffered, now))?;
        self.write_template_reconcile(changes, now, after_chunk)?;
        self.repair_template_expiry(now)?;
        Ok(())
    }

    fn write_template_reconcile(
        &self,
        changes: ReconcileChanges<'_>,
        now: i64,
        mut after_chunk: impl FnMut(),
    ) -> Result<(), CoreStoreError> {
        for chunk in changes.ordered.chunks(RECONCILE_CHUNK) {
            self.with_conn(|c| {
                let tx = crate::board_generations::transaction(c)?;
                for change in chunk {
                    match change {
                        ReconcileChange::End { id, seq } => {
                            // Absence cannot end a newer event that landed after the read.
                            if tx.prepare_cached("UPDATE flow_template_instance SET state='ended' WHERE flow_id=?1 AND seq=?2 AND state IS NOT 'ended'")?.execute(params![id,seq])? != 0 {
                                crate::persona_flow_binding::lose_ownership(&tx, id)?;
                            }
                        }
                        ReconcileChange::Snapshot { input, advance } => apply_snapshot(&tx, input, *advance, now)?,
                        ReconcileChange::Buffered(event, record) => {
                            if apply(&tx, *event, record)? && *event == InstanceEvent::Expired {
                                expiry::repair_event(&tx, &record.record.flow_id, now)?;
                            }
                        }
                    }
                }
                // An interrupted snapshot may leave earlier chunks committed.
                // Reapplying the authoritative snapshot converges the retained state.
                tx.commit_at(now)
            })?;
            after_chunk();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
