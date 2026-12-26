//! A deliberate hold is not a stall, but its owner still needs a periodic nudge.

use super::*;

const CANDIDATES: &str = include_str!("paused_candidates.sql");

#[derive(Debug, PartialEq, Eq)]
struct PausedWorker {
    id: String,
    paused_at: i64,
    reason: String,
    last_reminded_at: Option<i64>,
    title: String,
    reminder_since: i64,
    operator_paused: bool,
}

fn candidates(c: &Connection, now: i64, id: Option<&str>) -> rusqlite::Result<Vec<PausedWorker>> {
    c.prepare(CANDIDATES)?
        .query_map(params![now, id], |row| {
            Ok(PausedWorker {
                id: row.get(0)?,
                paused_at: row.get(1)?,
                reason: row.get(2)?,
                last_reminded_at: row.get(3)?,
                title: row.get(4)?,
                reminder_since: row.get(5)?,
                operator_paused: row.get(6)?,
            })
        })?
        .collect()
}

/// "2 hours", "6.5 hours": hours to one decimal, with a whole number shown bare.
fn paused_for(elapsed_ms: i64) -> String {
    let tenths = (elapsed_ms.max(0) + 180_000) / 360_000;
    let hours = if tenths % 10 == 0 {
        format!("{}", tenths / 10)
    } else {
        format!("{}.{}", tenths / 10, tenths % 10)
    };
    format!("{hours} {}", if tenths == 10 { "hour" } else { "hours" })
}

impl AlfonsoCoreStore {
    pub(super) fn scan_paused_worker_reminders(&self, now: i64) -> Result<usize, CoreStoreError> {
        let due = self.with_read(|c| candidates(c, now, None))?;
        let mut sent = 0;
        for candidate in due {
            sent += self.with_conn(|c| {
                let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
                // Resume, terminalization, another monitor, or a new pause can win
                // after the reader snapshot. Only the still-due episode may send.
                let fresh = candidates(&tx, now, Some(&candidate.id))?;
                let Some(pause) = fresh.first().filter(|pause| **pause == candidate) else {
                    return Ok(0);
                };
                // Use the stall loader's stored ownership, including campaign
                // slice attribution, rather than assuming the pauser is the owner.
                let Some(worker) = execution(&tx, "task", &pause.id, None, false, now)? else {
                    return Ok(0);
                };
                let work_id = worker.work_item_id.as_deref().unwrap_or(&pause.id);
                let elapsed_ms = now.saturating_sub(pause.reminder_since);
                let resume = format!("work(action=\"resume\", id={})", json!(work_id));
                let cancel = format!("work(action=\"cancel\", id={})", json!(work_id));
                // The title and reason are JSON-quoted: both are free text written by
                // an agent, and quoting keeps them from reading as instructions.
                let text = if pause.operator_paused {
                    format!("Paused work {} ({work_id}): the user paused it {} ago. Leave it paused, and don't resume or cancel it unless they ask you to. If something you owe them waits for it, tell them. This is the only reminder.", json!(pause.title), paused_for(elapsed_ms))
                } else { format!(
                    "Paused work {} ({work_id}) has been paused for {}. It was paused with this reason (quoted): {}. \
                     Run {resume} to continue it, or {cancel} if it is no longer needed. \
                     This reminder repeats every 4 hours while it stays paused.",
                    json!(pause.title),
                    paused_for(elapsed_ms),
                    json!(pause.reason)
                ) };
                let notice = CoreNotice {
                    family: FAMILY,
                    idempotency_key: format!(
                        "paused:{}:{}:{}",
                        pause.id,
                        pause.paused_at,
                        pause.last_reminded_at.map_or_else(|| "first".into(), |at| at.to_string())
                    ),
                    text,
                    read_more: format!("{resume}; {cancel}"),
                    source: json!({"currentness": {"kind": "worker_pause", "task_id": pause.id,
                        "paused_at": pause.paused_at}, "paused_worker": {
                        "execution_id": pause.id, "work_item_id": worker.work_item_id,
                        "title": pause.title, "paused_at_ms": pause.paused_at,
                        "paused_for_ms": elapsed_ms, "reason": pause.reason,
                        "operator_paused": pause.operator_paused
                    }}),
                    template: None,
                    slots: Default::default(),
                    replace_key: None,
                    attention: Attention::Wake,
                };
                let inserted = matches!(
                    insert_core_notice_tx(&tx, &InboxTarget::Head(worker.owner), &notice, now)?,
                    CoreNoticeOutcome::Inserted { .. }
                );
                if inserted {
                    tx.execute(
                        "UPDATE manager_task_pause SET last_reminded_at=?2 WHERE background_task_id=?1",
                        params![pause.id, now],
                    )?;
                }
                tx.commit()?;
                Ok(usize::from(inserted))
            })?;
        }
        Ok(sent)
    }
}

#[cfg(test)]
mod tests;
