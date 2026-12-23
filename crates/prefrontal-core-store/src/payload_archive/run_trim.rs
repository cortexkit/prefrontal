use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{Map, Value};

// Rewriting large run projections holds the writer longer than scanning keys.
const PAGE_ROWS: usize = 4;
const PAGE_BYTES: usize = 1024 * 1024;

fn send_plan(send: &Value) -> Option<&Value> {
    send.get("request")?
        .get("plan")
        .filter(|plan| !plan.is_null())
}

fn trim_send(send: &mut Value, keep_plan: bool) -> bool {
    let Some(send) = send.as_object_mut() else {
        return false;
    };
    let fields = send.len();
    send.retain(|key, _| {
        matches!(
            key.as_str(),
            "send_id" | "project_root" | "scope" | "request"
        )
    });
    let mut changed = send.len() != fields;
    // RecordedSend requires a request even when there is no useful request evidence.
    let request = send.entry("request").or_insert_with(|| {
        changed = true;
        Value::Object(Map::new())
    });
    let Some(request) = request.as_object_mut() else {
        *request = Value::Object(Map::new());
        return true;
    };
    let fields = request.len();
    request.retain(|key, value| match key.as_str() {
        "plan" => keep_plan && !value.is_null(),
        "structured_output" => value.get("mode").and_then(Value::as_str) == Some("submit_tool"),
        _ => false,
    });
    changed |= request.len() != fields;
    if let Some(output) = request
        .get_mut("structured_output")
        .and_then(Value::as_object_mut)
    {
        changed |= output.len() != 1;
        output.retain(|key, _| key == "mode");
    }
    changed
}

pub(super) fn trim_sends(run: &mut Map<String, Value>) -> bool {
    let kept_plan = run
        .get("refreshed_plan")
        .is_some_and(|plan| !plan.is_null())
        || run.get("last_send").and_then(send_plan).is_some();
    let mut changed = run
        .get_mut("last_send")
        .is_some_and(|send| trim_send(send, true));
    if let Some(sends) = run.get_mut("run_sends").and_then(Value::as_object_mut) {
        // Match task_recorded_plan: if neither preferred plan is present,
        // choose the fallback send by binary key order, not insertion order.
        let fallback = if kept_plan {
            None
        } else {
            sends
                .iter()
                .filter(|(_, send)| send_plan(send).is_some())
                .map(|(key, _)| key)
                .min()
                .cloned()
        };
        for (key, send) in sends {
            changed |= trim_send(send, fallback.as_ref() == Some(key));
        }
    }
    changed
}

const PAGE_SQL: &str = "SELECT background_task_id,substrate_run_archive_sha256,
    CASE WHEN substrate_run_archive_sha256 IS NOT NULL THEN substrate_run_scan_json END
    FROM manager_task INDEXED BY manager_task_archive_present
    WHERE (substrate_run_archive_sha256 IS NOT NULL OR routing_archive_sha256 IS NOT NULL OR initial_prompt_archive_sha256 IS NOT NULL)
      AND background_task_id>=COALESCE(?1,'') AND background_task_id IS NOT ?1
    ORDER BY background_task_id LIMIT ?2";

#[derive(Default)]
pub(super) struct Progress {
    pub examined: usize,
    pub bytes: usize,
    pub pending: bool,
}

struct Rewrite {
    id: String,
    hash: String,
    previous: String,
    trimmed: String,
}

#[derive(Default)]
struct Batch {
    after: Option<String>,
    rewrites: Vec<Rewrite>,
    progress: Progress,
}

fn prepare(live: &Connection, rows: usize, bytes: usize) -> rusqlite::Result<Option<Batch>> {
    let (after, done): (Option<String>, bool) = live.query_row(
        "SELECT run_trim_after_task,run_trim_done FROM payload_archive_state WHERE singleton=1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if done {
        return Ok(None);
    }
    let mut stmt = live.prepare_cached(PAGE_SQL)?;
    let mut page = stmt.query(params![after, rows as i64])?;
    let mut batch = Batch {
        after,
        ..Batch::default()
    };
    batch.progress.pending = true;
    while batch.progress.examined < rows && batch.progress.bytes < bytes {
        let Some(row) = page.next()? else {
            batch.progress.pending = false;
            break;
        };
        let id: String = row.get(0)?;
        batch.after = Some(id.clone());
        batch.progress.examined += 1;
        let (Some(hash), Some(previous)): (Option<String>, Option<String>) =
            (row.get(1)?, row.get(2)?)
        else {
            continue;
        };
        batch.progress.bytes += previous.len();
        // This is a storage optimization, not a repair for malformed projections.
        if let Ok(Value::Object(mut run)) = serde_json::from_str(&previous) {
            if trim_sends(&mut run) {
                batch.rewrites.push(Rewrite {
                    id,
                    hash,
                    previous,
                    trimmed: Value::Object(run).to_string(),
                });
            }
        }
    }
    Ok(Some(batch))
}

fn publish(live: &Connection, batch: Batch) -> rusqlite::Result<Progress> {
    let tx = live.unchecked_transaction()?;
    {
        let mut digest = tx.prepare_cached(
            "SELECT structural_sha256 FROM manager_task_run_structure WHERE background_task_id=?1",
        )?;
        let mut update = tx.prepare_cached(
            "UPDATE manager_task SET substrate_run_scan_json=?4 WHERE background_task_id=?1
             AND substrate_run_archive_sha256=?2 AND substrate_run_scan_json=?3",
        )?;
        for row in batch.rewrites {
            let full_digest: Option<String> = digest
                .query_row([&row.id], |r| r.get(0))
                .optional()?
                .flatten();
            // A task can be replaced after selection. Never put its old
            // projection back, or change the full body's digest.
            if update.execute(params![row.id, row.hash, row.previous, row.trimmed])? != 0 {
                if let Some(digest) = full_digest {
                    crate::task_run_observation::remember_structure(&tx, &row.id, &digest)?;
                }
            }
        }
    }
    tx.execute("UPDATE payload_archive_state SET run_trim_after_task=?1,run_trim_done=?2 WHERE singleton=1",
        params![batch.after, !batch.progress.pending])?;
    tx.commit()?;
    Ok(batch.progress)
}

#[cfg(test)]
#[path = "tests/run_trim.rs"]
mod tests;

pub(super) fn step(store: &AlfonsoCoreStore) -> Result<Progress, CoreStoreError> {
    match store.with_read(|live| prepare(live, PAGE_ROWS, PAGE_BYTES))? {
        Some(batch) => store.with_conn(|live| publish(live, batch)),
        None => Ok(Progress::default()),
    }
}
