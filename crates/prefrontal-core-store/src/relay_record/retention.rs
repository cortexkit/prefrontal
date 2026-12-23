use super::*;
use serde_json::json;

pub const RELAY_RESULT_REPLAY_WINDOW_MS: i64 = 10 * 60 * 1000;
pub const RELAY_RESULT_SWEEP_BATCH_SIZE: usize = 16;
pub const RESULT_NO_LONGER_HELD: &str = "result_no_longer_held";

pub(crate) fn cleared_result_refusal() -> Value {
    json!({"outcome":"provider_error", "error":{
        "code":RESULT_NO_LONGER_HELD, "message":"result no longer held"
    }})
}

pub(crate) fn result_stub(outcome: &str, result: &Value, bytes: usize) -> String {
    let mut stub = json!({"outcome":outcome, "original_bytes":bytes, "body_cleared":true});
    if let Some(code) = result
        .pointer("/error/code")
        .or_else(|| result.get("code"))
        .and_then(Value::as_str)
    {
        stub["error_code"] = json!(code);
    }
    stub.to_string()
}

const SWEEP: &str = "UPDATE relay_record SET result_json=result_stub_json, result_cleared=1
    WHERE id IN (
        SELECT id FROM relay_record INDEXED BY relay_record_result_retention_idx
        WHERE (delivered=1 OR result_retired_at IS NOT NULL)
          AND result_cleared=0 AND result_stub_json IS NOT NULL
          AND COALESCE(result_delivered_at, result_retired_at)<=?1
          AND created_at>=(SELECT started_at FROM relay_result_retention WHERE singleton=1)
        ORDER BY COALESCE(result_delivered_at, result_retired_at) LIMIT ?2
    )";

impl AlfonsoCoreStore {
    /// At most one batch per timer tick, releasing the store lock after each
    /// result. Precomputed metadata avoids parsing provider bodies under lock.
    pub fn sweep_relay_results(&self, now: i64) -> Result<usize, CoreStoreError> {
        let cutoff = now.saturating_sub(RELAY_RESULT_REPLAY_WINDOW_MS);
        let mut cleared = 0;
        for offset in 0..RELAY_RESULT_SWEEP_BATCH_SIZE {
            let changed = self.with_conn(|conn| {
                // Rotate priority so a busy relay queue cannot starve the
                // separately persisted intake and delivery representations.
                let sweeps: [fn(&rusqlite::Connection, i64) -> rusqlite::Result<usize>; 4] = [
                    |conn, cutoff| conn.execute(SWEEP, params![cutoff, 1]),
                    crate::inbox::retention::sweep_item,
                    crate::inbox::retention::sweep_attempt,
                    crate::inbox::retention::sweep_unfiled_intake,
                ];
                for index in 0..sweeps.len() {
                    let changed = sweeps[(offset + index) % sweeps.len()](conn, cutoff)?;
                    if changed != 0 {
                        return Ok(changed);
                    }
                }
                Ok(0)
            })?;
            cleared += changed;
            if changed == 0 {
                break;
            }
        }
        Ok(cleared)
    }
}

#[cfg(test)]
mod tests;
