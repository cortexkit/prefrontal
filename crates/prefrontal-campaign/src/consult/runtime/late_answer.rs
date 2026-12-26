//! Panel answers that arrive after their consult's report was published.
//!
//! Somebody may be reading or annotating the report by then, so it is never
//! written again. Each late answer gets a file of its own beside it.

use super::*;
use prefrontal_base::llm_runner_consumer::service_items::mint_uuid_like;
use prefrontal_core_store::inbox::{
    legacy_prompt_notice, CoreNoticeOutcome, CONSULT_COMPLETION, CONSULT_COMPLETION_TEMPLATE,
};

/// The longest seat name a file name takes. Names are ASCII by then.
const SEAT_FILE_NAME_MAX: usize = 120;

impl CampaignService {
    /// Save a late answer beside the consult's report and tell the consult's
    /// caller where it is. A repeated call finds the same file and tells nobody
    /// again.
    pub(super) async fn save_late_answer(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
        attempt: &LlmAttemptRecord,
        report: &Path,
        verdict: &Value,
        now: i64,
    ) -> Result<(), String> {
        let folder = self
            .announced_report_folder(ports, consult, report, None)
            .await;
        let path = write_late_answer(&folder.path, attempt, verdict)?;
        self.announce_late_answer(ports, consult, attempt, &path, now)
    }

    fn announce_late_answer(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
        attempt: &LlmAttemptRecord,
        path: &Path,
        now: i64,
    ) -> Result<(), String> {
        let store = ports.store();
        let id = &consult.consult_id;
        let key = format!("notify-consult-late-answer-{}", attempt.attempt_id);
        if store
            .inbox_core_notice_recorded(CONSULT_COMPLETION, &key)
            .map_err(|error| error.to_string())?
        {
            return Ok(());
        }
        let text = format!(
            "A late answer from {} is in {}.",
            attempt.subject_key,
            path.display()
        );
        let payload = json!({
            "scope": store.consult_notify_scope(id).map_err(|error| error.to_string())?,
            "target_session_id": consult.caller_session,
            "consult_id": id,
            "parts": [{"type": "text", "text": text}],
        });
        let notice = legacy_prompt_notice(
            CONSULT_COMPLETION,
            CONSULT_COMPLETION_TEMPLATE,
            key.clone(),
            &payload.to_string(),
            text,
            json!({"consult_id": id, "attempt": key}),
        );
        match store
            .inbox_insert_consult_notice(
                id,
                consult.caller_session.as_deref().unwrap_or(""),
                &notice,
                now,
            )
            .map_err(|error| error.to_string())?
        {
            CoreNoticeOutcome::Inserted { .. } => {}
            // No agent takes this consult's notices any more. The answer is saved,
            // so its recovery is done.
            CoreNoticeOutcome::Refused { code } => {
                tracing::warn!(consult_id = %id, path = %path.display(), code, "nobody was told about a late panel answer");
            }
            CoreNoticeOutcome::Unresolved { reason } => {
                tracing::warn!(consult_id = %id, path = %path.display(), reason, "nobody was told about a late panel answer");
            }
        }
        Ok(())
    }
}

/// Write a late answer into `directory` under its own name and return its path.
/// The file appears complete or not at all, and never replaces another one.
pub fn write_late_answer(
    directory: &Path,
    attempt: &LlmAttemptRecord,
    verdict: &Value,
) -> Result<PathBuf, String> {
    let marker = format!("attempt: {})", attempt.attempt_id);
    let body = format!(
        "## Late verdicts (arrived after the consult finished)\n\n### {} (round {}, {marker}\n\n```json\n{}\n```\n",
        attempt.subject_key,
        attempt.round,
        serde_json::to_string_pretty(verdict).map_err(|error| error.to_string())?
    );
    let seat = attempt
        .subject_key
        .chars()
        .map(|letter| match letter {
            'a'..='z' | 'A'..='Z' | '0'..='9' | '-' | '_' | '.' => letter,
            _ => '-',
        })
        .take(SEAT_FILE_NAME_MAX)
        .collect::<String>();
    let stem = format!("consult-{}-late-{seat}", attempt.consult_id);
    std::fs::create_dir_all(directory)
        .map_err(|error| format!("create {}: {error}", directory.display()))?;
    let staging = directory.join(format!(".{stem}.{}.tmp", mint_uuid_like()));
    let saved = write_synced(&staging, body.as_bytes())
        .map_err(|error| format!("write {}: {error}", staging.display()))
        .and_then(|()| place_late_answer(&staging, directory, &stem, &marker));
    let _ = std::fs::remove_file(&staging);
    saved
}

/// Give the finished file its name. A seat can be late in two rounds, and an
/// interrupted recovery can have saved this answer already, so a taken name is kept
/// if it holds the same attempt and passed over otherwise.
fn place_late_answer(
    staging: &Path,
    directory: &Path,
    stem: &str,
    marker: &str,
) -> Result<PathBuf, String> {
    let mut number = 1;
    loop {
        let path = directory.join(match number {
            1 => format!("{stem}.md"),
            _ => format!("{stem}-{number}.md"),
        });
        // Unlike a rename, a link fails when the name is taken.
        let placed = std::fs::hard_link(staging, &path);
        if placed.is_ok() {
            return Ok(path);
        }
        if path.symlink_metadata().is_err() {
            // This file system has no hard links, and the name is free.
            return std::fs::rename(staging, &path)
                .map(|()| path.clone())
                .map_err(|error| format!("rename into {}: {error}", path.display()));
        }
        if std::fs::read_to_string(&path).is_ok_and(|existing| existing.contains(marker)) {
            return Ok(path);
        }
        number += 1;
    }
}

/// Write a new file whose bytes are on disk when this returns. The recovery is
/// recorded as finished afterwards, and nothing writes the answer again.
fn write_synced(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write as _;

    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    prefrontal_base::tracked_io::credit(
        prefrontal_core::write_ledger::Domain::Artifacts,
        "",
        bytes.len() as u64,
        bytes.len() as u64,
    );
    Ok(())
}
