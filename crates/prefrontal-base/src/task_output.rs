//! Task-output file writer (`.cortexkit/prefrontal/task-outputs/<task_id>.md`).
//!
//! A task launched with `write_output_to_file` needs its transcript written to a
//! project-relative file at completion, so the module that owns completion also owns the write.
//!
//! The file shape is frontmatter (task_id/agent/session_id/parent_session_id/status/
//! completed_at) followed by the role-tagged transcript (messages in time order, `[role] <time>`
//! headers, text + reasoning bodies), the same shape the earlier TypeScript writer produced.
//!
//! The write is ATOMIC (unique temp + rename) and NON-FATAL: a task's completion never fails
//! over a disk blip, and the store snapshot remains the source of truth.

use std::path::{Path, PathBuf};

use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart};
use prefrontal_core::manager::ManagerTaskRecord;

/// Relative to the task's parent project directory (the same base the TS finalizer reads).
pub const OUTPUT_DIR: &str = ".cortexkit/prefrontal/task-outputs";
pub(crate) const LEFTOVERS_PATCH_SUFFIX: &str = ".leftovers.patch";

/// Where a task's output file lives, or `None` when the task has no parent directory recorded
/// (nothing to anchor the project-relative path to).
pub fn task_output_path(task: &ManagerTaskRecord) -> Option<PathBuf> {
    let base = task.parent_directory.as_deref().filter(|d| !d.is_empty())?;
    Some(
        Path::new(base)
            .join(OUTPUT_DIR)
            .join(format!("{}.md", task.background_task_id)),
    )
}

/// Render the legacy task-output document: frontmatter + role-tagged transcript.
pub fn render_task_output(
    task: &ManagerTaskRecord,
    messages: &[CanonicalMessage],
    completed_at_ms: i64,
) -> String {
    let mut out = String::new();
    out.push_str("---\n");
    out.push_str(&format!("task_id: {}\n", task.background_task_id));
    out.push_str(&format!(
        "agent: {}\n",
        task.agent.as_deref().unwrap_or("unknown")
    ));
    out.push_str(&format!(
        "session_id: {}\n",
        task.session_id.as_deref().unwrap_or("unknown")
    ));
    out.push_str(&format!(
        "parent_session_id: {}\n",
        task.parent_session_id.as_deref().unwrap_or("unknown")
    ));
    out.push_str("status: completed\n");
    out.push_str(&format!("completed_at: {}\n", iso8601(completed_at_ms)));
    out.push_str("---\n\n");

    // Creation time alone cannot order a same-millisecond burst. Preserve the
    // adapter's order token too, falling back to vector order when both are absent.
    let order = prefrontal_core::manager::canonical::TranscriptOrder::new(messages);
    let mut sorted: Vec<_> = messages.iter().enumerate().collect();
    sorted.sort_by(|left, right| order.cmp(*left, *right));
    for (_, message) in sorted {
        out.push_str(&format!(
            "[{}] {}\n",
            message.role,
            iso8601(message.created_at)
        ));
        for part in &message.parts {
            match part {
                CanonicalPart::Text { text } | CanonicalPart::Reasoning { text } => {
                    let trimmed = text.trim();
                    if !trimmed.is_empty() {
                        out.push_str(trimmed);
                        out.push('\n');
                    }
                }
                _ => {}
            }
        }
        out.push('\n');
    }
    out
}

/// Atomically write the task-output file. Returns the written path. Best-effort by contract:
/// callers log a failure and proceed (completion is never failed over this file).
pub fn write_task_output(
    task: &ManagerTaskRecord,
    messages: &[CanonicalMessage],
    completed_at_ms: i64,
) -> Result<PathBuf, String> {
    let path =
        task_output_path(task).ok_or("task has no parent_directory to anchor the output path")?;
    let dir = path.parent().ok_or("output path has no parent")?;
    std::fs::create_dir_all(dir).map_err(|e| format!("create {}: {e}", dir.display()))?;
    let content = render_task_output(task, messages, completed_at_ms);
    // Unique temp name PER WRITE (pid + a process-wide counter): the live finalizer and the
    // completing-recovery pass can race on the SAME task in the SAME process, and a shared
    // temp path would let one writer rename the other's partial file into place.
    static WRITE_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = WRITE_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tmp = dir.join(format!(
        ".{}.tmp-{}-{seq}",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("out.md"),
        std::process::id()
    ));
    std::fs::write(&tmp, &content).map_err(|e| format!("write {}: {e}", tmp.display()))?;
    std::fs::rename(&tmp, &path).map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        format!("rename into {}: {e}", path.display())
    })?;
    Ok(path)
}

fn iso8601(ms: i64) -> String {
    // Sub-second precision is dropped: the finalizer only parses the frontmatter
    // agent line, so no parser reads the fractional seconds the legacy format had.
    prefrontal_core::utc_time::iso8601(ms)
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::manager::canonical::StopReason;

    fn msg(role: &str, at: i64, text: &str) -> CanonicalMessage {
        CanonicalMessage {
            notice: false,
            message_id: None,
            role: role.into(),
            parts: vec![CanonicalPart::Text { text: text.into() }],
            created_at: at,
            completed_at: None,
            seq: None,
            is_compaction: false,
            error: None,
        }
    }

    fn task() -> ManagerTaskRecord {
        ManagerTaskRecord {
            background_task_id: "bg_test1".into(),
            agent: Some("council-member".into()),
            session_id: Some("ses_x".into()),
            parent_session_id: Some("ses_p".into()),
            parent_directory: Some(
                prefrontal_test_support::scratch_root()
                    .join("alfonso-tow-test")
                    .to_string_lossy()
                    .into_owned(),
            ),
            ..ManagerTaskRecord::default()
        }
    }

    #[test]
    fn renders_frontmatter_the_ts_finalizer_can_parse() {
        let out = render_task_output(
            &task(),
            &[msg("assistant", 1_700_000_000_000, "hello")],
            1_700_000_100_000,
        );
        // The exact line the TS extractAgentFromFrontmatter greps for.
        assert!(out.starts_with("---\n"), "frontmatter opens");
        assert!(
            out.contains("\nagent: council-member\n"),
            "agent line parseable: {out}"
        );
        assert!(out.contains("task_id: bg_test1"));
        assert!(
            out.contains("[assistant] 2023-11-14T22:13:20Z"),
            "role-tagged transcript: {out}"
        );
        assert!(out.contains("hello"));
    }

    #[test]
    fn transcript_orders_by_time_and_includes_reasoning() {
        let mut m2 = msg("assistant", 2_000, "second");
        m2.parts.push(CanonicalPart::Reasoning {
            text: "thinking".into(),
        });
        m2.parts.push(CanonicalPart::TurnEnd {
            stop_reason: StopReason::Stop,
        });
        let out = render_task_output(&task(), &[m2.clone(), msg("user", 1_000, "first")], 3_000);
        let first_idx = out.find("first").unwrap();
        let second_idx = out.find("second").unwrap();
        assert!(first_idx < second_idx, "time-sorted");
        assert!(out.contains("thinking"), "reasoning included");
    }

    #[test]
    fn writes_atomically_and_returns_the_path() {
        let t = task();
        let written =
            write_task_output(&t, &[msg("assistant", 1_000, "result body")], 2_000).expect("write");
        assert!(written.ends_with(".cortexkit/prefrontal/task-outputs/bg_test1.md"));
        let content = std::fs::read_to_string(&written).unwrap();
        assert!(content.contains("result body"));
        // No temp residue in the directory.
        let dir = written.parent().unwrap();
        let residue = std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .any(|e| e.file_name().to_string_lossy().contains(".tmp-"));
        assert!(!residue, "no temp files left");
        let _ = std::fs::remove_dir_all(t.parent_directory.as_deref().unwrap());
    }

    #[test]
    fn no_parent_directory_is_a_clean_error() {
        let mut t = task();
        t.parent_directory = None;
        assert!(write_task_output(&t, &[], 1_000).is_err());
    }
}
