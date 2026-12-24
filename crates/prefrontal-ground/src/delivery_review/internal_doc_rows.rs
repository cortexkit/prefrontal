//! One internal-doc preview row each, and the bounded list they form.

use super::*;

/// How a preview row ends when settle copies the file from the worktree
/// because it was too large to store with the delivery.
pub(super) const WORKTREE_COPY_AT_SETTLE: &str =
    "settle copies it from the worktree while the worktree exists";

pub fn internal_doc_row(
    doc: &crate::internal_docs::InternalDoc,
    collision_destination: Option<&str>,
) -> String {
    let mut row = format!("  {} · {} bytes", doc.path, doc.size);
    if let Some(reason) = crate::internal_docs::settlement_blocking_reason(doc) {
        let prefix = format!("{}: ", doc.path);
        row.push_str(&format!(
            " · REFUSED: {}",
            reason.strip_prefix(&prefix).unwrap_or(&reason)
        ));
    } else if let Some(reason) = doc.skip_reason() {
        if crate::internal_docs::settles_from_worktree(&doc.path, reason, doc.size) {
            let label = crate::internal_docs::reason_label(reason);
            row.push_str(&format!(
                " · not stored with the delivery ({label}); {WORKTREE_COPY_AT_SETTLE}"
            ));
        } else {
            let label = crate::internal_docs::reason_label(reason);
            row.push_str(&format!(" · not carried: {label}"));
        }
    } else if let Some(reason) = doc.refusal.as_deref() {
        row.push_str(&format!(" · REFUSED: {reason}"));
    }
    if doc.uncarried {
        // A row that already names why the file wasn't carried only adds the
        // consequence, so "not carried" appears once.
        row.push_str(if row.contains(" · not carried: ") {
            " · will be deleted with the worktree"
        } else {
            " · not carried: will be deleted with the worktree"
        });
    }
    if let Some(destination) = collision_destination {
        row.push_str(&format!(" · COLLISION: incoming written to {destination}"));
    }
    row
}

pub(super) fn append_internal_doc_rows(
    section: &mut String,
    rows: &[String],
    byte_budget: usize,
    notice: &str,
    cap_file_count: usize,
) {
    let mut shown_cap_files = 0;
    for row in rows {
        let line = format!("{row}\n");
        if section.len() + line.len() + 160 > byte_budget {
            if shown_cap_files < cap_file_count {
                section.push_str(&format!(
                    "{}\n",
                    internal_doc_cap_overflow(cap_file_count - shown_cap_files)
                ));
            } else {
                section.push_str(&format!("  {notice}\n"));
            }
            break;
        }
        section.push_str(&line);
        if row.ends_with(WORKTREE_COPY_AT_SETTLE) {
            shown_cap_files += 1;
        }
    }
}
