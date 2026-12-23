//! Comparison evidence is reserved before optional whole-file context.

use std::io::{BufRead, BufReader, Read};
use std::path::Path;

use prefrontal_process::Command;

use prefrontal_core::evidence::types::{
    EvidencePayload, EvidenceSource, EvidenceUnitDraft, GitFactEvidence, GitFactKind,
};
use serde_json::json;

pub const SOURCE_TOOL: &str = "consult.comparison_diff";
const PER_FILE_BYTES: usize = 8_000;
const CUT_NOTE: &str = "COMPARISON DIFF TRUNCATED";

mod git_output;
use git_output::{read_git, End};

/// Return no evidence for ordinary requests. Freeze comparison endpoints as
/// full commit IDs, interpreting HEAD relative to the evidence pin.
pub fn prepare(
    root: &Path,
    prompt: &str,
    pinned_head: &str,
    paths: &[String],
    max_tokens: usize,
) -> Result<Option<EvidenceUnitDraft>, String> {
    let Some((base, head)) =
        super::partition_scope::prompt_commit_range(prompt, root, Some(pinned_head))
    else {
        return Ok(None);
    };
    let range = format!("{base}..{head}");
    let git = |extra: &str| {
        let mut command = Command::git();
        command
            .current_dir(root)
            .args([
                "--literal-pathspecs",
                "diff",
                "--no-ext-diff",
                "--no-textconv",
                "--no-color",
                "--no-renames",
            ])
            .arg(extra)
            .args([base.as_str(), head.as_str(), "--"])
            .args(paths);
        command
    };
    let mut text = format!("Comparison diff {range}\n");
    // Leave room for the evidence wrapper as well as the text it contains.
    let cap = max_tokens.saturating_mul(3).saturating_sub(1_024);
    let patch_cap = cap.saturating_sub(text.len());
    let cannot_read = |error: std::io::Error| format!("cannot read comparison {range}: {error}");
    let inventory_unmeetable = || {
        format!("comparison_diff_budget_unmeetable: {range} changed-file inventory leaves no room for patch evidence within {max_tokens} tokens")
    };
    read_git(git("--unified=3"), &range, |mut patch| {
        let prefix = read_prefix(&mut patch, patch_cap).map_err(cannot_read)?;
        if text.len() <= cap && prefix.len() <= patch_cap {
            let decoded = String::from_utf8_lossy(&prefix);
            if decoded.len() <= patch_cap {
                text.push_str(if decoded.is_empty() {
                    "(no changes)\n"
                } else {
                    &decoded
                });
                return Ok(((), End::Eof));
            }
        }

        let inventory_heading = format!(
            "\n{CUT_NOTE}: per-file patch excerpts are capped at {PER_FILE_BYTES} bytes and the total diff reservation; long patch lines are clipped at 512 bytes. Hunk headers retain original counts, not excerpt counts. Omitted line tails, hunks and files are not evidence of unchanged code. Complete changed-file inventory (+lines, -lines, path; '-' means binary):\n"
        );
        let stats_cap = patch_cap
            .checked_sub(inventory_heading.len() + 256)
            .ok_or_else(inventory_unmeetable)?;
        let stats = read_git(git("--numstat"), &range, |mut stats| {
            let bytes = read_prefix(&mut stats, stats_cap).map_err(cannot_read)?;
            if bytes.len() > stats_cap {
                return Err(inventory_unmeetable());
            }
            Ok((bytes, End::Eof))
        })?;
        let stats = String::from_utf8_lossy(&stats);
        let remaining = stats_cap
            .checked_sub(stats.len())
            .ok_or_else(inventory_unmeetable)?
            + 256;
        // Replay the bounded lookahead from the same patch stream before reading more Git output.
        let end = append_excerpts(
            BufReader::new(std::io::Cursor::new(prefix).chain(patch)),
            &mut text,
            remaining,
        )
        .map_err(cannot_read)?;
        text.push_str(&inventory_heading);
        text.push_str(&stats);
        Ok(((), end))
    })?;
    Ok(Some(EvidenceUnitDraft {
        payload: EvidencePayload::GitFact(GitFactEvidence {
            fact: GitFactKind::Diff,
            ref_: range.clone(),
            path: None,
            line_range: None,
            text,
        }),
        source: EvidenceSource {
            tool: SOURCE_TOOL.to_string(),
            args: json!({ "base": base, "head": head, "paths": paths, "maxTokens": max_tokens }),
        },
        gathered_at_git_head: pinned_head.to_string(),
        supersedes: Vec::new(),
    }))
}

fn read_prefix(input: &mut impl Read, cap: usize) -> std::io::Result<Vec<u8>> {
    let mut prefix = Vec::new();
    input
        .take(cap.saturating_add(1) as u64)
        .read_to_end(&mut prefix)?;
    Ok(prefix)
}

fn append_excerpts(
    mut patch: impl BufRead,
    text: &mut String,
    mut remaining: usize,
) -> std::io::Result<End> {
    const FILE_HEADER: &[u8] = b"diff --git ";
    const LINE_LIMIT: usize = 512;
    // Up to four UTF-8 bytes may straddle the clipping threshold.
    const LOOKAHEAD: usize = LINE_LIMIT + 4;
    const CLIP_MARKER: &str = " [line clipped]\n";

    let mut line = Vec::with_capacity(LOOKAHEAD);
    let mut file_remaining = PER_FILE_BYTES;
    let mut file_cut = false;
    while remaining > 0 && (!file_cut || remaining >= FILE_HEADER.len()) {
        line.clear();
        let limit = if file_cut {
            FILE_HEADER.len()
        } else {
            LOOKAHEAD
        };
        if (&mut patch)
            .take(limit as u64)
            .read_until(b'\n', &mut line)?
            == 0
        {
            return Ok(End::Eof);
        }
        // File boundaries come from Git, not from filenames (which Git quotes).
        if line.starts_with(FILE_HEADER) {
            file_remaining = PER_FILE_BYTES;
            if file_cut {
                (&mut patch)
                    .take((LOOKAHEAD - limit) as u64)
                    .read_until(b'\n', &mut line)?;
                file_cut = false;
            }
        }
        if !file_cut {
            let decoded = String::from_utf8_lossy(&line);
            let (excerpt, marker) = if decoded.len() > LINE_LIMIT {
                let end = decoded.floor_char_boundary(490);
                (&decoded[..end], CLIP_MARKER)
            } else {
                (decoded.as_ref(), "")
            };
            let bytes = excerpt.len() + marker.len();
            if bytes > remaining.min(file_remaining) {
                file_cut = true;
            } else {
                text.push_str(excerpt);
                text.push_str(marker);
                remaining -= bytes;
                file_remaining -= bytes;
            }
        }
        if remaining == 0 || (file_cut && remaining < FILE_HEADER.len()) {
            return Ok(End::Cut);
        }
        if !line.ends_with(b"\n") {
            patch.skip_until(b'\n')?;
        }
    }
    Ok(End::Cut)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn comparison_patch_probe_reads_at_most_one_byte_past_cap() {
        let mut patch = Cursor::new(vec![b'x'; 2_000_000]);
        assert_eq!(read_prefix(&mut patch, 4096).unwrap().len(), 4097);
        assert_eq!(patch.position(), 4097);
    }

    #[test]
    fn comparison_excerpts_stop_mid_line_when_total_reservation_is_spent() {
        let header = "diff --git a/large b/large\n";
        let raw = format!(
            "{header}+{}\ndiff --git a/later b/later\n",
            "💡".repeat(500_000)
        );
        let expected = format!("{header}+{} [line clipped]\n", "💡".repeat(122));
        let mut patch = BufReader::with_capacity(64, Cursor::new(raw.as_bytes()));
        let mut output = String::new();
        assert_eq!(
            append_excerpts(&mut patch, &mut output, expected.len()).unwrap(),
            End::Cut
        );
        assert_eq!(output, expected);
        assert!(
            patch.get_ref().position() < 600,
            "read past the clipped line prefix"
        );
    }

    #[test]
    fn comparison_excerpts_skip_a_capped_file_but_keep_the_next_file() {
        let header = "diff --git a/large b/large\n";
        let line = format!("+{}\n", "x".repeat(498));
        let next = "diff --git a/later b/later\n+more\n";
        let raw = format!("{header}{}{next}", line.repeat(100));
        let mut output = String::new();
        let end = append_excerpts(BufReader::new(raw.as_bytes()), &mut output, 9_000).unwrap();
        assert_eq!(end, End::Eof);
        assert_eq!(output, format!("{header}{}{next}", line.repeat(15)));
    }
}
