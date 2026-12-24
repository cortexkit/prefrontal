//! A repository's checked-in worker guide, rendered into a mason's first prompt.
//!
//! Repositories may commit `.cortexkit/WORKER.md`: the exact commands for lint,
//! typecheck, test suites and push gates, commands to avoid, and how to confirm a
//! check really ran. A worker that guesses a command (for example a bare package-runner
//! name) can run something unrelated that exits 0 silently and report it as a pass, so
//! the guide is handed to every mason in its first prompt, read from the worker's own
//! worktree so it is the version at the worker's base commit.
use serde_json::{json, Value};
use std::io::{self, Read};
use std::path::Path;

/// Repository-relative location of the worker guide.
pub const WORKER_GUIDE_PATH: &str = ".cortexkit/WORKER.md";
/// Largest guide body rendered into a prompt. A longer file is cut at the last line
/// boundary inside this budget so one oversized guide cannot crowd out the brief.
pub const WORKER_GUIDE_CAP_BYTES: usize = 12 * 1024;
/// Opening tag of the rendered section. Its presence in the first prompt also marks the
/// guide as already delivered, so preparing the same launch again does not repeat it.
const OPEN_TAG: &str = "<repository_worker_guide>";
const CLOSE_TAG: &str = "</repository_worker_guide>";
const CAMPAIGN_CONSTRAINTS_INTRO: &str = "## Campaign constraints\nThese come unchanged from the campaign's draft and apply to every slice. Where they differ from the worker guide above, follow them.";

/// The prompt section for one worktree's guide.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerGuide {
    /// The full section: intro line plus the tagged guide body.
    pub section: String,
    /// `Some((file_bytes, kept_bytes))` when the file exceeded the cap and was cut.
    pub truncated: Option<(usize, usize)>,
}

fn read_bounded<R: Read>(reader: R) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    reader
        .take(WORKER_GUIDE_CAP_BYTES as u64)
        .read_to_end(&mut bytes)?;
    Ok(bytes)
}

fn read_guide(worktree: &Path) -> Option<(Vec<u8>, usize)> {
    #[cfg(unix)]
    let mut file = {
        use std::os::unix::fs::OpenOptionsExt;
        // Do not follow a replaced guide symlink or block opening a FIFO.
        std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(worktree.join(WORKER_GUIDE_PATH))
            .ok()?
    };
    #[cfg(windows)]
    let mut file = {
        use crate::worktree::hydration_fs::windows as rooted;
        let root = rooted::open_directory_path(worktree).ok()?;
        let config = rooted::ancestor(&root, ".cortexkit".as_ref()).ok()?;
        rooted::inspect_child(&config, "WORKER.md".as_ref()).ok()?
    };
    let metadata = file.metadata().ok()?;
    if !metadata.is_file() {
        return None;
    }

    let total_bytes = usize::try_from(metadata.len()).unwrap_or(usize::MAX);
    let expected_bytes = total_bytes.min(WORKER_GUIDE_CAP_BYTES);
    let bytes = read_bounded(&mut file).ok()?;
    // Refuse a file whose length changed while its bounded prefix was being read.
    if bytes.len() != expected_bytes || file.metadata().ok()?.len() != metadata.len() {
        return None;
    }
    Some((bytes, total_bytes))
}

/// Read and render `.cortexkit/WORKER.md` from `worktree`. An absent, unreadable or
/// blank file renders nothing.
pub fn render(worktree: &Path) -> Option<WorkerGuide> {
    let (bytes, total_bytes) = read_guide(worktree)?;
    let contents = String::from_utf8_lossy(&bytes);
    if contents.trim().is_empty() {
        return None;
    }
    let (body, truncated) =
        if total_bytes > WORKER_GUIDE_CAP_BYTES || contents.len() > WORKER_GUIDE_CAP_BYTES {
            let kept = cut_at_line_boundary(&contents, WORKER_GUIDE_CAP_BYTES);
            (kept, Some((total_bytes, kept.len())))
        } else {
            (contents.as_ref(), None)
        };
    // Naming the guide's file in the intro led models to open it even though its
    // whole text is right here. Name the file only when part of it was cut.
    let intro = if truncated.is_some() {
        "This repository's worker guide follows, cut short; the note at its end says where the rest is."
    } else {
        "This repository's worker guide follows in full, so don't read it from disk."
    };
    let mut section = format!(
        "{intro} Run its gates with the exact commands it names.\n{OPEN_TAG}\n{}\n",
        body.trim_end()
    );
    if let Some((total, kept)) = truncated {
        section.push_str(&format!(
            "[{WORKER_GUIDE_PATH} is {total} bytes; only the first {kept} bytes are shown and the rest was cut. Read the file in your worktree for the remainder.]\n"
        ));
    }
    section.push_str(CLOSE_TAG);
    Some(WorkerGuide { section, truncated })
}

/// The longest prefix of `text` that fits in `cap` bytes and ends at a line break. A
/// first line longer than the cap has no such boundary, so it is cut at the last
/// character boundary instead of rendering nothing.
fn cut_at_line_boundary(text: &str, cap: usize) -> &str {
    let mut end = cap.min(text.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    match text[..end].rfind('\n') {
        Some(newline) => &text[..=newline],
        None => &text[..end],
    }
}

/// Put the worktree's guide and the campaign's constraints, in that order, ahead of the
/// brief in the first text part. A repeated preparation does not add either section twice.
pub fn splice(body: &str, guide: Option<&str>, constraints: Option<&str>) -> String {
    let constraints = constraints.filter(|text| !text.trim().is_empty());
    if guide.is_none() && constraints.is_none() {
        return body.to_string();
    }
    let Ok(mut root) = serde_json::from_str::<Value>(body) else {
        return body.to_string();
    };
    let Some(first) = root
        .get_mut("parts")
        .and_then(Value::as_array_mut)
        .and_then(|parts| {
            parts
                .iter_mut()
                .find(|part| part.get("type").and_then(Value::as_str) == Some("text"))
        })
    else {
        return body.to_string();
    };
    let existing = first.get("text").and_then(Value::as_str).unwrap_or("");
    let has_guide = existing.contains(OPEN_TAG);
    let guide = guide.filter(|_| !has_guide);
    let constraints = constraints.filter(|_| !existing.contains(CAMPAIGN_CONSTRAINTS_INTRO));
    let text = match (guide, constraints) {
        (Some(guide), Some(text)) => {
            format!("{guide}\n\n{CAMPAIGN_CONSTRAINTS_INTRO}\n\n{text}\n\n{existing}")
        }
        (Some(guide), None) => format!("{guide}\n\n{existing}"),
        (None, Some(text)) => {
            // A launch prepared before constraints were available may already have the guide.
            match has_guide.then(|| existing.split_once(CLOSE_TAG)).flatten() {
                Some((before, after)) => {
                    format!("{before}{CLOSE_TAG}\n\n{CAMPAIGN_CONSTRAINTS_INTRO}\n\n{text}{after}")
                }
                None => format!("{CAMPAIGN_CONSTRAINTS_INTRO}\n\n{text}\n\n{existing}"),
            }
        }
        (None, None) => return body.to_string(),
    };
    first["text"] = json!(text);
    serde_json::to_string(&root).unwrap_or_else(|_| body.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(name: &str) -> std::path::PathBuf {
        let path = prefrontal_core_store::scratch_root().join(format!(
            "worker-guide-{name}-{}-{}",
            std::process::id(),
            rand_core::RngCore::next_u64(&mut rand_core::OsRng)
        ));
        std::fs::create_dir_all(path.join(".cortexkit")).unwrap();
        path
    }

    #[test]
    fn absent_or_blank_guide_renders_nothing() {
        let root = scratch("absent");
        assert_eq!(render(&root), None);
        std::fs::write(root.join(WORKER_GUIDE_PATH), "  \n\n").unwrap();
        assert_eq!(render(&root), None);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn guide_renders_with_intro_line_and_full_body() {
        let root = scratch("small");
        std::fs::write(root.join(WORKER_GUIDE_PATH), "# Gates\n- `bun run lint`\n").unwrap();
        let guide = render(&root).unwrap();
        assert_eq!(guide.truncated, None);
        assert!(guide.section.starts_with(
            "This repository's worker guide follows in full, so don't read it from disk."
        ));
        // Naming the file's path invited models to open it anyway.
        assert!(!guide.section.contains(WORKER_GUIDE_PATH));
        assert!(
            guide.section.contains(
                "<repository_worker_guide>\n# Gates\n- `bun run lint`\n</repository_worker_guide>"
            ),
            "{}",
            guide.section
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn oversize_guide_is_cut_at_a_line_boundary_with_a_note() {
        let root = scratch("oversize");
        // 100-byte lines: the cap falls mid-line, so the cut must back up to the
        // previous line break rather than splitting a command.
        let line = format!("{}\n", "x".repeat(99));
        let contents = line.repeat(200);
        std::fs::write(root.join(WORKER_GUIDE_PATH), &contents).unwrap();
        let guide = render(&root).unwrap();
        let kept = (WORKER_GUIDE_CAP_BYTES / 100) * 100;
        assert_eq!(guide.truncated, Some((contents.len(), kept)));
        let body = guide
            .section
            .split("<repository_worker_guide>\n")
            .nth(1)
            .unwrap()
            .split("\n[")
            .next()
            .unwrap();
        assert_eq!(body.len() + 1, kept, "the kept body ends on a whole line");
        assert!(body.lines().all(|l| l.len() == 99));
        assert!(guide.section.contains(&format!(
            "[.cortexkit/WORKER.md is {} bytes; only the first {kept} bytes are shown and the rest was cut.",
            contents.len()
        )));
        assert!(guide.section.ends_with("</repository_worker_guide>"));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn render_does_not_follow_worker_guide_symlinks() {
        use std::os::unix::fs::symlink;

        let root = scratch("symlink");
        let target = root.join("external-guide.md");
        std::fs::write(&target, "# External guide\nDo not load this file.\n").unwrap();
        symlink(&target, root.join(WORKER_GUIDE_PATH)).unwrap();

        assert_eq!(render(&root), None);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn bounded_reader_never_consumes_more_than_the_guide_cap() {
        struct CountingReader {
            remaining: usize,
            bytes_read: usize,
        }

        impl Read for CountingReader {
            fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
                let count = self.remaining.min(buffer.len());
                buffer[..count].fill(b'x');
                self.remaining -= count;
                self.bytes_read += count;
                Ok(count)
            }
        }

        let mut reader = CountingReader {
            remaining: WORKER_GUIDE_CAP_BYTES + 1,
            bytes_read: 0,
        };
        let bytes = read_bounded(&mut reader).unwrap();

        assert_eq!(bytes.len(), WORKER_GUIDE_CAP_BYTES);
        assert_eq!(reader.bytes_read, WORKER_GUIDE_CAP_BYTES);
        assert_eq!(reader.remaining, 1);
    }

    #[test]
    fn splice_prepends_once_to_the_first_text_part() {
        let body = json!({"parts":[{"type":"file"},{"type":"text","text":"BRIEF"}]}).to_string();
        let section = "intro\n<repository_worker_guide>\nG\n</repository_worker_guide>";
        let once = splice(&body, Some(section), None);
        let parsed: Value = serde_json::from_str(&once).unwrap();
        assert_eq!(parsed["parts"][1]["text"], format!("{section}\n\nBRIEF"));
        assert_eq!(
            splice(&once, Some(section), None),
            once,
            "a second splice must not repeat the guide"
        );
        assert_eq!(splice("not json", Some(section), None), "not json");
    }

    #[test]
    fn splice_campaign_constraints_with_no_guide_or_an_already_embedded_guide() {
        let body = json!({"parts":[{"type":"text","text":"BRIEF"}]}).to_string();
        let guide = "intro\n<repository_worker_guide>\nG\n</repository_worker_guide>";
        let guided = splice(&body, Some(guide), None);
        assert_eq!(splice(&guided, Some(guide), Some(" \r\n")), guided);
        assert_eq!(splice(&body, None, Some(" \r\n")), body);

        let constraints = "Keep the original  spaces.\r\n";
        for (original, guide) in [(&body, None), (&guided, Some(guide))] {
            let once = splice(original, guide, Some(constraints));
            let parsed: Value = serde_json::from_str(&once).unwrap();
            let expected = format!("{CAMPAIGN_CONSTRAINTS_INTRO}\n\n{constraints}\n\nBRIEF");
            let expected = match guide {
                Some(guide) => format!("{guide}\n\n{expected}"),
                None => expected,
            };
            assert_eq!(parsed["parts"][0]["text"], expected);
            assert_eq!(splice(&once, guide, Some(constraints)), once);
        }
    }
}
