use super::{excerpt_tokens, Path};
use crate::sidekick::lanes::reads::SourceRead;
use std::collections::{BTreeMap, BTreeSet};

const LABEL: &str = "Raw reads, not a submitted answer:\n\n";

/// Salvage only bytes returned by the task's tools. A failed reader has not
/// selected ranges, so keep the raw line formatting and never reopen a file.
pub fn render_raw_reads(root: &Path, reads: &[SourceRead], budget: u64) -> String {
    let mut files = BTreeMap::<_, BTreeSet<_>>::new();
    for read in reads {
        files
            .entry((&read.path, &read.revision))
            .or_default()
            .extend(read.returned_lines());
    }
    let mut out = LABEL.to_string();
    for ((path, revision), lines) in files {
        let relative = path
            .strip_prefix(root)
            .unwrap_or(path)
            .display()
            .to_string();
        let path = match revision {
            Some(revision) => format!("{revision}:{relative}"),
            None => relative,
        };
        let mut lines = lines.into_iter().peekable();
        while let Some((start, first)) = lines.next() {
            let mut body = String::new();
            let mut accepted = String::new();
            let mut current = (start, first);
            loop {
                let (end, line) = current;
                body.push_str(line);
                body.push('\n');
                let block = format!("{path}:{start}-{end}\n{body}\n");
                if excerpt_tokens(&out).saturating_add(excerpt_tokens(&block)) > budget {
                    out.push_str(&accepted);
                    return if out == LABEL { String::new() } else { out };
                }
                accepted = block;
                match lines.peek() {
                    Some((next, _)) if end.checked_add(1) == Some(*next) => {
                        current = lines.next().unwrap();
                    }
                    _ => break,
                }
            }
            out.push_str(&accepted);
        }
    }
    if out == LABEL {
        String::new()
    } else {
        out
    }
}

#[cfg(test)]
mod tests;
