use std::{io::BufRead, path::PathBuf};

use serde::Deserialize;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Source {
    Recorded,
    Synthetic,
}

pub(super) struct Probe {
    pub(super) source: Source,
    pub(super) line: Option<usize>,
    pub(super) query: String,
    pub(super) expected: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SetEntry {
    query: String,
    expected: Vec<String>,
    scope: String,
}

impl SetEntry {
    pub(super) fn into_scoped_probe(
        self,
        line: usize,
        workspace: &std::path::Path,
    ) -> Result<(Option<PathBuf>, Probe), String> {
        let project = if self.scope == "global" {
            None
        } else {
            let root = workspace.join(&self.scope);
            if !root.is_dir() {
                return Err(format!(
                    "line {line}: project scope is unavailable: {}",
                    root.display()
                ));
            }
            Some(root)
        };
        Ok((
            project,
            Probe {
                source: Source::Synthetic,
                line: Some(line),
                query: self.query,
                expected: self.expected,
            },
        ))
    }
}

pub(super) fn load_set(reader: impl BufRead) -> Result<Vec<(usize, SetEntry)>, String> {
    let mut entries = Vec::new();
    for (index, line) in reader.lines().enumerate() {
        let number = index + 1;
        let line = line.map_err(|error| format!("line {number}: {error}"))?;
        if line.trim().is_empty() {
            continue;
        }
        let entry: SetEntry =
            serde_json::from_str(&line).map_err(|error| format!("line {number}: {error}"))?;
        if entry.query.trim().is_empty() {
            return Err(format!("line {number}: query is empty"));
        }
        if entry
            .expected
            .iter()
            .any(|id| id.is_empty() || id.trim() != id)
        {
            return Err(format!(
                "line {number}: expected IDs must be nonempty and trimmed"
            ));
        }
        if matches!(entry.scope.as_str(), "" | "." | "..")
            || !entry
                .scope
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        {
            return Err(format!(
                "line {number}: scope must be global or a repository directory name"
            ));
        }
        entries.push((number, entry));
    }
    if entries.is_empty() {
        return Err("the evaluation set contains no judgments".into());
    }
    Ok(entries)
}

#[test]
fn loads_alternative_ids_and_no_answer_rows_with_source_lines() {
    use prefrontal_test_support::ScratchDir;

    let workspace = ScratchDir::new("knowhow-eval-judgments");
    let repo = workspace.path().join("project");
    std::fs::create_dir(&repo).unwrap();
    let data = r#"{"query":"one?","expected":["a","b"],"scope":"project"}

{"query":"two?","expected":[],"scope":"global"}"#;
    let mut entries = load_set(data.as_bytes()).unwrap().into_iter();
    let (line, entry) = entries.next().unwrap();
    let (project, probe) = entry.into_scoped_probe(line, workspace.path()).unwrap();
    assert_eq!(project, Some(repo));
    assert_eq!(probe.line, Some(1));
    assert_eq!(probe.query, "one?");
    assert_eq!(probe.expected, ["a", "b"]);
    let (line, entry) = entries.next().unwrap();
    let (project, probe) = entry.into_scoped_probe(line, workspace.path()).unwrap();
    assert_eq!(project, None);
    assert_eq!(probe.line, Some(3));
    assert!(probe.expected.is_empty());
    assert!(entries.next().is_none());
}

#[test]
fn rejects_malformed_or_ambiguous_judgments() {
    for (input, message) in [
        ("\n{", "line 2:"),
        (
            r#"{"query":"q","scope":"global"}"#,
            "missing field `expected`",
        ),
        (
            r#"{"query":" ","expected":[],"scope":"global"}"#,
            "query is empty",
        ),
        (
            r#"{"query":"q","expected":[" "],"scope":"global"}"#,
            "IDs must be nonempty and trimmed",
        ),
        (
            r#"{"query":"q","expected":[],"scope":"../outside"}"#,
            "scope must be global",
        ),
        ("\n", "no judgments"),
    ] {
        let error = load_set(input.as_bytes()).unwrap_err();
        assert!(error.contains(message), "{error}");
    }
}
