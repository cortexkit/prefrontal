use std::collections::BTreeSet;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

/// Persisted consult attempt metadata used to validate a consult gather submit.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsultGatherRegistryContext {
    pub git_head: Option<String>,
    pub gather_root: Option<PathBuf>,
    pub allowed_source_tools: Option<BTreeSet<String>>,
    #[serde(default)]
    pub max_package_tokens: Option<usize>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub frozen_excerpts: Vec<crate::consult::service_items::EvidenceIncludeRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub excluded_prefixes: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::ConsultGatherRegistryContext;
    use crate::gather_evidence::{
        final_output::GatherFinalSnippet, prepare_consult_evidence_drafts,
        runtime::final_snippet_draft, snippet::snippet_truncation,
    };
    use prefrontal_core::evidence::types::{
        EvidencePayload, EvidenceUnitDraft, LineRange, SnippetEvidence,
    };

    /// The drafts for `facts.txt`, cited from its first line to `end_line`.
    fn prepare_facts(root: &std::path::Path, end_line: u32) -> Vec<EvidenceUnitDraft> {
        let context = ConsultGatherRegistryContext {
            git_head: Some("head".to_string()),
            gather_root: Some(root.to_path_buf()),
            allowed_source_tools: None,
            max_package_tokens: None,
            frozen_excerpts: Vec::new(),
            excluded_prefixes: Vec::new(),
        };
        let draft = final_snippet_draft(
            "head",
            GatherFinalSnippet {
                id: "facts".to_string(),
                path: "facts.txt".to_string(),
                start_line: 1,
                end_line,
                language: None,
                complete: Some(true),
            },
        );
        prepare_consult_evidence_drafts(&context, draft)
            .unwrap()
            .into_iter()
            .map(|(draft, _)| draft)
            .collect()
    }

    fn snippets(drafts: &[EvidenceUnitDraft]) -> Vec<&SnippetEvidence> {
        drafts
            .iter()
            .filter_map(|draft| match &draft.payload {
                EvidencePayload::Snippet(snippet) => Some(snippet),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn pointed_snippet_retains_short_lines_after_oversized_line() {
        let scratch = prefrontal_test_support::ScratchDir::new("r18-snippet");
        let source = format!("first line\n{}\nlast line\n", "x".repeat(17_000));
        std::fs::write(scratch.path().join("facts.txt"), source).unwrap();
        let drafts = prepare_facts(scratch.path(), 3);
        let spans = snippets(&drafts)
            .into_iter()
            .map(|snippet| (snippet.start_line, snippet.end_line))
            .collect::<Vec<_>>();
        assert_eq!(spans, vec![(1, 1), (2, 2), (3, 3)]);
    }

    #[test]
    fn pointed_snippet_reports_lines_past_the_budget_after_splitting() {
        let scratch = prefrontal_test_support::ScratchDir::new("r18-snippet-budget");
        let source = format!(
            "{}\nshort line\n{}\nlast line\n",
            "x".repeat(17_000),
            "y".repeat(16_000)
        );
        std::fs::write(scratch.path().join("facts.txt"), source).unwrap();
        let drafts = prepare_facts(scratch.path(), 4);
        let snippets = snippets(&drafts);
        assert_eq!(snippets.len(), 2);
        assert_eq!(
            snippets[0].omitted_line_ranges,
            [LineRange {
                start_line: 1,
                end_line: 1
            }]
        );
        assert_eq!((snippets[1].start_line, snippets[1].end_line), (2, 2));
        assert!(snippets[1].text.starts_with("short line\n"));
        assert_eq!(
            snippets[1].omitted_line_ranges,
            [LineRange {
                start_line: 3,
                end_line: 4
            }]
        );
        let (_, _, _, omitted) = snippet_truncation(&drafts).expect("lines were left out");
        assert!(omitted.contains("lines 1-1, lines 3-4"), "{omitted}");
    }
}
