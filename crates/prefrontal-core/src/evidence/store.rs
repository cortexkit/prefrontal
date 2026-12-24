//! In-memory, append-only Evidence IR accumulator for one gather.

use std::collections::BTreeSet;
use std::error::Error;
use std::fmt;

use crate::evidence::types::{EvidencePayload, EvidenceUnit, EvidenceUnitDraft};

#[derive(Debug, Clone, Default)]
pub struct EvidenceStore {
    units: Vec<EvidenceUnit>,
    superseded: BTreeSet<String>,
    has_interpretation: bool,
}

impl crate::held_memory::HeldBytes for EvidenceStore {
    fn held_bytes(&self, meter: &mut crate::held_memory::Meter) -> usize {
        crate::held_memory::serialized_bytes(&self.units) + self.superseded.held_bytes(meter)
    }
}

impl EvidenceStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn append(&mut self, draft: EvidenceUnitDraft) -> Result<EvidenceUnit, EvidenceStoreError> {
        if matches!(draft.payload, EvidencePayload::Interpretation(_)) && self.has_interpretation {
            return Err(EvidenceStoreError::SecondInterpretation);
        }

        let mut seen_supersedes = BTreeSet::new();
        for id in &draft.supersedes {
            if !seen_supersedes.insert(id.clone()) {
                return Err(EvidenceStoreError::DuplicateSupersedes(id.clone()));
            }
        }

        let known: BTreeSet<&str> = self.units.iter().map(|unit| unit.id.as_str()).collect();
        let unknown: Vec<String> = draft
            .supersedes
            .iter()
            .filter(|id| !known.contains(id.as_str()))
            .cloned()
            .collect();
        if !unknown.is_empty() {
            return Err(EvidenceStoreError::UnknownSupersedes(unknown));
        }

        // Containment dedup: a Snippet whose (path, range) is fully contained in an
        // existing live (non-superseded) Snippet for the same path would re-feed
        // identical bytes the panel already has. Skip the append and return the
        // existing unit's id: the same contract the source-fingerprint dedup uses.
        // A superseding unit (supersedes set) always lands: corrections must not be
        // dropped. Exact containment only; partial cross-round overlaps append
        // normally (merging them would need text splicing and id re-anchoring).
        if draft.supersedes.is_empty() {
            if let EvidencePayload::Snippet(snippet) = &draft.payload {
                if let Some(existing_id) = self.contained_live_snippet_id(snippet) {
                    let existing = self
                        .units
                        .iter()
                        .find(|unit| unit.id == existing_id)
                        .expect("contained live snippet id resolves");
                    return Ok(existing.clone());
                }
            }
        }

        let unit = EvidenceUnit::from_draft(self.next_id(), draft);
        if matches!(unit.payload, EvidencePayload::Interpretation(_)) {
            self.has_interpretation = true;
        }
        for id in &unit.supersedes {
            self.superseded.insert(id.clone());
        }
        self.units.push(unit.clone());
        Ok(unit)
    }

    pub fn next_id(&self) -> String {
        format!("ev-{}", self.units.len() + 1)
    }

    pub fn units(&self) -> &[EvidenceUnit] {
        &self.units
    }

    pub fn units_cloned(&self) -> Vec<EvidenceUnit> {
        self.units.clone()
    }

    pub fn live_units(&self) -> Vec<&EvidenceUnit> {
        self.units
            .iter()
            .filter(|unit| !self.superseded.contains(&unit.id))
            .collect()
    }

    pub fn superseded_ids(&self) -> &BTreeSet<String> {
        &self.superseded
    }

    /// Reuse a contained unit only when the requested bytes are identical.
    /// Applied-tree changes must receive a new id even if their range is stable.
    fn contained_live_snippet_id(
        &self,
        requested: &crate::evidence::types::SnippetEvidence,
    ) -> Option<String> {
        self.units.iter().find_map(|unit| {
            if self.superseded.contains(&unit.id) {
                return None;
            }
            let EvidencePayload::Snippet(existing) = &unit.payload else {
                return None;
            };
            if existing.path != requested.path
                || existing.start_line > requested.start_line
                || existing.end_line < requested.end_line
            {
                return None;
            }
            let start_offset = requested.start_line - existing.start_line;
            let end_offset = requested.end_line - existing.start_line + 1;
            let matching_text = line_slice(&existing.text, start_offset, end_offset)?;
            (matching_text == requested.text).then(|| unit.id.clone())
        })
    }
}

fn line_slice(text: &str, start_offset: u32, end_offset: u32) -> Option<&str> {
    let segments = text.split_inclusive(char::from(10)).collect::<Vec<_>>();
    let start = usize::try_from(start_offset).ok()?;
    let end = usize::try_from(end_offset).ok()?;
    if start >= end || end > segments.len() {
        return None;
    }
    let start_byte = segments[..start]
        .iter()
        .map(|segment| segment.len())
        .sum::<usize>();
    let end_byte = start_byte
        + segments[start..end]
            .iter()
            .map(|segment| segment.len())
            .sum::<usize>();
    text.get(start_byte..end_byte)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EvidenceStoreError {
    SecondInterpretation,
    UnknownSupersedes(Vec<String>),
    DuplicateSupersedes(String),
}

impl fmt::Display for EvidenceStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EvidenceStoreError::SecondInterpretation => write!(
                f,
                "each gather may record exactly one interpretation unit; do not record a second interpretation, record evidence or omissions instead"
            ),
            EvidenceStoreError::UnknownSupersedes(ids) => write!(
                f,
                "supersedes references unknown evidence id(s): {}; supersedes may only name ids already recorded in this gather",
                ids.join(", ")
            ),
            EvidenceStoreError::DuplicateSupersedes(id) => write!(
                f,
                "supersedes lists {id} more than once; each superseded evidence id should appear once"
            ),
        }
    }
}

impl Error for EvidenceStoreError {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evidence::types::{
        EvidencePayload, EvidenceSource, InterpretationEvidence, SnippetEvidence,
    };
    use serde_json::json;

    fn source(tool: &str) -> EvidenceSource {
        EvidenceSource {
            tool: tool.to_string(),
            args: json!({ "q": tool }),
        }
    }

    fn snippet(path: &str) -> EvidenceUnitDraft {
        EvidenceUnitDraft {
            payload: EvidencePayload::Snippet(SnippetEvidence {
                path: path.to_string(),
                lang: "rust".to_string(),
                start_line: 1,
                end_line: 2,
                content_sha256: format!("sha-{path}"),
                text: "fn demo() {}\n".to_string(),
                file_total_lines: 0,
                complete: None,
                truncated: false,
                omitted_line_ranges: Vec::new(),
                source_sha256: None,
            }),
            source: source("read"),
            gathered_at_git_head: "head-a".to_string(),
            supersedes: Vec::new(),
        }
    }

    fn snippet_range(path: &str, start_line: u32, end_line: u32) -> EvidenceUnitDraft {
        EvidenceUnitDraft {
            payload: EvidencePayload::Snippet(SnippetEvidence {
                path: path.to_string(),
                lang: "rust".to_string(),
                start_line,
                end_line,
                content_sha256: format!("sha-{path}-{start_line}-{end_line}"),
                text: (start_line..=end_line)
                    .map(|line| format!("// line {line}\n"))
                    .collect(),
                file_total_lines: 0,
                complete: None,
                truncated: false,
                omitted_line_ranges: Vec::new(),
                source_sha256: None,
            }),
            source: source("read"),
            gathered_at_git_head: "head-a".to_string(),
            supersedes: Vec::new(),
        }
    }

    fn interpretation() -> EvidenceUnitDraft {
        EvidenceUnitDraft {
            payload: EvidencePayload::Interpretation(InterpretationEvidence {
                request_as_understood: "Explain the parser.".to_string(),
                scope_resolved: vec!["src".to_string()],
            }),
            source: source("prompt"),
            gathered_at_git_head: "head-a".to_string(),
            supersedes: Vec::new(),
        }
    }

    #[test]
    fn assigns_sequential_ids() {
        let mut store = EvidenceStore::new();
        assert_eq!(store.append(snippet("src/a.rs")).unwrap().id, "ev-1");
        assert_eq!(store.append(snippet("src/b.rs")).unwrap().id, "ev-2");
        assert_eq!(store.next_id(), "ev-3");
    }

    #[test]
    fn rejects_supersedes_unknown_id() {
        let mut store = EvidenceStore::new();
        let mut draft = snippet("src/a.rs");
        draft.supersedes = vec!["ev-9".to_string()];
        let err = store.append(draft).unwrap_err();
        assert_eq!(
            err,
            EvidenceStoreError::UnknownSupersedes(vec!["ev-9".to_string()])
        );
        assert!(store.units().is_empty());
    }

    #[test]
    fn rejects_second_interpretation() {
        let mut store = EvidenceStore::new();
        assert_eq!(store.append(interpretation()).unwrap().id, "ev-1");
        let err = store.append(interpretation()).unwrap_err();
        assert_eq!(err, EvidenceStoreError::SecondInterpretation);
        assert_eq!(store.units().len(), 1);
    }

    #[test]
    fn tracks_live_and_superseded_units() {
        let mut store = EvidenceStore::new();
        let old = store.append(snippet("src/a.rs")).unwrap();
        let mut replacement = snippet("src/a.rs");
        replacement.supersedes = vec![old.id.clone()];
        let new = store.append(replacement).unwrap();

        assert!(store.superseded_ids().contains(&old.id));
        assert!(!store.superseded_ids().contains(&new.id));
        assert_eq!(
            store.superseded_ids().iter().collect::<Vec<_>>(),
            vec!["ev-1"]
        );
        assert_eq!(store.live_units()[0].id, "ev-2");
    }

    #[test]
    fn contained_snippet_returns_existing_unit_id_without_appending() {
        let mut store = EvidenceStore::new();
        let outer = store.append(snippet_range("src/lib.rs", 23, 112)).unwrap();
        assert_eq!(outer.id, "ev-1");
        assert_eq!(store.units().len(), 1);

        // A strict subset of the outer range: same bytes would be re-fed.
        let contained = store.append(snippet_range("src/lib.rs", 68, 84)).unwrap();
        assert_eq!(
            contained.id, "ev-1",
            "contained snippet returns the existing id"
        );
        assert_eq!(
            store.units().len(),
            1,
            "no new unit appended for a contained range"
        );
    }

    #[test]
    fn changed_bytes_in_a_contained_range_receive_a_new_id() {
        let mut store = EvidenceStore::new();
        let outer = store.append(snippet_range("src/lib.rs", 23, 112)).unwrap();
        let mut changed = snippet_range("src/lib.rs", 68, 84);
        if let EvidencePayload::Snippet(snippet) = &mut changed.payload {
            snippet.text = (68..=84)
                .map(|line| format!("// changed line {line}\n"))
                .collect();
        }
        let replacement = store.append(changed).unwrap();
        assert_ne!(replacement.id, outer.id);
        assert_eq!(replacement.id, "ev-2");
    }

    #[test]
    fn disjoint_snippet_ranges_append_normally() {
        let mut store = EvidenceStore::new();
        let first = store.append(snippet_range("src/lib.rs", 10, 20)).unwrap();
        let second = store.append(snippet_range("src/lib.rs", 50, 60)).unwrap();
        assert_ne!(first.id, second.id);
        assert_eq!(store.units().len(), 2);
    }

    #[test]
    fn partial_overlap_appends_normally() {
        let mut store = EvidenceStore::new();
        let first = store.append(snippet_range("src/lib.rs", 10, 30)).unwrap();
        // Partial overlap (not full containment) must append: merging would need
        // text splicing and id re-anchoring, which is out of scope.
        let second = store.append(snippet_range("src/lib.rs", 25, 40)).unwrap();
        assert_ne!(first.id, second.id);
        assert_eq!(store.units().len(), 2);
    }

    #[test]
    fn superseding_contained_snippet_still_appends() {
        let mut store = EvidenceStore::new();
        let original = store.append(snippet_range("src/lib.rs", 10, 30)).unwrap();
        assert_eq!(original.id, "ev-1");

        // A correction that supersedes ev-1 and happens to be contained in it must
        // still land: corrections always win over the containment dedup.
        let mut correction = snippet_range("src/lib.rs", 15, 25);
        correction.supersedes = vec![original.id.clone()];
        let replacement = store.append(correction).unwrap();
        assert_ne!(replacement.id, original.id);
        assert_eq!(store.units().len(), 2);
        assert!(store.superseded_ids().contains(&original.id));
        assert!(!store.superseded_ids().contains(&replacement.id));
    }

    #[test]
    fn contained_snippet_skips_superseded_outer_unit() {
        let mut store = EvidenceStore::new();
        let outer = store.append(snippet_range("src/lib.rs", 10, 40)).unwrap();
        let mut correction = snippet_range("src/lib.rs", 10, 40);
        correction.supersedes = vec![outer.id.clone()];
        let replacement = store.append(correction).unwrap();
        // outer is now superseded; a contained range must not match it. The
        // replacement [10-40] is live and contains [15-25], so the dedup returns
        // the replacement id: proving the superseded outer was skipped.
        let contained = store.append(snippet_range("src/lib.rs", 15, 25)).unwrap();
        assert_eq!(
            contained.id, replacement.id,
            "contained range dedups to the live replacement, not the superseded outer"
        );
        assert_ne!(
            contained.id, outer.id,
            "superseded outer is not a dedup target"
        );
        assert_eq!(store.units().len(), 2);
    }
}
