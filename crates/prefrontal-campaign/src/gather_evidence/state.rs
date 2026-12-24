use prefrontal_core::held_memory::HeldBytes;
use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use prefrontal_core::evidence::store::EvidenceStore;
use prefrontal_core::evidence::types::{EvidenceUnit, EvidenceUnitDraft};
use serde::{Deserialize, Serialize};

use crate::gather_evidence::snippet::SnippetRoot;
use crate::gather_evidence::validation::EvidenceRuntimeError;

use super::prepare_active_evidence;

/// Private, in-memory record for one currently active gather.
///
/// Partial evidence is intentionally process-local. The rendered package and
/// gather log remain the durable artifacts, so a restart must not recreate a
/// half-complete in-memory gather.
#[derive(Debug, Clone)]
struct ActiveEvidenceGather {
    gather_id: String,
    git_head: Option<String>,
    allowed_source_tools: Option<BTreeSet<String>>,
    /// Held for the whole gather so workspace members are discovered once.
    gather_root: Option<SnippetRoot>,
    max_package_tokens: Option<usize>,
    store: EvidenceStore,
    canary_rejections: u32,
}

/// The exact source constraints stamped when an active gather begins.
///
/// This is a value snapshot, not a borrow of the registry or its mutex, so a
/// submission seam can resolve source text without receiving domain state.
#[derive(Debug, Clone)]
pub struct GatherEvidenceSubmissionContext {
    git_head: Option<String>,
    allowed_source_tools: Option<BTreeSet<String>>,
    gather_root: Option<SnippetRoot>,
    max_package_tokens: Option<usize>,
}

impl GatherEvidenceSubmissionContext {
    pub fn git_head(&self) -> Option<&str> {
        self.git_head.as_deref()
    }

    pub fn allowed_source_tools(&self) -> Option<&BTreeSet<String>> {
        self.allowed_source_tools.as_ref()
    }

    pub fn gather_root(&self) -> Option<&SnippetRoot> {
        self.gather_root.as_ref()
    }

    pub fn max_package_tokens(&self) -> Option<usize> {
        self.max_package_tokens
    }
}

/// Resolved drafts ready to append to one active in-memory evidence store.
///
/// The omission is carried separately so the component appends it only after
/// every source-backed draft, preserving the existing package order.
pub struct PreparedActiveEvidence {
    drafts: Vec<EvidenceUnitDraft>,
    truncation_omission: Option<EvidenceUnitDraft>,
}

impl PreparedActiveEvidence {
    pub fn new(
        drafts: Vec<EvidenceUnitDraft>,
        truncation_omission: Option<EvidenceUnitDraft>,
    ) -> Self {
        Self {
            drafts,
            truncation_omission,
        }
    }
}

/// Closed evidence is copied out of the private registry before the caller
/// renders or persists a package. It carries no registry lock or store handle.
#[derive(Debug, Clone)]
pub struct ClosedEvidenceGather {
    pub units: Vec<EvidenceUnit>,
    pub canary_rejections: u32,
}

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

/// Gather/evidence-owned mutable process state.
///
/// Every mutation is mediated by a named operation. Callers copy values or
/// receive completed evidence, never a registry mutex or the `EvidenceStore`.
#[derive(Clone, Default)]
pub struct GatherEvidence {
    active_evidence_gathers: Arc<Mutex<HashMap<String, ActiveEvidenceGather>>>,
}

impl GatherEvidence {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured(
            "evidence.active_gathers",
            &self.active_evidence_gathers,
            |gathers, meter| {
                let packages = gathers.iter().map(|(session, gather)| {
                    std::mem::size_of::<(String, ActiveEvidenceGather)>()
                        + session.held_bytes(meter)
                        + gather.gather_id.held_bytes(meter)
                        + gather.store.held_bytes(meter)
                });
                let packages: usize = packages.sum();
                (gathers.len(), packages)
            },
        );
    }
}

impl GatherEvidence {
    pub fn open_active_gather(
        &self,
        session_id: impl Into<String>,
        gather_id: impl Into<String>,
        git_head: Option<String>,
        allowed_source_tools: Option<BTreeSet<String>>,
        gather_root: Option<PathBuf>,
        max_package_tokens: Option<usize>,
    ) -> Result<(), EvidenceRuntimeError> {
        let session_id = session_id.into();
        let gather_id = gather_id.into();
        if session_id.trim().is_empty() {
            return Err(EvidenceRuntimeError::Invalid(
                "sessionId is required to open an evidence gather".to_string(),
            ));
        }
        if gather_id.trim().is_empty() {
            return Err(EvidenceRuntimeError::Invalid(
                "gatherId is required to open an evidence gather".to_string(),
            ));
        }
        let mut gathers = self
            .active_evidence_gathers
            .lock()
            .expect("evidence gathers poisoned");
        if gathers.contains_key(&session_id) {
            return Err(EvidenceRuntimeError::Invalid(format!(
                "session {session_id} already has an active evidence gather; close it before opening another"
            )));
        }
        gathers.insert(
            session_id,
            ActiveEvidenceGather {
                gather_id,
                git_head,
                allowed_source_tools,
                gather_root: gather_root.map(SnippetRoot::new),
                max_package_tokens,
                store: EvidenceStore::new(),
                canary_rejections: 0,
            },
        );
        Ok(())
    }

    pub fn close_active_gather(&self, session_id: &str) -> Option<ClosedEvidenceGather> {
        self.active_evidence_gathers
            .lock()
            .expect("evidence gathers poisoned")
            .remove(session_id)
            .map(|gather| ClosedEvidenceGather {
                units: gather.store.units_cloned(),
                canary_rejections: gather.canary_rejections,
            })
    }

    pub fn reject_active_gather_canary(
        &self,
        session_id: &str,
    ) -> Result<u32, EvidenceRuntimeError> {
        let mut gathers = self
            .active_evidence_gathers
            .lock()
            .expect("evidence gathers poisoned");
        let gather = gathers
            .get_mut(session_id)
            .ok_or_else(|| EvidenceRuntimeError::NoActiveGather(session_id.to_string()))?;
        gather.canary_rejections += 1;
        Ok(gather.canary_rejections)
    }

    pub fn active_gather_canary_rejections(&self, session_id: &str) -> Option<u32> {
        self.active_evidence_gathers
            .lock()
            .expect("evidence gathers poisoned")
            .get(session_id)
            .map(|gather| gather.canary_rejections)
    }

    pub fn submit_active_evidence(
        &self,
        session_id: &str,
        draft: EvidenceUnitDraft,
    ) -> Result<EvidenceUnit, EvidenceRuntimeError> {
        let mut gathers = self
            .active_evidence_gathers
            .lock()
            .expect("evidence gathers poisoned");
        let gather = gathers
            .get_mut(session_id)
            .ok_or_else(|| EvidenceRuntimeError::NoActiveGather(session_id.to_string()))?;
        let context = GatherEvidenceSubmissionContext {
            git_head: gather.git_head.clone(),
            allowed_source_tools: gather.allowed_source_tools.clone(),
            gather_root: gather.gather_root.clone(),
            max_package_tokens: gather.max_package_tokens,
        };
        let prepared = prepare_active_evidence(&context, draft)?;
        let mut units = prepared
            .drafts
            .into_iter()
            .map(|draft| {
                gather
                    .store
                    .append(draft)
                    .map_err(EvidenceRuntimeError::Store)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let unit = units
            .drain(..1)
            .next()
            .expect("pointed evidence preparation always yields one unit");
        if let Some(omission) = prepared.truncation_omission {
            gather
                .store
                .append(omission)
                .map_err(EvidenceRuntimeError::Store)?;
        }
        Ok(unit)
    }

    pub fn active_gather_units(&self, session_id: &str) -> Option<Vec<EvidenceUnit>> {
        self.active_evidence_gathers
            .lock()
            .expect("evidence gathers poisoned")
            .get(session_id)
            .map(|gather| gather.store.units_cloned())
    }

    pub fn active_gather_id(&self, session_id: &str) -> Option<String> {
        self.active_evidence_gathers
            .lock()
            .expect("evidence gathers poisoned")
            .get(session_id)
            .map(|gather| gather.gather_id.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::GatherEvidence;

    #[test]
    fn pointed_snippet_retains_short_lines_after_oversized_line() {
        use crate::gather_evidence::{
            final_output::GatherFinalSnippet, runtime::final_snippet_draft,
        };
        use prefrontal_core::evidence::types::EvidencePayload;

        let scratch = prefrontal_test_support::ScratchDir::new("r18-snippet");
        let source = format!("first line\n{}\nlast line\n", "x".repeat(17_000));
        std::fs::write(scratch.path().join("facts.txt"), source).unwrap();
        let state = GatherEvidence::default();
        state
            .open_for_session(
                "session",
                "gather",
                Some("head".to_string()),
                None,
                Some(scratch.path().to_path_buf()),
            )
            .unwrap();
        let draft = final_snippet_draft(
            "head",
            GatherFinalSnippet {
                id: "facts".to_string(),
                path: "facts.txt".to_string(),
                start_line: 1,
                end_line: 3,
                language: None,
                complete: Some(true),
            },
        );
        state.record_for_session("session", draft).unwrap();
        let units = state.close_for_session("session").unwrap().units;
        let spans = units
            .iter()
            .filter_map(|unit| match &unit.payload {
                EvidencePayload::Snippet(snippet) => Some((snippet.start_line, snippet.end_line)),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(spans, vec![(1, 1), (2, 2), (3, 3)]);
    }

    #[test]
    fn pointed_snippet_reports_lines_past_the_budget_after_splitting() {
        use crate::gather_evidence::{
            final_output::GatherFinalSnippet, runtime::final_snippet_draft,
        };
        use prefrontal_core::evidence::types::{EvidencePayload, LineRange, OmissionWhy};

        let scratch = prefrontal_test_support::ScratchDir::new("r18-snippet-budget");
        let source = format!(
            "{}\nshort line\n{}\nlast line\n",
            "x".repeat(17_000),
            "y".repeat(16_000)
        );
        std::fs::write(scratch.path().join("facts.txt"), source).unwrap();
        let state = GatherEvidence::default();
        state
            .open_for_session(
                "session",
                "gather",
                Some("head".to_string()),
                None,
                Some(scratch.path().to_path_buf()),
            )
            .unwrap();
        let draft = final_snippet_draft(
            "head",
            GatherFinalSnippet {
                id: "facts".to_string(),
                path: "facts.txt".to_string(),
                start_line: 1,
                end_line: 4,
                language: None,
                complete: Some(true),
            },
        );
        state.record_for_session("session", draft).unwrap();
        let units = state.close_for_session("session").unwrap().units;
        let snippets: Vec<_> = units
            .iter()
            .filter_map(|unit| match &unit.payload {
                EvidencePayload::Snippet(snippet) => Some(snippet),
                _ => None,
            })
            .collect();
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
        assert!(units.iter().any(|unit| matches!(
            &unit.payload,
            EvidencePayload::Omission(omission)
                if omission.why == OmissionWhy::Budget
                    && omission.detail.contains("lines 1-1, lines 3-4")
        )));
    }

    #[test]
    fn gather_registry_state_stays_private_to_gather_evidence() {
        let state = GatherEvidence::default();
        state
            .open_active_gather(
                "alfonso:gather-session",
                "gather-session",
                Some("git-head".to_string()),
                None,
                None,
                Some(512),
            )
            .expect("open private gather state");
        assert_eq!(
            state.active_gather_id("alfonso:gather-session"),
            Some("gather-session".to_string())
        );
        assert!(state
            .active_gather_units("alfonso:gather-session")
            .expect("active gather units")
            .is_empty());
        assert_eq!(
            state
                .close_active_gather("alfonso:gather-session")
                .expect("closed private gather")
                .canary_rejections,
            0
        );
        assert!(state.active_gather_id("alfonso:gather-session").is_none());
    }
}
