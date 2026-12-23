use std::collections::BTreeSet;
use std::path::{Component, Path};

use prefrontal_core::evidence::types::{EvidencePayload, EvidenceUnit};
use serde::{Deserialize, Serialize};

use crate::consult::runtime::{
    evidence_prompt_path, evidence_prompt_tokens, strip_citation_suffix,
};

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DraftEvidencePaths {
    pub named_files: BTreeSet<String>,
    pub named_folders: BTreeSet<String>,
    pub missing_paths: BTreeSet<String>,
    pub excluded_prefixes: Vec<String>,
}

pub(crate) const DRAFT_EVIDENCE_PATHS_KEY: &str = "draftEvidencePaths";

impl DraftEvidencePaths {
    pub(crate) fn is_empty(&self) -> bool {
        self.named_files.is_empty()
            && self.named_folders.is_empty()
            && self.missing_paths.is_empty()
            && self.excluded_prefixes.is_empty()
    }

    pub(crate) fn from_prompt(prompt_json: &str) -> Option<Self> {
        let mut envelope: serde_json::Value = serde_json::from_str(prompt_json).ok()?;
        serde_json::from_value(envelope.get_mut(DRAFT_EVIDENCE_PATHS_KEY)?.take()).ok()
    }

    pub(crate) fn resolve(
        root: &Path,
        head: &str,
        body: &str,
        excluded_prefixes: Vec<String>,
    ) -> Self {
        let mut result = Self {
            excluded_prefixes,
            ..Self::default()
        };
        let paths = evidence_prompt_tokens(body)
            .iter()
            .filter_map(|token| draft_path(token, root))
            .filter(|path| !prefix_matches(&result.excluded_prefixes, Path::new(path)))
            .collect::<BTreeSet<_>>();
        for path in paths {
            let entry = prefrontal_process::Command::git()
                .current_dir(root)
                .args(["--literal-pathspecs", "ls-tree", "-z", head, "--", &path])
                .output();
            match entry
                .ok()
                .filter(|output| output.status.success())
                .map(|output| output.stdout)
            {
                Some(entry) if entry.starts_with(b"040000 tree ") => {
                    result.named_folders.insert(path);
                }
                Some(entry)
                    if entry.starts_with(b"100644 blob ") || entry.starts_with(b"100755 blob ") =>
                {
                    result.named_files.insert(path);
                }
                Some(entry) if entry.is_empty() => {
                    result.missing_paths.insert(path);
                }
                _ => {}
            }
        }
        result
    }
}

pub(crate) fn draft_path(token: &str, root: &Path) -> Option<String> {
    let token = strip_citation_suffix(token);
    if token.contains(['{', '}', '*', '?']) {
        return None;
    }
    if let Some(path) = evidence_prompt_path(token, root) {
        return relative_path(Path::new(&path));
    }
    if crate::consult::named_paths::non_path_reason(token).is_some() || token.contains(':') {
        return None;
    }
    let path = Path::new(token);
    (token.contains('/') || path.extension().is_some()).then_some(())?;
    relative_path(path)
}

pub(crate) fn relative_path(path: &Path) -> Option<String> {
    let mut parts = Vec::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::Normal(part) => parts.push(part.to_str()?),
            _ => return None,
        }
    }
    (!parts.is_empty()).then(|| parts.join("/"))
}

pub(crate) fn prefix_matches(prefixes: &[String], path: &Path) -> bool {
    prefixes.iter().any(|prefix| path.starts_with(prefix))
}

pub(crate) const EXCLUDED_EVIDENCE_PATH_KEY: &str = "excludedEvidencePath";

pub(crate) fn package_warnings(prompt_json: &str, units: &[EvidenceUnit], root: &Path) -> String {
    let Some(paths) = DraftEvidencePaths::from_prompt(prompt_json) else {
        return String::new();
    };
    let superseded: BTreeSet<_> = units
        .iter()
        .flat_map(|unit| unit.supersedes.iter())
        .collect();
    let mut excerpts = 0;
    let mut outside = 0;
    let mut dropped = 0;
    for unit in units.iter().filter(|unit| !superseded.contains(&unit.id)) {
        match &unit.payload {
            EvidencePayload::Snippet(snippet) => {
                excerpts += 1;
                let path = Path::new(&snippet.path);
                let path = relative_path(path.strip_prefix(root).unwrap_or(path));
                if !path.is_some_and(|path| {
                    paths.named_files.contains(&path)
                        || paths
                            .named_folders
                            .iter()
                            .any(|folder| Path::new(&path).starts_with(folder))
                }) {
                    outside += 1;
                }
            }
            EvidencePayload::Omission(_)
                if unit.source.args.get(EXCLUDED_EVIDENCE_PATH_KEY).is_some() =>
            {
                dropped += 1
            }
            _ => {}
        }
    }
    let mut warnings = String::new();
    if (!paths.named_files.is_empty() || !paths.named_folders.is_empty()) && outside > excerpts / 2
    {
        warnings.push_str(&format!(
            "> **Evidence warning:** {outside} of {excerpts} excerpts come from outside every file and folder the specification names. Check that they show the code the specification is about.\n\n"
        ));
    }
    if dropped > 0 {
        warnings.push_str(&format!(
            "> **Evidence note:** {dropped} cited excerpts were dropped because they are under folders the specification excludes.\n\n"
        ));
    }
    warnings
}
