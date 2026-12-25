use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{Review, ReviewSnapshot, ReviewSubject};

// The types of the review itself pass over members they don't know. Agents and
// Projects adds some with new versions, and refusing them stops every hire and
// import until this module is updated, too. What the person approves stays bound
// by `review_digest`.

/// Who asked for the hire decides whose hire this is, so an unknown member here
/// is refused.
#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Requester {
    agent_id: String,
}

impl Requester {
    pub(super) fn agent(agent_id: &str) -> Self {
        Self {
            agent_id: agent_id.into(),
        }
    }
}

#[derive(Debug, Deserialize)]
pub(super) struct Subject {
    name: String,
    version: String,
    kind: String,
    #[serde(rename = "summary")]
    _summary: String,
    title: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct V2Review {
    state: String,
    subject: Subject,
    complete: bool,
    requested_by: Option<Requester>,
    review_id: String,
    review_digest: String,
    agent_id: String,
    sections: Vec<Section>,
    picks: Option<Value>,
    #[serde(rename = "change")]
    _change: Change,
    #[serde(rename = "expires_at_ms")]
    _expires_at_ms: u64,
    packages: Vec<ReviewPackage>,
    #[serde(rename = "sources")]
    _sources: Vec<ReviewSource>,
    /// Present only when `complete` is false: one entry per package (and
    /// module) that kept the review from being complete.
    #[serde(default)]
    incomplete: Option<Vec<IncompleteEntry>>,
}

/// Why one package could not be fully checked on this computer. `code` is
/// Entorhinal's machine code (for example `no_consumer` or
/// `consumer_unavailable`); it is kept as text so a code added later still
/// decodes and the hire still ends in the `review_incomplete` refusal.
/// `module_id` is absent when no single module is the cause.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct IncompleteEntry {
    pub package: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub module_id: Option<String>,
    pub code: String,
}

#[derive(Debug, Deserialize)]
struct Change {
    #[serde(rename = "add")]
    _add: Add,
}

#[derive(Debug, Deserialize)]
struct Add {
    #[serde(rename = "name")]
    _name: String,
    #[serde(rename = "version")]
    _version: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ReviewPackage {
    name: String,
    version: String,
    /// The version that is installed now, when the hire updates the package.
    from_version: Option<String>,
    title: Option<String>,
    #[serde(rename = "kind")]
    _kind: String,
    #[serde(rename = "parents")]
    _parents: Vec<String>,
    /// A package from a registry names its publisher. One from GitHub has none:
    /// `source` is `github`, and the checksum covers its files.
    #[serde(rename = "publisher")]
    _publisher: Option<Publisher>,
    #[serde(rename = "source")]
    _source: Option<String>,
    #[serde(rename = "content_sha256")]
    _content_sha256: Option<String>,
    #[serde(rename = "status")]
    _status: String,
    #[serde(rename = "summary")]
    _summary: String,
}

#[derive(Debug, Deserialize)]
struct Publisher {
    #[serde(rename = "fingerprint")]
    _fingerprint: String,
    #[serde(rename = "scope")]
    _scope: String,
    #[serde(rename = "first_party")]
    _first_party: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct ReviewSource {
    #[serde(rename = "package")]
    _package: String,
    #[serde(rename = "version")]
    _version: String,
    #[serde(rename = "bytes")]
    _bytes: u64,
    #[serde(rename = "language")]
    _language: String,
    #[serde(rename = "sha256")]
    _sha256: String,
    #[serde(rename = "source_ref")]
    _source_ref: String,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum Section {
    Text(TextSection),
    Facts(FactSection),
}

#[derive(Debug, Deserialize)]
struct TextSection {
    label: String,
    text: String,
    packages: Vec<SectionPackage>,
    #[serde(rename = "module_id")]
    _module_id: String,
}

#[derive(Debug, Deserialize)]
struct SectionPackage {
    package: String,
    version: String,
}

#[derive(Debug, Deserialize)]
struct FactSection {
    label: String,
    facts: Vec<Fact>,
    #[serde(rename = "module_id")]
    _module_id: String,
}

#[derive(Debug, Deserialize)]
struct Fact {
    package: String,
    version: String,
    status: String,
    flow: Flow,
}

#[derive(Debug, Deserialize)]
struct Flow {
    title: String,
    purpose: String,
    runs: String,
    explanation: String,
    can_read: Vec<String>,
    can_change: Vec<String>,
    warnings: Vec<String>,
    extra: Vec<Value>,
    #[serde(rename = "source")]
    _source: FlowSource,
}

#[derive(Debug, Deserialize)]
struct FlowSource {
    #[serde(rename = "bytes")]
    _bytes: u64,
    #[serde(rename = "language")]
    _language: String,
    #[serde(rename = "sha256")]
    _sha256: String,
    #[serde(rename = "source_ref")]
    _source_ref: String,
}

impl V2Review {
    pub(super) fn into_review(self, snapshot: ReviewSnapshot) -> Review {
        let subject_label = self.package_label(&self.subject.name, &self.subject.version);
        let mut sections = Vec::new();
        for section in &self.sections {
            match section {
                Section::Text(section) => {
                    sections.push(format!("{}: {}", section.label, section.text));
                    for package in &section.packages {
                        sections.push(self.package_label(&package.package, &package.version));
                    }
                }
                Section::Facts(section) => {
                    sections.push(section.label.clone());
                    for fact in &section.facts {
                        sections.push(format!(
                            "{} ({}) — {}",
                            self.package_label(&fact.package, &fact.version),
                            fact.status,
                            fact.flow.title
                        ));
                        sections.push(format!("What it does: {}", fact.flow.purpose));
                        sections.push(format!("When it runs: {}", fact.flow.runs));
                        sections.push(fact.flow.explanation.clone());
                        for (label, values) in [
                            ("Can read", &fact.flow.can_read),
                            ("Can change", &fact.flow.can_change),
                            ("Warnings", &fact.flow.warnings),
                        ] {
                            if !values.is_empty() {
                                sections.push(format!("{label}: {}", values.join(", ")));
                            }
                        }
                        for value in &fact.flow.extra {
                            sections.push(
                                value
                                    .as_str()
                                    .map_or_else(|| value.to_string(), str::to_owned),
                            );
                        }
                    }
                }
            }
        }
        for package in &self.packages {
            if let Some(from) = &package.from_version {
                sections.push(format!(
                    "Updates {} from {from}",
                    self.package_label(&package.name, &package.version)
                ));
            }
        }
        Review {
            state: self.state,
            subject: ReviewSubject {
                name: self.subject.name,
                version: self.subject.version,
                kind: self.subject.kind,
            },
            complete: self.complete,
            incomplete: self.incomplete.unwrap_or_default(),
            requested_by: self.requested_by,
            review_id: self.review_id,
            review_digest: self.review_digest,
            agent_id: self.agent_id,
            sections: sections.join("\n"),
            subject_label,
            picks: self.picks,
            snapshot,
        }
    }

    fn package_label(&self, name: &str, version: &str) -> String {
        if self.subject.name == name
            && self.subject.version == version
            && self.subject.title.is_some()
        {
            return self.subject.label();
        }
        let title = self
            .packages
            .iter()
            .find(|package| package.name == name && package.version == version)
            .and_then(|package| package.title.as_deref());
        package_label(name, version, title)
    }
}

impl Subject {
    pub(super) fn label(&self) -> String {
        package_label(&self.name, &self.version, self.title.as_deref())
    }
}

fn package_label(name: &str, version: &str, title: Option<&str>) -> String {
    // Keep the canonical scoped name next to any display title.
    match title {
        Some(title) => format!("{title} ({name} {version})"),
        None => format!("{name} {version}"),
    }
}
