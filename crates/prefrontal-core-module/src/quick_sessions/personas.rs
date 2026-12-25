use prefrontal_base::{
    catalog_install::{InstalledPackages, InstalledPersona},
    persona::{private, revision::SourceRevisionPayload},
};
use prefrontal_core_store::{local_persona::LocalPersonaRow, quick_sessions::private_slot};

use super::*;

const STARTERS: [&str; 3] = [
    "@cortexkit/persona-session-chat",
    "@cortexkit/persona-session-code",
    "@cortexkit/persona-session-code-web",
];

struct SlotPersona {
    metadata: Value,
    head_chain: bool,
    eligibility: Result<(), ErrorBody>,
}

impl SlotPersona {
    fn catalog(name: &str, persona: &InstalledPersona, installed: &InstalledPackages) -> Self {
        let revision = &persona.revision().payload;
        Self {
            metadata: json!({
                "persona": name, "title": persona.display_title(), "description": persona.summary,
                "version": revision.catalog_pin.as_ref().expect("catalog revision").head.version,
            }),
            head_chain: quick_session::head_chain(revision, None),
            eligibility: quick_session::check_slot(revision, None, installed),
        }
    }

    fn private(
        name: &str,
        row: &LocalPersonaRow,
        installed: &InstalledPackages,
    ) -> Result<Self, ErrorBody> {
        let package = row
            .bytes
            .checked_package()
            .ok_or_else(|| refusal("session_store_unavailable"))?;
        let revision = private::revision(&package)?.payload;
        Ok(Self {
            metadata: json!({
                "persona": name, "title": package.title, "description": package.summary,
                "version": row.bytes.digest,
            }),
            head_chain: quick_session::head_chain(&revision, Some(&package)),
            eligibility: quick_session::check_slot(&revision, Some(&package), installed),
        })
    }

    fn slot(&self) -> Value {
        let mut slot = self.metadata.clone();
        slot["state"] = json!(if self.eligibility.is_ok() {
            "ready"
        } else {
            "unsupported"
        });
        slot
    }

    fn candidate(self) -> Option<Value> {
        if self.head_chain {
            return None;
        }
        let mut candidate = self.metadata;
        candidate["eligible"] = json!(self.eligibility.is_ok());
        if let Err(error) = self.eligibility {
            let mut reason = error
                .detail
                .and_then(|detail| detail.as_object().cloned())
                .unwrap_or_default();
            reason.insert("code".into(), json!(error.code));
            candidate["reason"] = json!(reason);
        }
        Some(candidate)
    }
}

fn not_installed(name: &str) -> Value {
    let mut slot = json!({
        "persona": name, "title": name,
        "description": "Not installed on this computer.",
        "state": "not_installed",
    });
    if let Some((_, Some(digest))) = private_slot(name) {
        slot["version"] = json!(digest);
    }
    slot
}

pub(super) fn revision(row: &StoredSession) -> Result<SourceRevisionPayload, ErrorBody> {
    serde_json::from_str(&row.persona_revision_json)
        .map_err(|_| refusal("session_store_unavailable"))
}

pub(super) fn check_archive(
    row: &StoredSession,
    catalog: Option<&CatalogConsumer>,
) -> Result<SourceRevisionPayload, ErrorBody> {
    let revision = revision(row)?;
    if private_slot(&row.persona)
        .is_some_and(|(_, digest)| digest == Some(row.persona_version.as_str()))
    {
        // A private package's templates are self-contained and frozen with the session.
        return Ok(revision);
    }
    let unavailable = || refusal("session_persona_archive_missing");
    let cache = &catalog.ok_or_else(unavailable)?.cache;
    let pin = revision.catalog_pin.as_ref().ok_or_else(unavailable)?;
    for layer in pin.chain.iter().chain(std::iter::once(&pin.head)) {
        for digest in [&layer.manifest_sha256, &layer.archive_sha256] {
            if !matches!(cache.read(digest), Ok(Some(_))) {
                return Err(unavailable());
            }
        }
    }
    Ok(revision)
}

fn installed(catalog: Option<&CatalogConsumer>) -> Arc<InstalledPackages> {
    catalog
        .map(CatalogConsumer::installed_packages)
        .unwrap_or_default()
}

impl Service {
    pub(super) fn personas(&self, params: Value, catalog: Option<&CatalogConsumer>) -> Reply {
        if !params.is_null() && !params.as_object().is_some_and(|fields| fields.is_empty()) {
            return Err(refusal("invalid_params"));
        }
        let stored = self.store.quick_session_personas().map_err(store_error)?;
        let names = stored
            .as_ref()
            .map(|names| names.each_ref().map(String::as_str))
            .unwrap_or(STARTERS);
        let installed = installed(catalog);
        let mut personas: HashMap<_, _> = installed
            .pins()
            .filter_map(|pin| {
                let persona = installed.persona(&pin.name)?;
                Some((
                    pin.name.clone(),
                    SlotPersona::catalog(&pin.name, persona, &installed),
                ))
            })
            .collect();
        for row in self.store.private_personas().map_err(store_error)? {
            let name = format!("{}@{}", row.name, row.bytes.digest);
            let entry = SlotPersona::private(&name, &row, &installed)?;
            personas.insert(name, entry);
        }
        let slots = names.map(|name| {
            personas
                .get(name)
                .map_or_else(|| not_installed(name), SlotPersona::slot)
        });
        let mut candidates: Vec<_> = personas
            .into_values()
            .filter_map(SlotPersona::candidate)
            .collect();
        candidates.sort_unstable_by(|a, b| {
            (a["title"].as_str(), a["persona"].as_str())
                .cmp(&(b["title"].as_str(), b["persona"].as_str()))
        });
        Ok(json!({"slots":slots,"candidates":candidates,"without_project":true,"set_model":true}))
    }

    pub(super) fn set_personas(&self, params: Value, catalog: Option<&CatalogConsumer>) -> Reply {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Set {
            personas: [String; 3],
        }
        let input: Set = serde_json::from_value(params).map_err(|_| {
            ErrorBody::new(
                "invalid_params",
                "Give exactly three persona names, one for each slot.",
            )
        })?;
        let names = input.personas.each_ref().map(String::as_str);
        let installed = installed(catalog);
        let slots = self
            .store
            .set_checked_quick_session_personas(names, |index, name, private| {
                let entry = if let Some((package, digest)) = private_slot(name) {
                    private
                        .ok_or_else(|| quick_session::private_slot_missing(package, digest))
                        .and_then(|row| SlotPersona::private(name, &row, &installed))
                } else {
                    installed
                        .persona(name)
                        .map(|persona| SlotPersona::catalog(name, persona, &installed))
                        .ok_or_else(|| refusal("persona_not_installed"))
                };
                let checked = entry.and_then(|entry| {
                    let slot = entry.slot();
                    entry.eligibility.map(|()| slot)
                });
                checked.map_err(|mut error| {
                    let mut detail = error
                        .detail
                        .take()
                        .and_then(|detail| detail.as_object().cloned())
                        .unwrap_or_default();
                    detail.insert("slot".into(), json!(index));
                    error.detail = Some(json!(detail));
                    error
                })
            })
            .map_err(store_error)??;
        Ok(json!({"slots":slots}))
    }
}
