use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde::Deserialize;
use serde_json::{json, Value};

use super::body::{self, Lists};
use crate::catalog_blob::{digest, valid_digest, BlobCache, CatalogWire};
use crate::catalog_generation::{CatalogPin, CatalogRefusal, PackageKind};
use crate::catalog_skill::{
    parse_forked_from, path_valid, read_ustar, ForkedFrom, Member, Requirements,
};
use crate::persona::role::contract::workers::{worker_contract, WorkerContract};

pub(super) const MANIFEST_BYTES_LIMIT: usize = 65_536;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    schema: String,
    name: String,
    version: String,
    kind: PackageKind,
    summary: String,
    #[serde(default, deserialize_with = "present_title")]
    title: Option<Value>,
    license: String,
    source: String,
    requires: Requirements,
    files: Vec<Member>,
    body: Value,
    #[serde(default, deserialize_with = "present_forked_from")]
    forked_from: Option<Value>,
}

// Keep an explicit null distinct from an absent member so it can be refused
// at that field instead of being read as absent.
fn present_forked_from<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

// Keep an explicit null distinct from an absent title so it can be refused at that field.
fn present_title<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

#[derive(Clone)]
pub(crate) struct Package<'a> {
    pub(super) pin: &'a CatalogPin,
    pub(super) summary: String,
    pub(super) title: Option<String>,
    pub(super) body: Value,
    pub(super) prompt_bytes: Arc<[u8]>,
    pub(super) lists: Lists,
    // The recorded fork origin. Nothing keys on it; it is retained so later
    // code can show it.
    #[allow(dead_code)]
    pub(super) forked_from: Option<ForkedFrom>,
    pub(super) requires: BTreeMap<String, String>,
}

pub fn cached_summary(pin: &CatalogPin, cache: &BlobCache) -> Option<String> {
    let bytes = cache.read(&pin.manifest_sha256).ok()??;
    let manifest: Manifest = serde_json::from_slice(&bytes).ok()?;
    (manifest.schema == "ck-package/v1"
        && manifest.kind == PackageKind::Persona
        && manifest.name == pin.name
        && manifest.version == pin.version)
        .then_some(manifest.summary)
}

pub(crate) fn cached_persona_body(
    pin: &CatalogPin,
    cache: &BlobCache,
) -> Result<Value, CatalogRefusal> {
    let bytes = cached_object(cache, &pin.manifest_sha256)?;
    Ok(read_manifest(pin, PackageKind::Persona, &bytes)?.0.body)
}

pub(crate) async fn install_extends(
    pin: &CatalogPin,
    cache: &BlobCache,
    wire: &dyn CatalogWire,
) -> Result<Option<String>, CatalogRefusal> {
    let bytes = cache.fetch(wire, &pin.manifest_sha256).await?;
    let (manifest, _) = read_manifest(pin, PackageKind::Persona, &bytes)?;
    Ok(manifest.body["extends"].as_str().map(str::to_owned))
}

fn cached_object(cache: &BlobCache, sha256: &str) -> Result<Vec<u8>, CatalogRefusal> {
    cache
        .read(sha256)?
        .ok_or_else(|| CatalogRefusal::named("catalog_cache_missing", json!({"sha256": sha256})))
}

pub(super) fn cached_persona_package<'a>(
    pin: &'a CatalogPin,
    cache: &BlobCache,
) -> Result<Package<'a>, CatalogRefusal> {
    validate_install_package(
        pin,
        &cached_object(cache, &pin.manifest_sha256)?,
        &cached_object(cache, &pin.archive_sha256)?,
    )
}

pub(crate) fn cached_role_package(
    pin: &CatalogPin,
    cache: &BlobCache,
) -> Result<VerifiedRole, CatalogRefusal> {
    Ok(verified_role_package(
        pin,
        &cached_object(cache, &pin.manifest_sha256)?,
        &cached_object(cache, &pin.archive_sha256)?,
    )?
    .0)
}

pub(super) fn validate_install_package<'a>(
    pin: &'a CatalogPin,
    manifest_bytes: &[u8],
    archive: &[u8],
) -> Result<Package<'a>, CatalogRefusal> {
    let content = if pin.kind == PackageKind::Role {
        role_content(&verified_role_package(pin, manifest_bytes, archive)?)
    } else {
        persona_content(pin, manifest_bytes, archive)?
    };
    Ok(content.into_package(pin))
}

/// What a package says, without the pin that an install set names it with.
#[derive(Clone)]
pub(super) struct Content {
    summary: String,
    title: Option<String>,
    body: Value,
    prompt_bytes: Arc<[u8]>,
    lists: Lists,
    forked_from: Option<ForkedFrom>,
    requires: BTreeMap<String, String>,
}

impl Content {
    pub(super) fn into_package(self, pin: &CatalogPin) -> Package<'_> {
        Package {
            pin,
            summary: self.summary,
            title: self.title,
            body: self.body,
            prompt_bytes: self.prompt_bytes,
            lists: self.lists,
            forked_from: self.forked_from,
            requires: self.requires,
        }
    }
}

pub(super) fn role_content((role, forked_from): &CheckedRole) -> Content {
    Content {
        summary: role.summary.clone(),
        title: None,
        body: Value::Null,
        prompt_bytes: Arc::from(role.prompt.as_slice()),
        lists: Lists::default(),
        forked_from: forked_from.clone(),
        requires: BTreeMap::new(),
    }
}

pub(super) fn persona_content(
    pin: &CatalogPin,
    manifest_bytes: &[u8],
    archive: &[u8],
) -> Result<Content, CatalogRefusal> {
    let (manifest, forked_from) = read_manifest(pin, PackageKind::Persona, manifest_bytes)?;
    let lists = body::install_persona(&manifest.body, &manifest.requires.packages)
        .map_err(|field| refuse(pin, "manifest_invalid", &field))?;
    let prompt = package_prompt(pin, &manifest, manifest_bytes, archive)?;
    Ok(Content {
        summary: manifest.summary,
        title: manifest
            .title
            .as_ref()
            .and_then(Value::as_str)
            .map(str::to_owned),
        body: manifest.body,
        prompt_bytes: Arc::from(prompt),
        lists,
        forked_from,
        requires: manifest.requires.packages,
    })
}

/// A verified role, and the package it was forked from.
pub(crate) type CheckedRole = (VerifiedRole, Option<ForkedFrom>);

pub(crate) struct VerifiedRole {
    pub(crate) summary: String,
    implements: String,
    capabilities: Vec<String>,
    prompt: Vec<u8>,
}

#[derive(Debug)]
pub(crate) enum RoleRefusal {
    PromptInvalid,
    ContractUnknown,
    DelegateMismatch,
    CapabilityRefused,
    TemplateInvalid(crate::persona::template::TemplateFailure),
}

impl RoleRefusal {
    /// Shown when two installed roles implement the same worker contract.
    pub(crate) const AMBIGUOUS_MESSAGE: &str =
        "Two installed roles implement the same worker kind. Keep one and remove the other.";

    /// Shown when a role's prompt breaks a catalog worker template rule.
    pub(crate) const TEMPLATE_INVALID_MESSAGE: &str =
        "This role's prompt isn't a valid worker template; detail.check names the rule it breaks.";

    pub(crate) fn message(&self) -> &'static str {
        match self {
            Self::PromptInvalid => "This role's prompt is empty or isn't UTF-8 text.",
            Self::ContractUnknown => "This role implements a worker contract that prefrontal doesn't serve.",
            Self::DelegateMismatch => {
                "The persona names this role for one worker kind, but the role implements another."
            }
            Self::CapabilityRefused => {
                "This role's tool groups leave out one its worker kind needs, or name one that kind may not use."
            }
            Self::TemplateInvalid(_) => Self::TEMPLATE_INVALID_MESSAGE,
        }
    }

    pub(crate) fn code(&self) -> &'static str {
        match self {
            Self::PromptInvalid => "role_prompt_invalid",
            Self::ContractUnknown => "role_contract_unknown",
            Self::DelegateMismatch => "persona_delegate_mismatch",
            Self::CapabilityRefused => "role_capability_refused",
            Self::TemplateInvalid(_) => {
                crate::persona::role::contract::sections::ROLE_TEMPLATE_INVALID
            }
        }
    }

    pub(crate) fn detail(&self) -> Value {
        let field = match self {
            Self::PromptInvalid | Self::TemplateInvalid(_) => "body.prompt",
            Self::ContractUnknown => "body.implements",
            Self::DelegateMismatch => "body.delegates_to",
            Self::CapabilityRefused => "body.capabilities[]",
        };
        let mut detail = json!({"field": field});
        if let Self::TemplateInvalid(failure) = self {
            detail["check"] = failure
                .details
                .get("check")
                .cloned()
                .unwrap_or_else(|| json!(failure.code));
        }
        detail
    }
}

impl VerifiedRole {
    pub(crate) fn into_launch_source(self) -> Result<(Vec<String>, String), RoleRefusal> {
        let prompt = String::from_utf8(self.prompt).map_err(|_| RoleRefusal::PromptInvalid)?;
        Ok((self.capabilities, prompt))
    }

    pub(crate) fn contract(&self) -> Option<&'static WorkerContract> {
        worker_contract(&self.implements)
    }

    /// Validate the consumer rules in refusal order, after the manifest and archive checks.
    pub(crate) fn check(
        &self,
        delegated_as: Option<&str>,
    ) -> Result<&'static WorkerContract, RoleRefusal> {
        let prompt = std::str::from_utf8(&self.prompt)
            .ok()
            .filter(|prompt| !prompt.trim().is_empty())
            .ok_or(RoleRefusal::PromptInvalid)?;
        let contract = self.contract().ok_or(RoleRefusal::ContractUnknown)?;
        if delegated_as.is_some_and(|id| id != contract.id) {
            return Err(RoleRefusal::DelegateMismatch);
        }
        let lists = |tag: &&str| self.capabilities.iter().any(|listed| listed == *tag);
        if !contract.required_tags.iter().all(lists) || contract.refused_tags.iter().any(lists) {
            return Err(RoleRefusal::CapabilityRefused);
        }
        crate::persona::role::contract::catalog::check_catalog_prompt(contract, prompt)
            .map_err(RoleRefusal::TemplateInvalid)?;
        Ok(contract)
    }
}

pub(super) fn verified_role_package(
    pin: &CatalogPin,
    manifest_bytes: &[u8],
    archive: &[u8],
) -> Result<CheckedRole, CatalogRefusal> {
    let (manifest, forked_from) = read_manifest(pin, PackageKind::Role, manifest_bytes)?;
    let (implements, capabilities) = body::role(&manifest.body, &manifest.requires.packages)
        .map_err(|field| refuse(pin, "manifest_invalid", &field))?;
    let prompt = package_prompt(pin, &manifest, manifest_bytes, archive)?;
    Ok((
        VerifiedRole {
            summary: manifest.summary,
            implements,
            capabilities,
            prompt: prompt.to_vec(),
        },
        forked_from,
    ))
}

fn refuse(pin: &CatalogPin, code: &str, field: &str) -> CatalogRefusal {
    let message = match code {
        "manifest_invalid" => "The package manifest is invalid at the field named in detail.field.",
        "catalog_blob_corrupt" => "The downloaded package does not match the checksums in its pin.",
        "archive_invalid" => {
            "The package archive breaks the catalog archive format; detail.field names the rule."
        }
        "record_mismatch" => "The ck.json inside the archive differs from the signed manifest.",
        "files_mismatch" => {
            "The archive's files do not match the file list in the signed manifest."
        }
        _ => unreachable!("unknown package refusal"),
    };
    CatalogRefusal {
        code: code.into(),
        message: message.into(),
        detail: json!({"name": pin.name, "version": pin.version, "field": field}),
    }
}

fn read_manifest(
    pin: &CatalogPin,
    kind: PackageKind,
    manifest_bytes: &[u8],
) -> Result<(Manifest, Option<ForkedFrom>), CatalogRefusal> {
    if manifest_bytes.len() > MANIFEST_BYTES_LIMIT {
        return Err(refuse(pin, "manifest_invalid", "size"));
    }
    if digest(manifest_bytes) != pin.manifest_sha256 {
        return Err(refuse(pin, "catalog_blob_corrupt", "sha256"));
    }
    let manifest: Manifest = serde_json::from_slice(manifest_bytes)
        .map_err(|_| refuse(pin, "manifest_invalid", "schema"))?;
    if manifest.schema != "ck-package/v1"
        || manifest.kind != kind
        || pin.kind != kind
        || manifest.name != pin.name
        || manifest.version != pin.version
    {
        return Err(refuse(pin, "manifest_invalid", "identity"));
    }
    manifest_fields(&manifest).map_err(|field| refuse(pin, "manifest_invalid", field))?;
    let forked_from = parse_forked_from(manifest.forked_from.as_ref())
        .map_err(|field| refuse(pin, "manifest_invalid", &field))?;
    Ok((manifest, forked_from))
}

fn manifest_fields(manifest: &Manifest) -> Result<(), &'static str> {
    if manifest.title.as_ref().is_some_and(|title| {
        !title
            .as_str()
            .is_some_and(|title| crate::catalog_skill::display_title(title, 64))
    }) {
        return Err("title");
    }
    if manifest.summary.trim().is_empty()
        || manifest.license.trim().is_empty()
        || manifest.source.trim().is_empty()
    {
        return Err("body");
    }
    Ok(())
}

/// Check the same manifest, body and member rules as installation before the
/// release folder exists. Archive and catalog-pin verification happen at install.
pub fn validate_release_manifest(
    manifest_bytes: &[u8],
    prompt: &[u8],
    changelog: Option<&[u8]>,
) -> Result<(), String> {
    if manifest_bytes.len() > MANIFEST_BYTES_LIMIT {
        return Err("size".into());
    }
    let manifest: Manifest = serde_json::from_slice(manifest_bytes).map_err(|_| "schema")?;
    if manifest.schema != "ck-package/v1" || manifest.kind != PackageKind::Persona {
        return Err("identity".into());
    }
    manifest_fields(&manifest)?;
    parse_forked_from(manifest.forked_from.as_ref())?;
    body::install_persona(&manifest.body, &manifest.requires.packages)?;
    let mut files = BTreeMap::from([("PROMPT.md".into(), prompt)]);
    files.extend(changelog.map(|bytes| ("CHANGELOG.md".into(), bytes)));
    listed_prompt(&manifest, files)
        .map(|_| ())
        .map_err(|(_, field)| field)
}

fn package_prompt<'a>(
    pin: &CatalogPin,
    manifest: &Manifest,
    manifest_bytes: &[u8],
    archive: &'a [u8],
) -> Result<&'a [u8], CatalogRefusal> {
    let invalid = |code, field| refuse(pin, code, field);
    if digest(archive) != pin.archive_sha256 {
        return Err(invalid("catalog_blob_corrupt", "sha256"));
    }
    let files: BTreeMap<String, &[u8]> =
        read_ustar(archive).map_err(|rule| invalid("archive_invalid", rule))?;
    if files.get("ck.json").copied() != Some(manifest_bytes) {
        return Err(invalid("record_mismatch", "ck.json"));
    }
    let mut files = files;
    files.remove("ck.json");
    listed_prompt(manifest, files).map_err(|(code, field)| refuse(pin, code, &field))
}

fn listed_prompt<'a>(
    manifest: &Manifest,
    files: BTreeMap<String, &'a [u8]>,
) -> Result<&'a [u8], (&'static str, String)> {
    let mut listed = BTreeSet::new();
    for member in &manifest.files {
        if member.path == "ck.json"
            || !path_valid(&member.path)
            || !listed.insert(member.path.as_str())
            || !valid_digest(&member.sha256)
        {
            return Err(("manifest_invalid", "files".into()));
        }
        let bytes = files
            .get(&member.path)
            .ok_or_else(|| ("files_mismatch", member.path.clone()))?;
        if bytes.len() != member.bytes || digest(bytes) != member.sha256 {
            return Err(("files_mismatch", member.path.clone()));
        }
    }
    if listed.len() != files.len() {
        return Err(("files_mismatch", "files".into()));
    }
    let prompt = body::prompt(&manifest.body).map_err(|field| ("manifest_invalid", field))?;
    listed
        .contains(prompt)
        .then(|| files[prompt])
        .ok_or_else(|| ("manifest_invalid", "body.prompt".into()))
}

#[cfg(test)]
mod title_tests {
    use super::*;

    #[test]
    fn persona_package_title_is_optional_and_validated_as_utf8_bytes() {
        let mut pin = CatalogPin {
            name: "@example/persona".into(),
            incarnation: None,
            version: "1.0.0".into(),
            kind: PackageKind::Persona,
            manifest_sha256: String::new(),
            archive_sha256: String::new(),
            github: None,
            publisher: None,
            publisher_fingerprint: String::new(),
            root: true,
        };
        let mut manifest = json!({
            "schema":"ck-package/v1", "name":pin.name, "version":pin.version, "kind":"persona",
            "summary":"Fixture persona", "license":"MIT", "source":"https://example.test",
            "requires":{"capabilities":[],"packages":{}}, "files":[], "body":{},
        });
        let mut read = |manifest: &Value| {
            let bytes = serde_json::to_vec(manifest).unwrap();
            pin.manifest_sha256 = digest(&bytes);
            read_manifest(&pin, PackageKind::Persona, &bytes).map(|(manifest, _)| manifest.title)
        };
        assert_eq!(read(&manifest).unwrap(), None);
        let title = json!("é".repeat(32));
        manifest["title"] = title.clone();
        assert_eq!(read(&manifest).unwrap(), Some(title));
        for invalid in [
            Value::Null,
            json!(42),
            json!(""),
            json!(" leading"),
            json!("trailing "),
            json!("new\nline"),
            json!("delete\u{7f}here"),
            json!("c1\u{9f}here"),
            json!("line\u{2028}separator"),
            json!("paragraph\u{2029}separator"),
            json!("bidi\u{061c}mark"),
            json!("bidi\u{200e}left"),
            json!("bidi\u{200f}right"),
            json!("bidi\u{202e}override"),
            json!("bidi\u{2066}isolate"),
            json!(format!("{}x", "é".repeat(32))),
        ] {
            manifest["title"] = invalid;
            let error = read(&manifest).unwrap_err();
            assert_eq!(error.code, "manifest_invalid");
            assert_eq!(error.detail["field"], "title", "{manifest}");
        }
    }
}

#[cfg(test)]
mod forked_from_tests {
    use super::*;
    use crate::catalog_skill::test_ustar;

    fn pin() -> CatalogPin {
        CatalogPin {
            name: "@example/persona".into(),
            incarnation: None,
            version: "1.0.0".into(),
            kind: PackageKind::Persona,
            manifest_sha256: String::new(),
            archive_sha256: String::new(),
            github: None,
            publisher: None,
            publisher_fingerprint: String::new(),
            root: true,
        }
    }

    fn manifest_bytes(forked_from: Option<Value>) -> (CatalogPin, Vec<u8>) {
        let mut pin = pin();
        let mut manifest = json!({
            "schema":"ck-package/v1", "name":pin.name, "version":pin.version, "kind":"persona",
            "summary":"Fixture persona", "license":"MIT", "source":"https://example.test",
            "requires":{"capabilities":[],"packages":{}}, "files":[], "body":{},
        });
        if let Some(forked_from) = forked_from {
            manifest["forked_from"] = forked_from;
        }
        let bytes = serde_json::to_vec(&manifest).unwrap();
        pin.manifest_sha256 = digest(&bytes);
        (pin, bytes)
    }

    fn read(forked_from: Option<Value>) -> Result<Option<ForkedFrom>, CatalogRefusal> {
        let (pin, bytes) = manifest_bytes(forked_from);
        read_manifest(&pin, PackageKind::Persona, &bytes).map(|(_, forked_from)| forked_from)
    }

    fn refused(result: Result<Option<ForkedFrom>, CatalogRefusal>, field: &str) {
        let error = result.unwrap_err();
        assert_eq!(error.code, "manifest_invalid");
        assert_eq!(error.detail["field"], field);
    }

    #[test]
    fn forked_from_is_optional_and_validated() {
        assert_eq!(read(None).unwrap(), None);
        for (name, version) in [
            ("@cortexkit/persona-swe-head", "1.2.0"),
            ("@example/custom-persona", "2.0.0"),
            ("legacy-persona", "0.1.0"),
        ] {
            assert_eq!(
                read(Some(json!({"name": name, "version": version}))).unwrap(),
                Some(ForkedFrom {
                    name: name.into(),
                    version: version.into(),
                }),
                "{name} {version}"
            );
        }
    }

    #[test]
    fn forked_from_shape_is_refused_at_forked_from() {
        for invalid in [
            Value::Null,
            json!("upstream"),
            json!(42),
            json!(true),
            json!(["@example/custom-persona"]),
        ] {
            refused(read(Some(invalid)), "forked_from");
        }
    }

    #[test]
    fn forked_from_name_is_refused_at_forked_from_name() {
        for invalid in [
            json!({"version": "1.2.0"}),
            json!({"name": Value::Null, "version": "1.2.0"}),
            json!({"name": 42, "version": "1.2.0"}),
            json!({"name": "", "version": "1.2.0"}),
            json!({"name": "HAS SPACE", "version": "1.2.0"}),
            json!({"name": "@cortexkit/BAD", "version": "1.2.0"}),
            json!({"name": "a/b", "version": "1.2.0"}),
        ] {
            refused(read(Some(invalid)), "forked_from.name");
        }
    }

    #[test]
    fn forked_from_version_is_refused_at_forked_from_version() {
        for invalid in [
            json!({"name": "@example/custom-persona"}),
            json!({"name": "@example/custom-persona", "version": Value::Null}),
            json!({"name": "@example/custom-persona", "version": 2}),
            json!({"name": "@example/custom-persona", "version": ""}),
            json!({"name": "@example/custom-persona", "version": "1.2"}),
            json!({"name": "@example/custom-persona", "version": "abc"}),
            json!({"name": "@example/custom-persona", "version": ">=1.2.0"}),
            json!({"name": "@example/custom-persona", "version": "1.2.9007199254740992"}),
        ] {
            refused(read(Some(invalid)), "forked_from.version");
        }
    }

    #[test]
    fn forked_from_extra_members_are_refused_at_their_dotted_path() {
        refused(
            read(Some(json!({
                "name": "@example/custom-persona",
                "version": "2.0.0",
                "extra": 1,
            }))),
            "forked_from.extra",
        );
    }

    #[test]
    fn forked_from_is_kept_on_the_validated_persona_package() {
        let mut pin = pin();
        let prompt = "prompt.md";
        let prompt_bytes = b"# Fixture persona\n";
        let mut manifest = json!({
            "schema":"ck-package/v1", "name":pin.name, "version":pin.version, "kind":"persona",
            "summary":"Fixture persona", "license":"MIT", "source":"https://example.test",
            "requires":{"capabilities":[],"packages":{}},
            "files":[{"path": prompt, "sha256": digest(prompt_bytes), "bytes": prompt_bytes.len()}],
            "body":{"prompt": prompt, "capabilities":[], "flows":[], "skills":[]},
            "forked_from":{"name": "@example/custom-persona", "version": "2.0.0"},
        });
        let manifest_bytes = serde_json::to_vec(&manifest).unwrap();
        let archive = test_ustar(&[("ck.json", &manifest_bytes), (prompt, prompt_bytes)]);
        pin.manifest_sha256 = digest(&manifest_bytes);
        pin.archive_sha256 = digest(&archive);
        let package = validate_install_package(&pin, &manifest_bytes, &archive).unwrap();
        assert_eq!(
            package.forked_from,
            Some(ForkedFrom {
                name: "@example/custom-persona".into(),
                version: "2.0.0".into(),
            })
        );
        manifest.as_object_mut().unwrap().remove("forked_from");
        let manifest_bytes = serde_json::to_vec(&manifest).unwrap();
        let archive = test_ustar(&[("ck.json", &manifest_bytes), (prompt, prompt_bytes)]);
        pin.manifest_sha256 = digest(&manifest_bytes);
        pin.archive_sha256 = digest(&archive);
        let package = validate_install_package(&pin, &manifest_bytes, &archive).unwrap();
        assert_eq!(package.forked_from, None);
    }
}

#[cfg(test)]
mod changelog_tests {
    use super::*;

    fn pin(kind: PackageKind, name: &str, version: &str, archive: &[u8]) -> (CatalogPin, Vec<u8>) {
        let manifest = read_ustar(archive).unwrap()["ck.json"].to_vec();
        let pin = CatalogPin {
            name: name.into(),
            incarnation: None,
            version: version.into(),
            kind,
            manifest_sha256: digest(&manifest),
            archive_sha256: digest(archive),
            github: None,
            publisher: None,
            publisher_fingerprint: String::new(),
            root: true,
        };
        (pin, manifest)
    }

    /// A listed `CHANGELOG.md` neither stops a package nor reaches its prompt.
    #[test]
    fn personas_and_roles_read_the_same_with_and_without_a_changelog() {
        macro_rules! archive {
            ($name:literal) => {
                &include_bytes!(concat!(
                    "../../../../test-vectors/ck-catalog-v1/changelog-v1/archives/",
                    $name
                ))[..]
            };
        }
        let personas = [
            ("1.0.0", archive!("persona-1.0.0.tar")),
            ("1.0.1", archive!("persona-1.0.1.tar")),
        ]
        .map(|(version, archive)| {
            let (pin, manifest) = pin(PackageKind::Persona, "@acme/persona-demo", version, archive);
            persona_content(&pin, &manifest, archive)
                .unwrap()
                .prompt_bytes
        });
        assert_eq!(personas[0], personas[1]);
        let roles = [
            ("1.0.0", archive!("role-1.0.0.tar")),
            ("1.0.1", archive!("role-1.0.1.tar")),
        ]
        .map(|(version, archive)| {
            let (pin, manifest) = pin(PackageKind::Role, "@acme/role-demo", version, archive);
            verified_role_package(&pin, &manifest, archive)
                .unwrap()
                .0
                .prompt
        });
        assert_eq!(roles[0], roles[1]);
    }
}
