use std::collections::BTreeMap;
use std::path::Path;

use prefrontal_base::catalog_skill::mapped_id;
use prefrontal_base::persona::private::validate_release_manifest;
use prefrontal_core_store::local_persona::{
    digest,
    release::{ReleaseFiles, ReleasePlan},
    LocalPersona, LocalPersonaRow,
};
use semver::Version;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::{
    super::{refusal, store_error},
    changelog,
};

pub(super) fn name(params: &Value, package: &LocalPersona) -> Result<String, ErrorBody> {
    let scope = params["scope"].as_str().ok_or_else(|| invalid("name"))?;
    let prefix = format!("@{scope}/");
    let name = match params.get("name") {
        Some(name) => name.as_str().ok_or_else(|| invalid("name"))?.to_owned(),
        None => format!(
            "{prefix}{}",
            package
                .name
                .strip_prefix("local:")
                .ok_or_else(|| invalid("name"))?
        ),
    };
    let slug = name.strip_prefix(&prefix).ok_or_else(|| invalid("name"))?;
    // Releases prepared on any platform need scope and slug directories that work on Windows.
    if mapped_id(&name).is_err() || windows_device_name(scope) || windows_device_name(slug) {
        return Err(invalid("name"));
    }
    Ok(name)
}

fn windows_device_name(part: &str) -> bool {
    let stem = part.split_once('.').map_or(part, |(stem, _)| stem);
    matches!(
        stem.as_bytes(),
        b"con"
            | b"prn"
            | b"aux"
            | b"nul"
            | [b'c', b'o', b'm', b'0'..=b'9']
            | [b'l', b'p', b't', b'0'..=b'9']
    )
}

pub(super) fn plan(
    params: &Value,
    name: &str,
    row: &LocalPersonaRow,
    package: LocalPersona,
    data_dir: Option<&Path>,
    baseline: Option<ReleaseFiles>,
) -> Result<ReleasePlan, ErrorBody> {
    let changes = changelog::requested(params)?;
    let explicit = params
        .get("version")
        .map(|value| {
            value
                .as_str()
                .and_then(|v| Version::parse(v).ok())
                .ok_or_else(|| invalid("version"))
        })
        .transpose()?;
    let baseline_version = baseline
        .as_ref()
        .map(|baseline| Version::parse(&baseline.version))
        .transpose()
        .map_err(store_error)?;
    let before = baseline
        .as_ref()
        .map(|baseline| {
            serde_json::from_str::<Value>(&baseline.manifest).map(|mut manifest| {
                manifest
                    .as_object_mut()
                    .expect("stored release manifest is an object")
                    .remove("version");
                // New notes alone are no new release.
                if let Some(files) = manifest["files"].as_array_mut() {
                    files.retain(|file| file["path"] != changelog::FILE);
                }
                manifest
            })
        })
        .transpose()
        .map_err(store_error)?;
    let mut manifest = manifest(params, name, row, &package)?;
    let unchanged = before.as_ref() == Some(&manifest)
        && baseline
            .as_ref()
            .is_some_and(|baseline| baseline.prompt == package.prompt);
    let version = match (&explicit, &baseline_version, &before) {
        (Some(version), _, _) => version.clone(),
        (None, Some(version), _) if unchanged => version.clone(),
        (None, Some(version), Some(before)) => bump(version, patch_only(before, &manifest))?,
        _ => Version::new(1, 0, 0),
    };
    let version_text = version.to_string();
    let first = baseline.is_none();
    let earlier = baseline.map_or_else(Vec::new, |baseline| baseline.changelog);
    // An app without the member leaves a version out of the history. The next
    // file then has to start anew, because the Catalog refuses a gap.
    let changelog = match changes.clone() {
        Some(changes) if !changes.is_empty() => changelog::extend(&version_text, changes, earlier),
        _ => Vec::new(),
    };
    let notes = (!changelog.is_empty()).then(|| changelog::text(&changelog));
    if let (Some(notes), Some(files)) = (&notes, manifest["files"].as_array_mut()) {
        files.insert(
            0,
            json!({"path": changelog::FILE, "bytes": notes.len(), "sha256": digest(notes.as_bytes())}),
        );
    }
    let content_hash = content_hash(&manifest, &package.prompt);
    manifest["version"] = json!(version_text);
    let serialized = manifest.to_string();
    validate_release_manifest(
        serialized.as_bytes(),
        package.prompt.as_bytes(),
        notes.as_deref().map(str::as_bytes),
    )
    .map_err(|field| invalid(&field))?;
    if unchanged {
        return Err(ErrorBody::new(
            "release_unchanged",
            "Nothing changed since this persona's last release.",
        ));
    }
    if baseline_version
        .as_ref()
        .is_some_and(|baseline| !version.cmp_precedence(baseline).is_gt())
    {
        return Err(version_exists(name, &version_text));
    }
    if !first && changes.is_some_and(|changes| changes.is_empty()) {
        return Err(changelog::missing());
    }
    let data_dir = data_dir.ok_or_else(|| store_error("missing persona release data directory"))?;
    let dir = std::path::absolute(data_dir)
        .map_err(super::files::io_error)?
        .join("persona-releases")
        .join(name.trim_start_matches('@'))
        .join(&version_text);
    let path = dir
        .to_str()
        .ok_or_else(|| store_error("persona release path is not UTF-8"))?;
    let mut reply = json!({"path": path, "preview": manifest});
    if !changelog.is_empty() {
        reply["changelog"] = json!(changelog);
    }
    Ok(ReleasePlan {
        files: ReleaseFiles {
            version: version_text,
            manifest: serialized,
            prompt: package.prompt,
            changelog,
        },
        content_hash,
        reply,
    })
}

fn manifest(
    params: &Value,
    name: &str,
    row: &LocalPersonaRow,
    package: &LocalPersona,
) -> Result<Value, ErrorBody> {
    if package.body["extends"].as_str() == Some(name)
        || package.closure["source"]["layers"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|layer| layer["source_kind"] == "catalog" && layer["logical_path"] == name)
    {
        return Err(invalid("name"));
    }
    let requires: BTreeMap<String, String> =
        serde_json::from_value(package.closure["requires"].clone())
            .map_err(|_| invalid("requires.packages"))?;
    let requires = requires
        .into_iter()
        // Compatible, not exact: a computer has one version of each package, so
        // an exact one would hold back every later update of a shared base.
        .map(|(name, version)| (name, format!("^{version}")))
        .collect::<BTreeMap<_, _>>();
    let mut body = package.body.clone();
    body.as_object_mut()
        .ok_or_else(|| invalid("body"))?
        .insert("prompt".into(), json!("PROMPT.md"));
    let mut manifest = json!({
        "schema": "ck-package/v1", "kind": "persona", "name": name,
        "title": package.title, "summary": package.summary,
        "license": params["license"].as_str().ok_or_else(|| invalid("body"))?,
        "source": params["source"].as_str().ok_or_else(|| invalid("body"))?,
        "requires": {"capabilities": [], "packages": requires},
        "files": [{"path": "PROMPT.md", "bytes": package.prompt.len(), "sha256": digest(package.prompt.as_bytes())}],
        "body": body,
    });
    if let Some(origin) = &row.forked_from {
        manifest["forked_from"] = json!(origin);
    }
    Ok(manifest)
}

pub(super) fn content_hash(manifest: &Value, prompt: &str) -> String {
    digest(json!([manifest, prompt]).to_string().as_bytes())
}

fn patch_only(before: &Value, after: &Value) -> bool {
    let structural = |manifest: &Value| {
        let mut object = manifest.as_object().unwrap().clone();
        for field in [
            "files",
            "title",
            "summary",
            "license",
            "source",
            "forked_from",
        ] {
            object.remove(field);
        }
        object
    };
    structural(before) == structural(after)
}

fn bump(base: &Version, patch: bool) -> Result<Version, ErrorBody> {
    if patch {
        base.patch
            .checked_add(1)
            .map(|patch| Version::new(base.major, base.minor, patch))
    } else {
        base.minor
            .checked_add(1)
            .map(|minor| Version::new(base.major, minor, 0))
    }
    .ok_or_else(|| invalid("version"))
}

fn invalid(field: &str) -> ErrorBody {
    refusal(
        "release_invalid",
        "A release field is invalid; `field` names it.",
        json!({"field":field}),
    )
}

pub(super) fn version_exists(name: &str, version: &str) -> ErrorBody {
    refusal(
        "release_version_exists",
        "This version is already released. Choose a higher version.",
        json!({"name":name, "version":version}),
    )
}
