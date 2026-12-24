//! Review immutable settings supplied by the daemon, without consulting disk.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;
use subc_config::{ApplyKind, FieldChange, Layer, LayerValue, RecordedValue};
use subc_protocol::config::{
    ConfigLayerSnapshot, ConfigReviewRefusal, ConfigReviewReply, ConfigReviewRequest, ConfigView,
};

use super::schema::{managed_schema, review_layers};

const MODULE: &str = prefrontal_core::MODULE_ID;

fn documents(snapshots: &[ConfigLayerSnapshot]) -> Result<Vec<LayerValue>, ConfigReviewRefusal> {
    snapshots
        .iter()
        .filter_map(|snapshot| {
            let bytes = snapshot.bytes.as_ref()?;
            Some((|| {
                let layer = snapshot.layer.known_layer().ok_or_else(|| {
                    invalid("The daemon sent a settings layer prefrontal doesn't know.")
                })?;
                let text = std::str::from_utf8(bytes)
                    .map_err(|_| invalid("This settings file isn't valid UTF-8 text."))?;
                let value = crate::jsonc::parse_jsonc_value(text)
                    .map_err(|_| invalid("This settings file isn't valid JSON with comments."))?;
                Ok(LayerValue::new(layer, value))
            })())
        })
        .collect()
}

/// Read a saved view again under this program's schema. A newer program can know
/// more settings or narrower limits than the one that saved it. `None` when the
/// saved files no longer pass.
pub fn read_again(mut view: ConfigView) -> Option<ConfigView> {
    let layers = documents(&view.layers).ok()?;
    let reviewed = review_layers(&layers, view.project_id.as_deref()).ok()?;
    view.effective = reviewed.effective;
    view.sources = reviewed.sources;
    view.attempt = None;
    Some(view)
}

pub fn user_remote_consent(view: &ConfigView) -> bool {
    view.layers
        .iter()
        .filter(|snapshot| snapshot.layer.known_layer() == Some(Layer::User))
        .filter_map(|snapshot| std::str::from_utf8(snapshot.bytes.as_deref()?).ok())
        .filter_map(|text| crate::jsonc::parse_jsonc_value(text).ok())
        .any(|value| value.pointer("/remote_exec/enabled") == Some(&Value::Bool(true)))
}

pub fn review(request: ConfigReviewRequest) -> ConfigReviewReply {
    let project = request
        .layers
        .iter()
        .find_map(|layer| layer.project_id.clone())
        .or_else(|| request.base.as_ref()?.project_id.clone());
    match review_request(&request, project.as_deref()) {
        Ok(fields) => ConfigReviewReply::new(fields, vec![]),
        Err(mut refusal) => {
            refusal.project_id = project;
            ConfigReviewReply::new(vec![], vec![refusal])
        }
    }
}

fn invalid(reason: &str) -> ConfigReviewRefusal {
    ConfigReviewRefusal::new("value_invalid", vec![], vec![reason.into()])
}

fn review_request(
    request: &ConfigReviewRequest,
    project: Option<&str>,
) -> Result<Vec<FieldChange>, ConfigReviewRefusal> {
    let layers = documents(&request.layers)?;
    let candidate = review_layers(&layers, project).map_err(|issue| {
        ConfigReviewRefusal::new(issue.token, vec![issue.path], vec![issue.message])
    })?;
    let base = request.base.as_ref();
    let old = base.map(|base| &base.effective).unwrap_or(&Value::Null);
    let schema = managed_schema();
    let old_record = schema.record(old).map_err(|_| {
        invalid("Prefrontal couldn't read its current settings to compare them with this change.")
    })?;
    let new_record = schema
        .record(&candidate.effective)
        .map_err(|_| invalid("Prefrontal couldn't read the changed settings to compare them."))?;
    let mut paths = BTreeSet::new();
    leaf_paths(old, "", &mut paths);
    leaf_paths(&candidate.effective, "", &mut paths);
    Ok(paths
        .into_iter()
        .filter_map(|path| {
            let a = old.pointer(&path);
            let b = candidate.effective.pointer(&path);
            let old_source = base
                .map(|base| source(&base.sources, &path))
                .unwrap_or(Layer::Default);
            let new_source = source(&candidate.sources, &path);
            if a == b && old_source == new_source {
                return None;
            }
            let apply = if path == "/harness" || path.starts_with("/harness/") {
                ApplyKind::ModuleRestart
            } else {
                ApplyKind::Live
            };
            let mut change = FieldChange::new(
                MODULE,
                &path,
                RecordedValue::new(old_record.pointer(&path).cloned().unwrap_or_default()),
                RecordedValue::new(new_record.pointer(&path).cloned().unwrap_or_default()),
                apply,
            );
            change.old_source = old_source;
            change.new_source = new_source;
            change.project_id = project.map(str::to_owned);
            Some(change)
        })
        .collect())
}

fn leaf_paths(value: &Value, path: &str, paths: &mut BTreeSet<String>) {
    if let Some(object) = value.as_object().filter(|object| !object.is_empty()) {
        for (key, value) in object {
            leaf_paths(
                value,
                &format!("{path}/{}", key.replace('~', "~0").replace('/', "~1")),
                paths,
            );
        }
    } else if !path.is_empty() {
        paths.insert(path.into());
    }
}

fn source(sources: &BTreeMap<String, Layer>, mut path: &str) -> Layer {
    if let Some((_, layer)) = sources
        .range(format!("{path}/")..)
        .next()
        .filter(|(child, _)| child.starts_with(&format!("{path}/")))
    {
        return *layer;
    }
    loop {
        if let Some(layer) = sources.get(path) {
            return *layer;
        }
        let Some((parent, _)) = path.rsplit_once('/') else {
            return Layer::Default;
        };
        path = parent;
    }
}
