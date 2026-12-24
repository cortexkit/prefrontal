use super::{view_manifest, ViewManifest};
use cortexkit_role_tool_provider::{
    call::{SchemaPin, VersionedSchemaPin},
    catalog::ToolVersion,
    views::ViewTool,
};
use prefrontal_core::held_memory::HeldBytes;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::LazyLock;

#[derive(Deserialize)]
struct Entry {
    tool: String,
    schema_digest: String,
    semantics: u64,
    input_schema: Value,
    // Keep the old manifest when the current template doesn't fit this schema.
    view: Option<ViewManifest>,
    // A tp2 view can keep the revision and version its consumer already holds,
    // independent of later versions shipped under the same pin.
    #[serde(default)]
    wire_overrides: BTreeMap<String, FrozenView>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FrozenView {
    template_revision: u64,
    tool: FrozenTool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FrozenTool {
    version: ToolVersion,
}

impl Entry {
    fn tp1_pin(&self) -> String {
        SchemaPin::new(&self.tool, &self.schema_digest, self.semantics)
            .encode()
            .expect("a tool view history entry names a valid tp1 pin")
    }

    fn manifest(&self, tool: ViewTool) -> ViewManifest {
        let mut view = self
            .view
            .clone()
            .or_else(|| view_manifest(&self.tool))
            .expect("a tool view history entry has a saved or current manifest");
        view.tool = Some(tool);
        view
    }
}

static HISTORY: LazyLock<Vec<Entry>> = LazyLock::new(|| {
    prefrontal_core::held_memory::register(|report| {
        let bytes: usize = HISTORY
            .iter()
            .map(|entry| {
                std::mem::size_of::<Entry>()
                    + entry.input_schema.held_bytes(report.meter())
                    + entry
                        .view
                        .as_ref()
                        .map_or(0, prefrontal_core::held_memory::serialized_bytes)
            })
            .sum();
        report.push("tool_views.history", Some((HISTORY.len(), bytes)));
    });
    serde_json::from_str(include_str!(
        "../../../../prefrontal-core-module/views/history.json"
    ))
    .expect("the checked-in tool view history parses")
});

static VIEWS: LazyLock<BTreeMap<String, Value>> = LazyLock::new(|| {
    prefrontal_core::held_memory::register(|report| {
        report.plain("tool_views.by_pin", LazyLock::force(&VIEWS));
    });
    index(&HISTORY, super::super::shipped_pins::versioned_pins())
});

fn index<'a>(
    history: &[Entry],
    versioned: impl IntoIterator<Item = (&'a str, ToolVersion)>,
) -> BTreeMap<String, Value> {
    let mut views = BTreeMap::new();
    let mut schemas = BTreeMap::new();
    for entry in history {
        views.insert(
            entry.tp1_pin(),
            json!(entry.manifest(ViewTool::new(
                &entry.tool,
                entry.input_schema.clone(),
                entry.semantics,
            ))),
        );
        // A tp2 pin identifies the schema and major, not the tp1 semantics.
        schemas
            .entry((entry.tool.as_str(), entry.schema_digest.as_str()))
            .or_insert(entry);
    }
    // A schema in history need not have shipped as tp2. Only serve the tp2
    // pins listed in shipped_pins.json.
    for (wire, version) in versioned {
        let Ok(VersionedSchemaPin::Tp2(pin)) = VersionedSchemaPin::parse(wire) else {
            continue;
        };
        if let Some(entry) = schemas.get(&(pin.tool.as_str(), pin.schema_digest.as_str())) {
            let frozen = entry.wire_overrides.get(wire);
            let mut view = entry.manifest(ViewTool::new_versioned(
                &entry.tool,
                entry.input_schema.clone(),
                frozen.map_or(version, |view| view.tool.version),
            ));
            if let Some(frozen) = frozen {
                view.template_revision = frozen.template_revision;
            }
            views.insert(wire.into(), json!(view));
        }
    }
    views
}

pub(super) fn view(pin: &str) -> Option<&'static Value> {
    VIEWS.get(pin)
}

#[cfg(test)]
mod tests;
