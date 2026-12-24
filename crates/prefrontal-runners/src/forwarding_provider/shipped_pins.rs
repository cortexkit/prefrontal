use std::collections::BTreeMap;
use std::sync::LazyLock;

use cortexkit_role_tool_provider::catalog::ToolVersion;
use serde::Deserialize;

#[derive(Deserialize)]
struct ShippedPins {
    legacy: BTreeMap<String, ToolVersion>,
    versions: BTreeMap<String, Vec<ToolVersion>>,
}

static SHIPPED: LazyLock<ShippedPins> = LazyLock::new(|| {
    serde_json::from_str(include_str!("shipped_pins.json"))
        .expect("the checked-in shipped_pins.json parses")
});

pub(super) fn legacy_version(pin: &str) -> Option<ToolVersion> {
    SHIPPED.legacy.get(pin).copied()
}

pub(super) fn contains_version(pin: &str, version: ToolVersion) -> bool {
    SHIPPED
        .versions
        .get(pin)
        .is_some_and(|versions| versions.contains(&version))
}

pub(super) fn versioned_pins() -> impl Iterator<Item = (&'static str, ToolVersion)> {
    SHIPPED
        .versions
        .iter()
        .filter_map(|(pin, versions)| Some((pin.as_str(), *versions.iter().max()?)))
}

#[cfg(test)]
mod tests;
