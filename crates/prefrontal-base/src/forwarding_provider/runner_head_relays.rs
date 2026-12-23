//! Accept old runner-head plan snapshots without restoring any retired tool.

use super::*;
use serde::Deserialize;

pub const PARAM: &str = "relayed_tools";
pub const MAX_BYTES: usize = 256 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Descriptor {
    name: String,
    input_schema: Value,
    #[serde(rename = "description")]
    _description: Option<String>,
    #[serde(rename = "version")]
    _version: Option<ToolVersion>,
    #[serde(rename = "upstream_schema_digest")]
    _upstream_schema_digest: Option<String>,
}

pub fn validate(value: &Value) -> Result<(), ErrorBody> {
    let invalid = |message: &str| errors::invalid_request("params.relayed_tools", message);
    let entries = value
        .as_array()
        .ok_or_else(|| invalid("relayed_tools must be an array"))?;
    if entries.len() > 3
        || serde_json::to_vec(value)
            .map_err(|_| invalid("invalid relay snapshot"))?
            .len()
            > MAX_BYTES
    {
        return Err(invalid(
            "relayed_tools holds at most three descriptors (browser_use, computer_use and code_search) and 256 KiB in total; this snapshot is larger",
        ));
    }
    let descriptors: Vec<Descriptor> = serde_json::from_value(value.clone())
        .map_err(|_| invalid("relay descriptors accept only name, description and input_schema"))?;
    let mut seen = BTreeSet::new();
    for descriptor in descriptors {
        if !matches!(
            descriptor.name.as_str(),
            "browser_use" | "computer_use" | "code_search"
        ) {
            return Err(invalid("relayed_tools may name only browser_use, computer_use and code_search, the tools core relays to other providers"));
        }
        if !seen.insert(descriptor.name.clone()) || !descriptor.input_schema.is_object() {
            return Err(invalid(
                "relay names must be unique and input_schema must be an object",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_snapshot_cannot_restore_runner_head_relays() {
        let served = ServedTools::from_catalog_modules(&[]);
        let bare = json!({"preset":crate::runner_head_tools::PRESET});
        let frozen = json!({"preset":crate::runner_head_tools::PRESET, "params":{(PARAM):[
            {"name":"browser_use","input_schema":{"type":"object"}},
            {"name":"computer_use","input_schema":{"type":"object"}},
            {"name":"code_search","input_schema":{"type":"object"}}
        ]}});
        assert_eq!(
            answer_catalog(&bare, &served).unwrap()["tools"],
            answer_catalog(&frozen, &served).unwrap()["tools"]
        );
    }
}
