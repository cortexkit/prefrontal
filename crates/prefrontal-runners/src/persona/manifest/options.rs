use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{expect_string, failure_class, find, reject_unknown_keys, ManifestFailure, Node};

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct PersonaOption {
    pub id: String,
    pub title: String,
    pub values: Vec<PersonaOptionValue>,
    pub default: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct PersonaOptionValue {
    pub id: String,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_tool: Option<OptionMessageTool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum OptionMessageTool {
    Say,
    Notify,
}

impl OptionMessageTool {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Say => "say",
            Self::Notify => "notify",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PersonaOptionLayer {
    Declaration(PersonaOption),
    Override { id: String, default: String },
}

impl PersonaOptionLayer {
    fn id(&self) -> &str {
        match self {
            Self::Declaration(option) => &option.id,
            Self::Override { id, .. } => id,
        }
    }
}

pub(super) fn default_message_tool(options: &[PersonaOption]) -> Option<&'static str> {
    options.iter().find_map(|option| {
        option
            .values
            .iter()
            .find(|value| value.id == option.default)?
            .message_tool
            .map(OptionMessageTool::as_str)
    })
}

pub fn revision_options(manifest: &Value) -> serde_json::Result<Vec<PersonaOption>> {
    manifest
        .get("options")
        .map(|options| serde_json::from_value(options.clone()))
        .transpose()
        .map(Option::unwrap_or_default)
}

pub fn effective_options(
    declarations: &[PersonaOption],
    saved: Option<&BTreeMap<String, String>>,
) -> BTreeMap<String, String> {
    declarations
        .iter()
        .map(|option| {
            let value = saved
                .and_then(|saved| saved.get(&option.id))
                .filter(|id| option.values.iter().any(|value| &value.id == *id))
                .unwrap_or(&option.default);
            (option.id.clone(), value.clone())
        })
        .collect()
}

pub fn effective_message_tool(
    declarations: &[PersonaOption],
    options: &BTreeMap<String, String>,
) -> OptionMessageTool {
    declarations
        .iter()
        .find_map(|option| {
            let selected = options.get(&option.id)?;
            option
                .values
                .iter()
                .find(|value| &value.id == selected)?
                .message_tool
        })
        .unwrap_or(OptionMessageTool::Notify)
}

pub fn revision_default_message_tool(manifest: &Value) -> Option<&'static str> {
    let options: Vec<PersonaOption> =
        serde_json::from_value(manifest.get("options")?.clone()).ok()?;
    default_message_tool(&options)
}

fn invalid(message: impl Into<String>) -> ManifestFailure {
    ManifestFailure::new(failure_class::PERSONA_MANIFEST_OPTIONS_INVALID, message)
}

fn required_string(entries: &[(String, Node)], field: &str) -> Result<String, ManifestFailure> {
    let node =
        find(entries, field).ok_or_else(|| invalid(format!("option is missing `{field}`")))?;
    expect_string(node, field)
}

pub(crate) fn is_option_id(id: &str) -> bool {
    super::is_valid_canonical_id(id) && !id.contains('.')
}

fn identifier(entries: &[(String, Node)], field: &str) -> Result<String, ManifestFailure> {
    let id = required_string(entries, field)?;
    if !is_option_id(&id) {
        return Err(invalid(format!(
            "option `{field}` must be a short lowercase identifier"
        )));
    }
    Ok(id)
}

fn title(entries: &[(String, Node)]) -> Result<String, ManifestFailure> {
    let title = required_string(entries, "title")?;
    if title.trim().is_empty() {
        return Err(invalid("option `title` must not be empty"));
    }
    Ok(title)
}

pub(super) fn parse_options(node: &Node) -> Result<Vec<PersonaOptionLayer>, ManifestFailure> {
    let Node::List(items) = node else {
        return Err(invalid("`options` must be a list"));
    };
    let mut seen = BTreeSet::new();
    items
        .iter()
        .map(|item| {
            let option = parse_option(item)?;
            if !seen.insert(option.id().to_owned()) {
                return Err(invalid(format!(
                    "duplicate option id `{}` in the same layer",
                    option.id()
                )));
            }
            Ok(option)
        })
        .collect()
}

fn parse_option(node: &Node) -> Result<PersonaOptionLayer, ManifestFailure> {
    let Node::Map(entries) = node else {
        return Err(invalid("each `options` entry must be a mapping"));
    };
    reject_unknown_keys(entries, &["id", "title", "values", "default"], "option")?;
    let id = identifier(entries, "id")?;
    let default = identifier(entries, "default")?;
    if entries.len() == 2 {
        return Ok(PersonaOptionLayer::Override { id, default });
    }

    let title = title(entries)?;
    let Some(Node::List(items)) = find(entries, "values") else {
        return Err(invalid(
            "a full option declaration requires a `values` list",
        ));
    };
    let mut seen = BTreeSet::new();
    let values = items
        .iter()
        .map(|item| {
            let value = parse_option_value(item)?;
            if !seen.insert(value.id.clone()) {
                return Err(invalid(format!(
                    "duplicate value id `{}` for option `{id}`",
                    value.id
                )));
            }
            Ok(value)
        })
        .collect::<Result<_, _>>()?;
    Ok(PersonaOptionLayer::Declaration(PersonaOption {
        id,
        title,
        values,
        default,
    }))
}

fn parse_option_value(node: &Node) -> Result<PersonaOptionValue, ManifestFailure> {
    let Node::Map(entries) = node else {
        return Err(invalid("each option value must be a mapping"));
    };
    reject_unknown_keys(entries, &["id", "title", "message_tool"], "option value")?;
    let message_tool = find(entries, "message_tool")
        .map(|node| match expect_string(node, "message_tool")?.as_str() {
            "say" => Ok(OptionMessageTool::Say),
            "notify" => Ok(OptionMessageTool::Notify),
            _ => Err(invalid(
                "option value `message_tool` must be `say` or `notify`",
            )),
        })
        .transpose()?;
    Ok(PersonaOptionValue {
        id: identifier(entries, "id")?,
        title: title(entries)?,
        message_tool,
    })
}

pub(super) fn fold_options(
    options: &mut BTreeMap<String, PersonaOption>,
    layer: &[PersonaOptionLayer],
) -> Result<(), ManifestFailure> {
    for item in layer {
        match item {
            PersonaOptionLayer::Declaration(option) => {
                if options.contains_key(&option.id) {
                    return Err(invalid(format!(
                        "inherited option `{}` may only override `default`",
                        option.id
                    )));
                }
                options.insert(option.id.clone(), option.clone());
            }
            PersonaOptionLayer::Override { id, default } => {
                let option = options
                    .get_mut(id)
                    .ok_or_else(|| invalid(format!("cannot override undeclared option `{id}`")))?;
                option.default.clone_from(default);
            }
        }
    }
    Ok(())
}

pub(super) fn validate_options(
    options: BTreeMap<String, PersonaOption>,
) -> Result<Vec<PersonaOption>, ManifestFailure> {
    let mut message_tool_option = None;
    for option in options.values() {
        if !option.values.iter().any(|value| value.id == option.default) {
            return Err(invalid(format!(
                "option `{}` defaults to undeclared value `{}`",
                option.id, option.default
            )));
        }
        if option
            .values
            .iter()
            .any(|value| value.message_tool.is_some())
        {
            if let Some(prior) = message_tool_option.replace(&option.id) {
                return Err(invalid(format!(
                    "both options `{prior}` and `{}` declare `message_tool`",
                    option.id
                )));
            }
        }
    }
    Ok(options.into_values().collect())
}

#[cfg(test)]
mod tests;
