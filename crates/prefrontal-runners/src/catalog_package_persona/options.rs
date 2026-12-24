use std::collections::BTreeMap;

use crate::persona::manifest::PersonaOption;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OptionProvenance {
    pub declared_by: Option<String>,
    pub default_from: Option<String>,
    pub local: bool,
}

#[derive(Debug)]
pub(super) enum LayerRefusal<'a> {
    Changed(&'a str),
    MessageToolConflict(&'a str),
}

impl<'a> LayerRefusal<'a> {
    pub(super) fn parts(&self) -> (&'static str, &'static str, &'a str) {
        match self {
            Self::Changed(id) => (
                "persona_layer_option_changed",
                "A persona layer may redeclare an option of its base only to change its default; its title and values must stay exactly as the base declares them.",
                id,
            ),
            Self::MessageToolConflict(id) => (
                "persona_message_tool_conflict",
                "Only one option in a persona and its bases may choose the reply tool (message_tool); this layer adds a second one.",
                id,
            ),
        }
    }
}

pub(super) fn merge_layer_with_provenance<'a>(
    composed: &mut BTreeMap<&'a str, &'a PersonaOption>,
    layer: &'a [PersonaOption],
    package: &str,
    local: bool,
    provenance: &mut BTreeMap<String, OptionProvenance>,
) -> Result<(), LayerRefusal<'a>> {
    merge_layer(composed, layer)?;
    for option in layer {
        provenance
            .entry(option.id.clone())
            .and_modify(|origin| {
                origin.default_from = Some(package.into());
                origin.local |= local;
            })
            .or_insert_with(|| OptionProvenance {
                declared_by: Some(package.into()),
                default_from: Some(package.into()),
                local,
            });
    }
    Ok(())
}

pub(super) fn merge_layer<'a>(
    composed: &mut BTreeMap<&'a str, &'a PersonaOption>,
    layer: &'a [PersonaOption],
) -> Result<(), LayerRefusal<'a>> {
    for option in layer {
        let id = option.id.as_str();
        if let Some(inherited) = composed.get(id) {
            if option.title != inherited.title || option.values != inherited.values {
                return Err(LayerRefusal::Changed(id));
            }
        } else if has_message_tool(option)
            && composed.values().any(|option| has_message_tool(option))
        {
            return Err(LayerRefusal::MessageToolConflict(id));
        }
        composed.insert(id, option);
    }
    Ok(())
}

fn has_message_tool(option: &PersonaOption) -> bool {
    option
        .values
        .iter()
        .any(|value| value.message_tool.is_some())
}
