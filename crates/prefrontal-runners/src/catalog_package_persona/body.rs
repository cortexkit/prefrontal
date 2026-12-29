use std::collections::{BTreeMap, BTreeSet};

use prefrontal_ground::skill_inventory::is_folder_skill_name;
use serde_json::{Map, Value};

use crate::catalog_blob::valid_digest;
use crate::catalog_github_skill::{split_name, valid_commit};
use crate::catalog_skill::{display_title, mapped_id, path_valid};
use crate::persona::manifest::{
    CapabilityDelivery, OptionMessageTool, PersonaCapability, PersonaNeed, PersonaOption,
    PersonaOptionValue, PersonaSkill, SkillDelivery,
};

type Fields = Map<String, Value>;
type BodyResult<T> = Result<T, String>;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn catalog_persona_cannot_bind_a_folder_skill() {
        let body = json!({"prompt":"prompt.md", "capabilities":[], "flows":[],
            "skills":[{"skill":"notes", "need":"mandatory"}]});
        let requires = BTreeMap::from([("notes".to_owned(), "^1".to_owned())]);
        assert_eq!(
            install_persona(&body, &requires).err().as_deref(),
            Some("body.skills[].skill")
        );
    }

    #[test]
    fn role_cannot_declare_a_folder_skill() {
        let mut body =
            json!({"prompt":"prompt.md", "implements":"example/review@1", "capabilities":[]});
        assert!(role(&body, &BTreeMap::new()).is_ok());
        body["skills"] = json!([{"skill":"notes", "need":"mandatory"}]);
        assert_eq!(role(&body, &BTreeMap::new()).unwrap_err(), "body.skills");
    }

    #[test]
    fn github_skill_persona_reference_vectors() {
        let vectors: Value = serde_json::from_str(include_str!(
            "../../../../test-vectors/ck-catalog-v1/github-skills.json"
        ))
        .unwrap();
        for case in vectors["bodies"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|case| case["name"].as_str().unwrap().starts_with("persona_"))
        {
            let manifest: Value =
                serde_json::from_str(case["manifest_text"].as_str().unwrap()).unwrap();
            let requires =
                serde_json::from_value(manifest["requires"]["packages"].clone()).unwrap();
            let result = install_persona(&manifest["body"], &requires);
            if case["expect"]["ok"] == true {
                assert!(result.is_ok(), "{}: {:?}", case["name"], result.err());
            } else {
                assert_eq!(
                    result.err().as_deref(),
                    case["expect"]["detail"]["field"].as_str(),
                    "{}",
                    case["name"]
                );
            }
        }
    }
}

#[derive(Clone, Default)]
pub(super) struct Lists {
    pub(super) capabilities: Vec<PersonaCapability<Option<CapabilityDelivery>>>,
    pub(super) flows: BTreeMap<String, PersonaNeed>,
    pub(super) skills: Vec<PersonaSkill<Option<SkillDelivery>>>,
    pub(super) options: Vec<PersonaOption>,
}

pub(super) fn install_persona(
    body: &Value,
    requires: &BTreeMap<String, String>,
) -> BodyResult<Lists> {
    persona_with_package_bindings(body, requires, false)
}

pub(super) fn private_persona(
    body: &Value,
    requires: &BTreeMap<String, String>,
) -> BodyResult<Lists> {
    persona_with_package_bindings(body, requires, true)
}

fn persona_with_package_bindings(
    body: &Value,
    requires: &BTreeMap<String, String>,
    allow_folders: bool,
) -> BodyResult<Lists> {
    persona_with_binding(
        body,
        &|name| mapped_id(name).is_ok() && requires.contains_key(name),
        &|name| mapped_id(name).is_ok(),
        allow_folders,
    )
}

pub(super) fn persona_with_refs(
    body: &Value,
    is_bound: &impl Fn(&str) -> bool,
    allow_folders: bool,
) -> BodyResult<Lists> {
    persona_with_binding(body, is_bound, is_bound, allow_folders)
}

fn persona_with_binding(
    body: &Value,
    is_bound: &impl Fn(&str) -> bool,
    name_only: &impl Fn(&str) -> bool,
    allow_folders: bool,
) -> BodyResult<Lists> {
    let body = object(
        body,
        "body",
        &[
            "prompt",
            "extends",
            "memory_profile",
            "capabilities",
            "flows",
            "skills",
            "implements",
            "delegates_to",
            "routing",
            "activation",
            "options",
        ],
    )?;
    string_matching(member(body, "prompt"), "body.prompt", path_valid)?;
    for (key, field) in [
        ("extends", "body.extends"),
        ("memory_profile", "body.memory_profile"),
    ] {
        if let Some(value) = body.get(key) {
            string_matching(value, field, |name| {
                if key == "memory_profile" {
                    name_only(name)
                } else {
                    is_bound(name)
                }
            })?;
        }
    }
    if let Some(contracts) = body.get("implements") {
        let mut seen = BTreeSet::new();
        for value in array(contracts, "body.implements")? {
            let id = string_matching(value, "body.implements[]", contract_id)?;
            unique(&mut seen, id, "body.implements")?;
        }
    }
    if let Some(delegates) = body.get("delegates_to") {
        let field = "body.delegates_to";
        for (contract, value) in delegates.as_object().ok_or(field)? {
            if !contract_id(contract) {
                return Err(field.into());
            }
            if !value.is_null() {
                string_matching(value, field, is_bound)?;
            }
        }
    }
    if body
        .get("routing")
        .is_some_and(|routing| !routing.is_object())
    {
        return Err("body.routing".into());
    }
    if let Some(activation) = body.get("activation") {
        for item in array(activation, "body.activation")? {
            if !item.is_object() {
                return Err("body.activation[]".into());
            }
        }
    }
    Ok(Lists {
        capabilities: capabilities(member(body, "capabilities"))?,
        flows: flows(member(body, "flows"), name_only)?,
        skills: skills(member(body, "skills"), is_bound, allow_folders)?,
        options: body
            .get("options")
            .map(options)
            .transpose()?
            .unwrap_or_default(),
    })
}

fn options(value: &Value) -> BodyResult<Vec<PersonaOption>> {
    const OPTIONS: &str = "body.options";
    const VALUES: &str = "body.options[].values";
    const TOOL: &str = "body.options[].values[].message_tool";
    let items = array(value, OPTIONS)?;
    if items.len() > 8 {
        return Err(OPTIONS.into());
    }
    let mut option_ids = BTreeSet::new();
    let mut has_message_tool = false;
    items
        .iter()
        .map(|item| {
            let fields = option_fields(
                item,
                OPTIONS,
                "body.options[]",
                &["id", "title", "values", "default"],
                &[],
            )?;
            let id = string_matching(member(fields, "id"), "body.options[].id", option_id)?;
            unique(&mut option_ids, id, OPTIONS)?;
            let title = string_matching(
                member(fields, "title"),
                "body.options[].title",
                option_title,
            )?;
            let items = array(member(fields, "values"), VALUES)?;
            if !(2..=8).contains(&items.len()) {
                return Err(VALUES.into());
            }
            let mut value_ids = BTreeSet::new();
            let values = items
                .iter()
                .map(|item| {
                    let fields = option_fields(
                        item,
                        VALUES,
                        "body.options[].values[]",
                        &["id", "title"],
                        &["message_tool"],
                    )?;
                    let id = string_matching(
                        member(fields, "id"),
                        "body.options[].values[].id",
                        option_id,
                    )?;
                    unique(&mut value_ids, id, VALUES)?;
                    let title = string_matching(
                        member(fields, "title"),
                        "body.options[].values[].title",
                        option_title,
                    )?;
                    let message_tool = match fields.get("message_tool") {
                        None => None,
                        Some(tool) => Some(match tool.as_str() {
                            Some("say") => OptionMessageTool::Say,
                            Some("notify") => OptionMessageTool::Notify,
                            _ => return Err(TOOL.into()),
                        }),
                    };
                    Ok(PersonaOptionValue {
                        id: id.into(),
                        title: title.into(),
                        message_tool,
                    })
                })
                .collect::<BodyResult<Vec<_>>>()?;
            let default =
                string_matching(member(fields, "default"), "body.options[].default", |id| {
                    value_ids.contains(id)
                })?;
            let tool_count = values
                .iter()
                .filter(|value| value.message_tool.is_some())
                .count();
            if tool_count != 0 {
                if has_message_tool || tool_count != values.len() {
                    return Err(TOOL.into());
                }
                has_message_tool = true;
            }
            Ok(PersonaOption {
                id: id.into(),
                title: title.into(),
                values,
                default: default.into(),
            })
        })
        .collect()
}

fn option_fields<'a>(
    value: &'a Value,
    array_field: &str,
    object_field: &str,
    required: &[&str],
    optional: &[&str],
) -> BodyResult<&'a Fields> {
    let fields = value.as_object().ok_or(array_field)?;
    if let Some(key) = required
        .iter()
        .copied()
        .find(|key| !fields.contains_key(*key))
    {
        return Err(format!("{object_field}.{key}"));
    }
    if let Some(key) = fields
        .keys()
        .map(String::as_str)
        .find(|key| !required.contains(key) && !optional.contains(key))
    {
        return Err(format!("{object_field}.{key}"));
    }
    Ok(fields)
}

fn option_id(id: &str) -> bool {
    let mut bytes = id.bytes();
    id.len() <= 32
        && bytes.next().is_some_and(|byte| byte.is_ascii_lowercase())
        && bytes.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

fn option_title(title: &str) -> bool {
    display_title(title, 40)
}

pub(super) fn role(
    body: &Value,
    requires: &BTreeMap<String, String>,
) -> BodyResult<(String, Vec<String>)> {
    let body = object(body, "body", &["prompt", "implements", "capabilities"])?;
    string_matching(member(body, "prompt"), "body.prompt", path_valid)?;
    let implements = string_matching(member(body, "implements"), "body.implements", contract_id)?;
    let mut seen = BTreeSet::new();
    let capabilities = array(member(body, "capabilities"), "body.capabilities")?
        .iter()
        .map(|value| {
            let tag = string_matching(value, "body.capabilities[]", capability_tag)?;
            unique(&mut seen, tag, "body.capabilities")?;
            Ok(tag.to_owned())
        })
        .collect::<BodyResult<Vec<_>>>()?;
    if !requires.is_empty() {
        return Err("requires.packages".into());
    }
    Ok((implements.into(), capabilities))
}

pub(super) fn prompt(body: &Value) -> BodyResult<&str> {
    string_matching(&body["prompt"], "body.prompt", path_valid)
}

fn capabilities(value: &Value) -> BodyResult<Vec<PersonaCapability<Option<CapabilityDelivery>>>> {
    let mut seen = BTreeSet::new();
    array(value, "body.capabilities")?
        .iter()
        .map(|value| {
            let item = object(
                value,
                "body.capabilities[]",
                &["capability", "need", "delivery"],
            )?;
            let tag = string_matching(
                member(item, "capability"),
                "body.capabilities[].capability",
                capability_tag,
            )?;
            unique(&mut seen, tag, "body.capabilities")?;
            let need = need(member(item, "need"), "body.capabilities[].need")?;
            let default_delivery = match delivery(item, need, "body.capabilities[].delivery")? {
                None | Some("direct") => CapabilityDelivery::Direct,
                Some("pinned") => CapabilityDelivery::Pinned,
                Some("search") => CapabilityDelivery::Search,
                _ => return Err("body.capabilities[].delivery".into()),
            };
            Ok(PersonaCapability {
                capability: tag.into(),
                need,
                default_delivery: Some(default_delivery),
            })
        })
        .collect()
}

fn flows(
    value: &Value,
    is_bound: &impl Fn(&str) -> bool,
) -> BodyResult<BTreeMap<String, PersonaNeed>> {
    let mut seen = BTreeSet::new();
    array(value, "body.flows")?
        .iter()
        .map(|value| {
            let item = object(value, "body.flows[]", &["flow", "need"])?;
            let name = string_matching(member(item, "flow"), "body.flows[].flow", is_bound)?;
            unique(&mut seen, name, "body.flows")?;
            Ok((
                name.into(),
                need(member(item, "need"), "body.flows[].need")?,
            ))
        })
        .collect()
}

fn skills(
    value: &Value,
    is_bound: &impl Fn(&str) -> bool,
    allow_folders: bool,
) -> BodyResult<Vec<PersonaSkill<Option<SkillDelivery>>>> {
    let mut seen = BTreeSet::new();
    array(value, "body.skills")?
        .iter()
        .map(|value| {
            let item = object(
                value,
                "body.skills[]",
                &["skill", "need", "delivery", "commit", "content_sha256"],
            )?;
            let name = string_matching(member(item, "skill"), "body.skills[].skill", |name| {
                split_name(name).is_some()
                    || is_bound(name)
                    || (allow_folders && is_folder_skill_name(name))
            })?;
            for (key, field, valid) in [
                (
                    "commit",
                    "body.skills[].commit",
                    valid_commit as fn(&str) -> bool,
                ),
                (
                    "content_sha256",
                    "body.skills[].content_sha256",
                    valid_digest,
                ),
            ] {
                if name.starts_with("github:") {
                    string_matching(member(item, key), field, valid)?;
                } else if item.contains_key(key) {
                    return Err(field.into());
                }
            }
            unique(&mut seen, name, "body.skills")?;
            let need = need(member(item, "need"), "body.skills[].need")?;
            let default_delivery = match delivery(item, need, "body.skills[].delivery")? {
                None | Some("pinned") => SkillDelivery::Pinned,
                Some("search") => SkillDelivery::Search,
                _ => return Err("body.skills[].delivery".into()),
            };
            Ok(PersonaSkill {
                skill: name.into(),
                need,
                default_delivery: Some(default_delivery),
            })
        })
        .collect()
}

fn object<'a>(value: &'a Value, field: &str, allowed: &[&str]) -> BodyResult<&'a Fields> {
    let object = value.as_object().ok_or(field)?;
    if let Some(extra) = object.keys().find(|key| !allowed.contains(&key.as_str())) {
        return Err(format!("{field}.{extra}"));
    }
    Ok(object)
}

fn member<'a>(object: &'a Fields, key: &str) -> &'a Value {
    object.get(key).unwrap_or(&Value::Null)
}

fn array<'a>(value: &'a Value, field: &str) -> BodyResult<&'a [Value]> {
    value
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| field.into())
}

fn string_matching<'a>(
    value: &'a Value,
    field: &str,
    valid: impl FnOnce(&str) -> bool,
) -> BodyResult<&'a str> {
    value
        .as_str()
        .filter(|s| valid(s))
        .ok_or_else(|| field.into())
}

fn unique<'a>(seen: &mut BTreeSet<&'a str>, id: &'a str, field: &str) -> BodyResult<()> {
    if seen.insert(id) {
        Ok(())
    } else {
        Err(field.into())
    }
}

fn need(value: &Value, field: &str) -> BodyResult<PersonaNeed> {
    match value.as_str() {
        Some("mandatory") => Ok(PersonaNeed::Mandatory),
        Some("recommended") => Ok(PersonaNeed::Recommended),
        Some("optional") => Ok(PersonaNeed::Optional),
        _ => Err(field.into()),
    }
}

fn delivery<'a>(item: &'a Fields, need: PersonaNeed, field: &str) -> BodyResult<Option<&'a str>> {
    match (need, item.get("delivery")) {
        (PersonaNeed::Mandatory, None) => Ok(None),
        (PersonaNeed::Mandatory, Some(_)) | (_, None) => Err(field.into()),
        (_, Some(value)) => value.as_str().map(Some).ok_or_else(|| field.into()),
    }
}

fn positive_version(value: &str) -> bool {
    matches!(value.as_bytes().first(), Some(b'1'..=b'9'))
        && value.bytes().all(|b| b.is_ascii_digit())
}

fn lower_alphanumeric(b: u8) -> bool {
    b.is_ascii_lowercase() || b.is_ascii_digit()
}

fn segments(value: &str, separator: char, valid: impl Fn(u8) -> bool) -> bool {
    value
        .split(separator)
        .all(|word| !word.is_empty() && word.bytes().all(&valid))
}

fn capability_tag(tag: &str) -> bool {
    if tag.len() > 128 {
        return false;
    }
    let Some((name, version)) = tag.split_once("/v") else {
        return false;
    };
    let name = if let Some((namespace, name)) = name.split_once(':') {
        if !segments(namespace, '-', lower_alphanumeric) {
            return false;
        }
        name
    } else {
        name
    };
    segments(name, '.', |b| lower_alphanumeric(b) || b == b'_') && positive_version(version)
}

fn contract_id(id: &str) -> bool {
    let Some((name, version)) = id.split_once('@') else {
        return false;
    };
    let Some((provider, kind)) = name.split_once('/') else {
        return false;
    };
    !provider.is_empty()
        && provider.bytes().all(|b| lower_alphanumeric(b) || b == b'-')
        && !kind.is_empty()
        && kind
            .bytes()
            .all(|b| lower_alphanumeric(b) || matches!(b, b'-' | b'.'))
        && positive_version(version)
}
