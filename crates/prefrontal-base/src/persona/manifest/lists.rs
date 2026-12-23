use super::{
    expect_map, failure_class, find, is_valid_canonical_id, is_valid_persona_id,
    reject_unknown_keys, string_for_class, CapabilityDelivery, ManifestFailure, Node,
    PersonaCapability, PersonaNeed, PersonaSkill, SkillDelivery,
};
use std::collections::BTreeSet;

pub(super) fn list_failure(class: &'static str) -> ManifestFailure {
    let message = match class {
        failure_class::PERSONA_LIST_CAPABILITY_INVALID => {
            "A capability entry needs a capability tag, such as `code.read/v1`."
        }
        failure_class::PERSONA_LIST_NEED_INVALID => {
            "`need` must be `mandatory`, `recommended` or `optional`."
        }
        failure_class::PERSONA_LIST_DELIVERY_INVALID => {
            "`delivery` must be `direct`, `pinned` or `search` for a capability, and `pinned` or `search` for a skill."
        }
        failure_class::PERSONA_LIST_MANDATORY_DELIVERY => {
            "A mandatory capability is always `direct`, and a mandatory skill is always `pinned`."
        }
        failure_class::PERSONA_LIST_DUPLICATE => "An item is listed twice in one list.",
        failure_class::PERSONA_LIST_MANDATORY_DOWNGRADE => {
            "A layer can't lower an item that a layer below it made mandatory."
        }
        _ => "A capabilities, flows or skills entry is malformed.",
    };
    ManifestFailure::new(class, message)
}

fn field<'a>(
    entries: &'a [(String, Node)],
    key: &str,
    class: &'static str,
) -> Result<&'a Node, ManifestFailure> {
    find(entries, key).ok_or_else(|| list_failure(class))
}

fn list<'a>(node: &'a Node, class: &'static str) -> Result<&'a [Node], ManifestFailure> {
    match node {
        Node::List(items) => Ok(items),
        _ => Err(list_failure(class)),
    }
}

pub(super) fn parse_need(node: &Node) -> Result<PersonaNeed, ManifestFailure> {
    let class = failure_class::PERSONA_LIST_NEED_INVALID;
    match string_for_class(node, "need", class)
        .map_err(|_| list_failure(class))?
        .as_str()
    {
        "mandatory" => Ok(PersonaNeed::Mandatory),
        "recommended" => Ok(PersonaNeed::Recommended),
        "optional" => Ok(PersonaNeed::Optional),
        _ => Err(list_failure(class)),
    }
}

fn need(entries: &[(String, Node)]) -> Result<PersonaNeed, ManifestFailure> {
    parse_need(field(
        entries,
        "need",
        failure_class::PERSONA_LIST_NEED_INVALID,
    )?)
}

fn delivery(entries: &[(String, Node)]) -> Result<Option<String>, ManifestFailure> {
    let class = failure_class::PERSONA_LIST_DELIVERY_INVALID;
    find(entries, "delivery")
        .map(|node| string_for_class(node, "delivery", class).map_err(|_| list_failure(class)))
        .transpose()
}

fn is_capability_tag(tag: &str) -> bool {
    let Some((name, version)) = tag.split_once("/v") else {
        return false;
    };
    let valid_name = match name.split_once(':') {
        Some((namespace, name)) => is_valid_canonical_id(namespace) && is_valid_canonical_id(name),
        None => is_valid_canonical_id(name),
    };
    valid_name
        && version.starts_with(|digit: char| ('1'..='9').contains(&digit))
        && version.bytes().all(|byte| byte.is_ascii_digit())
}

pub(super) fn parse_capabilities(
    node: &Node,
) -> Result<Vec<PersonaCapability<Option<CapabilityDelivery>>>, ManifestFailure> {
    let class = failure_class::PERSONA_LIST_CAPABILITY_INVALID;
    let mut capabilities = Vec::new();
    let mut seen = BTreeSet::new();
    if let Node::Map(entries) = node {
        reject_unknown_keys(entries, &["required", "optional"], "capabilities")?;
        for (key, need) in [
            ("required", PersonaNeed::Mandatory),
            ("optional", PersonaNeed::Optional),
        ] {
            if let Some(node) = find(entries, key) {
                for item in list(node, class)? {
                    // Legacy capability strings need not use the current tag grammar.
                    let capability = string_for_class(item, key, class)?;
                    if capability.is_empty() || capability.contains(char::is_whitespace) {
                        return Err(list_failure(class));
                    }
                    unique(&mut seen, &capability)?;
                    capabilities.push(PersonaCapability {
                        capability,
                        need,
                        default_delivery: Some(CapabilityDelivery::Direct),
                    });
                }
            }
        }
        return Ok(capabilities);
    }
    for item in list(node, class)? {
        let entries = expect_map(item, "capabilities entry", class)?;
        reject_unknown_keys(
            entries,
            &["capability", "need", "delivery"],
            "capabilities entry",
        )?;
        let capability =
            string_for_class(field(entries, "capability", class)?, "capability", class)?;
        if !is_capability_tag(&capability) {
            return Err(list_failure(class));
        }
        unique(&mut seen, &capability)?;
        let need = need(entries)?;
        let default_delivery = match delivery(entries)?.as_deref() {
            None => None,
            Some("direct") => Some(CapabilityDelivery::Direct),
            Some("pinned") => Some(CapabilityDelivery::Pinned),
            Some("search") => Some(CapabilityDelivery::Search),
            Some(_) => return Err(list_failure(failure_class::PERSONA_LIST_DELIVERY_INVALID)),
        };
        if need == PersonaNeed::Mandatory
            && default_delivery.is_some_and(|delivery| delivery != CapabilityDelivery::Direct)
        {
            return Err(list_failure(failure_class::PERSONA_LIST_MANDATORY_DELIVERY));
        }
        capabilities.push(PersonaCapability {
            capability,
            need,
            default_delivery,
        });
    }
    Ok(capabilities)
}

pub(super) fn parse_skill(
    node: &Node,
) -> Result<PersonaSkill<Option<SkillDelivery>>, ManifestFailure> {
    let class = failure_class::INVALID_SKILLS;
    let entries = expect_map(node, "skills entry", class)?;
    reject_unknown_keys(entries, &["skill", "need", "delivery"], "skills entry")?;
    let skill = string_for_class(field(entries, "skill", class)?, "skill", class)?;
    if !(is_valid_persona_id(&skill) || crate::catalog_skill::mapped_id(&skill).is_ok()) {
        return Err(list_failure(class));
    }
    let need = need(entries)?;
    let default_delivery = match delivery(entries)?.as_deref() {
        None => None,
        Some("pinned") => Some(SkillDelivery::Pinned),
        Some("search") => Some(SkillDelivery::Search),
        Some(_) => return Err(list_failure(failure_class::PERSONA_LIST_DELIVERY_INVALID)),
    };
    if need == PersonaNeed::Mandatory && default_delivery == Some(SkillDelivery::Search) {
        return Err(list_failure(failure_class::PERSONA_LIST_MANDATORY_DELIVERY));
    }
    Ok(PersonaSkill {
        skill,
        need,
        default_delivery,
    })
}

fn unique(seen: &mut BTreeSet<String>, id: &str) -> Result<(), ManifestFailure> {
    if seen.insert(id.to_owned()) {
        Ok(())
    } else {
        Err(list_failure(failure_class::PERSONA_LIST_DUPLICATE))
    }
}

pub(crate) fn merge_need(
    prior: Option<PersonaNeed>,
    next: PersonaNeed,
) -> Result<PersonaNeed, ManifestFailure> {
    if prior == Some(PersonaNeed::Mandatory) && next != PersonaNeed::Mandatory {
        return Err(list_failure(
            failure_class::PERSONA_LIST_MANDATORY_DOWNGRADE,
        ));
    }
    Ok(prior.map_or(next, |prior| prior.max(next)))
}
