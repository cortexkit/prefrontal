use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

pub fn sender_templates(plan: &Value) -> BTreeMap<&str, &Value> {
    plan["senders"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|sender| {
            let templates = sender.get("templates")?;
            (templates.is_string() || templates.as_array().is_some_and(|items| !items.is_empty()))
                .then_some((sender["module"].as_str()?, templates))
        })
        .collect()
}

pub fn plan_tools(plan: &Value) -> BTreeSet<(String, String)> {
    plan["composition"]["providers"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|provider| {
            let id = provider["provider"].as_str().unwrap_or_default().to_owned();
            provider["tools"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(move |tool| Some((id.clone(), tool["name"].as_str()?.to_owned())))
        })
        .collect()
}

pub struct PlanToolChanges {
    before: BTreeMap<String, String>,
    after: BTreeMap<String, String>,
}

impl PlanToolChanges {
    pub fn new(applied: &Value, pending: &Value) -> Self {
        let owners = |plan| {
            plan_tools(plan)
                .into_iter()
                .map(|(module, name)| (name, module))
                .collect()
        };
        Self {
            before: owners(applied),
            after: owners(pending),
        }
    }

    pub fn added(&self) -> impl Iterator<Item = (&String, &String)> {
        self.after
            .iter()
            .filter(|(name, _)| !self.before.contains_key(*name))
    }

    pub fn removed(&self) -> impl Iterator<Item = (&String, &String)> {
        self.before
            .iter()
            .filter(|(name, _)| !self.after.contains_key(*name))
    }

    pub fn names_changed(&self) -> bool {
        self.before.keys().ne(self.after.keys())
    }
}

pub fn changed_tool_definitions<'a, T: PartialEq>(
    before: &'a BTreeMap<String, T>,
    after: &'a BTreeMap<String, T>,
) -> impl Iterator<Item = (&'a String, &'a T, &'a T)> {
    after.iter().filter_map(|(name, new)| {
        let old = before.get(name)?;
        (old != new).then_some((name, old, new))
    })
}

pub fn system_text_changes<'a>(
    applied: &'a Value,
    pending: &'a Value,
) -> impl Iterator<Item = (Option<&'a Value>, Option<&'a Value>)> {
    let before = applied.as_array().map(Vec::as_slice).unwrap_or_default();
    let after = pending.as_array().map(Vec::as_slice);
    after
        .into_iter()
        .flatten()
        .filter_map(move |entry| {
            let old = before
                .iter()
                .find(|old| old["item"]["provider"] == entry["item"]["provider"]);
            (!old.is_some_and(|old| old["sha256"] == entry["sha256"])).then_some((old, Some(entry)))
        })
        .chain(before.iter().filter_map(move |old| {
            // An unavailable pending snapshot provides no evidence of removal.
            (!after?
                .iter()
                .any(|new| new["item"]["provider"] == old["item"]["provider"]))
            .then_some((Some(old), None))
        }))
}

/// With model changes excluded, notice wording, tools and system text are
/// visible to the model. Changes to other plan details are internal only.
pub fn internal_only<E>(
    notice_templates_changed: bool,
    tool_names_changed: impl FnOnce() -> bool,
    definitions_changed: impl FnOnce() -> Result<bool, E>,
    text_changed: impl FnOnce() -> Result<bool, E>,
) -> Result<bool, E> {
    Ok(!(notice_templates_changed
        || tool_names_changed()
        || definitions_changed()?
        || text_changed()?))
}
