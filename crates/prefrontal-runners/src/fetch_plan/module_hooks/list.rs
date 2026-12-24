//! What a module says it does with chats, and how two such lists compare.
//!
//! The list is the `hooks` member of a module's manifest. A person allows a
//! list, not a module: a later manifest is covered by the yes only while each
//! of its entries asks for nothing that the yes doesn't name.

use std::collections::BTreeSet;

use serde_json::{json, Map, Value};

macro_rules! words {
    ($(#[$doc:meta])* $name:ident { $($variant:ident => $word:literal),+ $(,)? }) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum $name { $($variant),+ }

        impl $name {
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $word),+ }
            }

            fn read(word: &str) -> Option<Self> {
                match word { $($word => Some(Self::$variant),)+ _ => None }
            }
        }
    };
}

words!(Hook {
    PreUser => "pre_user",
    PreTool => "pre_tool",
    PostTool => "post_tool",
    PostAssistant => "post_assistant",
});
words!(Phase { Mutate => "mutate", Validate => "validate", Approve => "approve" });
words!(Op {
    Prepend => "prepend",
    Append => "append",
    Replace => "replace",
    ReplaceStructured => "replace_structured",
});
words!(
    /// What the runner does while the module doesn't answer: go on without it,
    /// or wait for it.
    OnUnavailable { Pass => "pass", Refuse => "refuse" }
);

/// One entry of a `hooks` list. `tools` is `None` for every tool.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct HookEntry {
    pub hook: Hook,
    pub phase: Option<Phase>,
    pub ops: BTreeSet<Op>,
    pub tools: Option<BTreeSet<String>>,
    pub on_unavailable: OnUnavailable,
}

impl HookEntry {
    /// Read one entry of a manifest, or one subscription of a declaration:
    /// both use the same words. The error says what can't be read.
    fn read(value: &Value) -> Result<Self, String> {
        let entry = value.as_object().ok_or("an entry isn't an object")?;
        let hook = required(entry, "hook", Hook::read)?;
        let phase = optional(entry, "phase", Phase::read)?;
        match (hook, phase) {
            (Hook::PreTool, None) => return Err("pre_tool needs a phase".into()),
            (Hook::PreTool, Some(_)) | (_, None) => {}
            (_, Some(_)) => return Err(format!("{} has no phase", hook.as_str())),
        }
        let ops = match entry.get("ops") {
            Some(ops) => names(ops, "ops")?
                .iter()
                .map(|op| Op::read(op).ok_or_else(|| format!("ops has the unknown word {op:?}")))
                .collect::<Result<BTreeSet<_>, _>>()?,
            None if hook == Hook::PreTool => BTreeSet::new(),
            None => return Err(format!("{} needs ops", hook.as_str())),
        };
        if hook == Hook::PreTool && !ops.is_empty() {
            return Err("pre_tool has no ops, only its phase".into());
        }
        if hook != Hook::PostTool && ops.contains(&Op::ReplaceStructured) {
            return Err(format!("{} can't replace_structured", hook.as_str()));
        }
        if hook == Hook::PostAssistant && ops.contains(&Op::Replace) {
            // Only the module that keeps the chat's memory may rewrite an answer.
            return Err("post_assistant can't replace".into());
        }
        let tools = match entry.get("tools") {
            Some(_) if !matches!(hook, Hook::PreTool | Hook::PostTool) => {
                return Err(format!("{} has no tools", hook.as_str()));
            }
            Some(tools) => Some(names(tools, "tools")?),
            None => None,
        };
        let on_unavailable = optional(entry, "on_unavailable", OnUnavailable::read)?;
        if hook == Hook::PostAssistant && on_unavailable == Some(OnUnavailable::Refuse) {
            return Err("post_assistant can't refuse".into());
        }
        Ok(Self {
            hook,
            phase,
            ops,
            tools,
            on_unavailable: on_unavailable.unwrap_or(match hook {
                Hook::PostAssistant => OnUnavailable::Pass,
                _ => OnUnavailable::Refuse,
            }),
        })
    }

    /// Whether this entry of a yes covers what `wanted` does, whatever happens
    /// while the module is away.
    pub(in crate::fetch_plan) fn covers_work(&self, wanted: &Self) -> bool {
        self.hook == wanted.hook
            && self.phase == wanted.phase
            && wanted.ops.is_subset(&self.ops)
            && match (&self.tools, &wanted.tools) {
                (None, _) => true,
                (Some(_), None) => false,
                (Some(allowed), Some(wanted)) => wanted.is_subset(allowed),
            }
    }

    fn covers(&self, wanted: &Self) -> bool {
        self.on_unavailable == wanted.on_unavailable && self.covers_work(wanted)
    }

    fn to_value(&self) -> Value {
        let mut value = json!({
            "hook": self.hook.as_str(),
            "ops": self.ops.iter().map(|op| op.as_str()).collect::<Vec<_>>(),
            "on_unavailable": self.on_unavailable.as_str(),
        });
        if let Some(phase) = self.phase {
            value["phase"] = json!(phase.as_str());
        }
        if let Some(tools) = &self.tools {
            value["tools"] = json!(tools);
        }
        value
    }
}

fn required<T>(
    entry: &Map<String, Value>,
    member: &str,
    read: fn(&str) -> Option<T>,
) -> Result<T, String> {
    optional(entry, member, read)?.ok_or_else(|| format!("an entry has no {member}"))
}

fn optional<T>(
    entry: &Map<String, Value>,
    member: &str,
    read: fn(&str) -> Option<T>,
) -> Result<Option<T>, String> {
    let Some(value) = entry.get(member) else {
        return Ok(None);
    };
    let word = value
        .as_str()
        .ok_or_else(|| format!("{member} isn't a word"))?;
    read(word)
        .map(Some)
        .ok_or_else(|| format!("{member} has the unknown word {word:?}"))
}

fn names(value: &Value, member: &str) -> Result<BTreeSet<String>, String> {
    let unread = || format!("{member} isn't a list of words");
    value
        .as_array()
        .ok_or_else(unread)?
        .iter()
        .map(|name| name.as_str().map(str::to_owned).ok_or_else(unread))
        .collect()
}

/// A `hooks` list. Neither the order of its entries nor a repeated entry means
/// anything, so both are gone after reading.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HookList(BTreeSet<HookEntry>);

impl HookList {
    /// Read a list as a manifest writes it or as [`HookList::to_value`] does.
    pub fn read(value: &Value) -> Result<Self, String> {
        value
            .as_array()
            .ok_or("hooks isn't a list")?
            .iter()
            .map(HookEntry::read)
            .collect::<Result<_, _>>()
            .map(Self)
    }

    pub fn to_value(&self) -> Value {
        self.0.iter().map(HookEntry::to_value).collect()
    }

    pub fn entries(&self) -> impl Iterator<Item = &HookEntry> {
        self.0.iter()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Whether each entry asks for no more than one entry of the yes `allowed`.
    pub fn is_inside(&self, allowed: &Self) -> bool {
        self.entries()
            .all(|wanted| allowed.entries().any(|entry| entry.covers(wanted)))
    }

    /// Whether what `wanted` does is covered, whatever happens while the module
    /// is away.
    pub(in crate::fetch_plan) fn covers_work(&self, wanted: &HookEntry) -> bool {
        self.entries().any(|entry| entry.covers_work(wanted))
    }

    /// Whether a hook covered by both lists makes a chat wait for the module.
    /// Used while the module can't say what it declares for this session.
    pub fn waits(&self, allowed: &Self) -> bool {
        self.entries().any(|entry| {
            allowed.entries().any(|yes| {
                (entry.hook, entry.phase) == (yes.hook, yes.phase)
                    && [entry, yes]
                        .iter()
                        .any(|entry| entry.on_unavailable == OnUnavailable::Refuse)
            })
        })
    }

    /// Whether `subscriptions`, what the module declares to a runner, do more
    /// than this list of its manifest says.
    pub(in crate::fetch_plan) fn is_exceeded_by(&self, subscriptions: &[Value]) -> bool {
        subscriptions.iter().any(|subscription| {
            HookEntry::read(subscription).map_or(true, |declared| !self.covers_work(&declared))
        })
    }

    /// What of `subscription`, one the module declares, this yes and the
    /// present `manifest` both cover. The result asks for no more than any of
    /// the three, and refuses when the yes or the declaration does. A list can
    /// cover parts of one subscription with different entries, so there can be
    /// several results; no tool is in two of them.
    pub(in crate::fetch_plan) fn keep(&self, manifest: &Self, subscription: &Value) -> Vec<Value> {
        let Ok(declared) = HookEntry::read(subscription) else {
            return Vec::new();
        };
        let same =
            |entry: &&HookEntry| entry.hook == declared.hook && entry.phase == declared.phase;
        let mut kept: Vec<HookEntry> = Vec::new();
        for yes in self.entries().filter(same) {
            for said in manifest.entries().filter(same) {
                let ops: BTreeSet<_> = declared
                    .ops
                    .iter()
                    .filter(|op| yes.ops.contains(op) && said.ops.contains(op))
                    .copied()
                    .collect();
                if ops.is_empty() && !declared.ops.is_empty() {
                    continue;
                }
                let tools = [&yes.tools, &said.tools]
                    .into_iter()
                    .fold(declared.tools.clone(), |tools, limit| both(tools, limit));
                if tools.as_ref().is_some_and(BTreeSet::is_empty) {
                    continue;
                }
                let refuses = [yes, &declared]
                    .iter()
                    .any(|entry| entry.on_unavailable == OnUnavailable::Refuse);
                kept.push(HookEntry {
                    hook: declared.hook,
                    phase: declared.phase,
                    ops,
                    tools,
                    on_unavailable: if refuses {
                        OnUnavailable::Refuse
                    } else {
                        OnUnavailable::Pass
                    },
                });
            }
        }
        // A runner calls a module once for each subscription that names the
        // tool. The part with the most operations comes first and keeps its
        // tools; a later part gets only the tools that are left.
        kept.sort_by_key(|part| (part.tools.is_some(), std::cmp::Reverse(part.ops.len())));
        let mut parts: Vec<HookEntry> = Vec::new();
        for mut part in kept {
            if parts.iter().any(|earlier| earlier.tools.is_none()) {
                break;
            }
            if let Some(tools) = &mut part.tools {
                for earlier in parts.iter().filter_map(|earlier| earlier.tools.as_ref()) {
                    tools.retain(|tool| !earlier.contains(tool));
                }
                if tools.is_empty() {
                    continue;
                }
            }
            parts.push(part);
        }
        parts
            .into_iter()
            .map(|part| {
                // Everything else that the module declared stays, such as its
                // time budget.
                let mut planned = subscription.clone();
                let ops = part.ops.iter().map(|op| op.as_str());
                planned["ops"] = ops.collect();
                planned["on_unavailable"] = json!(part.on_unavailable.as_str());
                if let Some(tools) = part.tools {
                    planned["tools"] = json!(tools);
                }
                planned
            })
            .collect()
    }
}

/// The tools in both; `None` is every tool.
fn both(
    left: Option<BTreeSet<String>>,
    right: &Option<BTreeSet<String>>,
) -> Option<BTreeSet<String>> {
    match (left, right) {
        (left, None) => left,
        (None, Some(right)) => Some(right.clone()),
        (Some(left), Some(right)) => Some(left.intersection(right).cloned().collect()),
    }
}

#[cfg(test)]
#[path = "list_tests.rs"]
mod tests;
