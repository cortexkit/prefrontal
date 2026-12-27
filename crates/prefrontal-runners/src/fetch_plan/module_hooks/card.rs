//! What a person reads about a module's hooks: the card in Approvals and the
//! line on the Permissions page.

use std::collections::BTreeSet;

use serde_json::{json, Value};

use super::list::{Hook, HookEntry, HookList, OnUnavailable, Op, Phase};

/// The choice that allows the module.
pub const ALLOW: &str = "allow";
pub const DENY: &str = "deny";

/// More tools than this are counted in the sentence and named in the details.
const TOOLS_NAMED: usize = 5;

/// What one card asks for.
pub struct Asked<'a> {
    pub module: &'a str,
    pub computer: &'a str,
    /// Where the module's program is. The service tells it, not the module.
    pub program: Option<&'a str>,
    pub hooks: &'a HookList,
    /// The list of the last yes, when the module already has one.
    pub allowed: Option<&'a HookList>,
}

fn work_sentence(entry: &HookEntry) -> &'static str {
    let any = |ops: &[Op]| ops.iter().any(|op| entry.ops.contains(op));
    match (entry.hook, entry.phase) {
        (Hook::PreUser, _) if any(&[Op::Replace]) => {
            "Can read your messages and change them before the model sees them"
        }
        (Hook::PreUser, _) if any(&[Op::Prepend, Op::Append]) => {
            "Can read your messages and add text to them"
        }
        (Hook::PreUser, _) => "Can read your messages",
        (Hook::PreTool, Some(Phase::Validate)) => "Can stop a tool call before it runs",
        (Hook::PreTool, Some(Phase::Approve)) => "Can ask you before a tool call runs",
        (Hook::PreTool, _) => "Can change a tool call before it runs",
        (Hook::PostTool, _) if any(&[Op::Replace, Op::ReplaceStructured]) => {
            "Can see what tools return and change it before the model or a program sees it"
        }
        (Hook::PostTool, _) if any(&[Op::Prepend, Op::Append]) => {
            "Can see what tools return and add text to it"
        }
        (Hook::PostTool, _) => "Can see what tools return",
        (Hook::PostAssistant, _) if any(&[Op::Prepend, Op::Append]) => {
            "Can read the model's answers and add text to them"
        }
        (Hook::PostAssistant, _) => "Can read the model's answers",
    }
}

fn tools_suffix(tools: &BTreeSet<String>) -> String {
    if tools.len() > TOOLS_NAMED {
        return format!(" (only {} tools)", tools.len());
    }
    let names: Vec<_> = tools.iter().map(String::as_str).collect();
    let named = match names.as_slice() {
        [] => return " (only 0 tools)".into(),
        [name] => (*name).to_owned(),
        [first @ .., last] => format!("{} and {last}", first.join(", ")),
    };
    format!(" (only {named})")
}

fn work_line(entry: &HookEntry) -> String {
    let tools = entry.tools.as_ref().map(tools_suffix).unwrap_or_default();
    format!("{}{tools}", work_sentence(entry))
}

fn wait_line(hook: Hook) -> Option<&'static str> {
    match hook {
        Hook::PreUser => Some("If it isn't running, your messages can't be sent."),
        Hook::PreTool => Some("If it isn't running, these tool calls don't run."),
        Hook::PostTool => {
            Some("If it isn't running, the model doesn't get what these tools return.")
        }
        Hook::PostAssistant => None,
    }
}

fn waits_for(hooks: &HookList, hook: Hook) -> bool {
    hooks
        .entries()
        .any(|entry| entry.hook == hook && entry.on_unavailable == OnUnavailable::Refuse)
}

fn push_once(lines: &mut Vec<String>, line: String) {
    if !lines.contains(&line) {
        lines.push(line);
    }
}

/// What the module may do, as one text for the Permissions page.
pub fn allowed_label(hooks: &HookList) -> String {
    let mut lines = Vec::new();
    for entry in hooks.entries() {
        push_once(&mut lines, work_line(entry));
    }
    lines.join(". ") + "."
}

/// What changes when the person takes this yes back, or `None` when it covered
/// only reading and what is done with the model's answers.
pub fn removal_note(hooks: &HookList) -> Option<&'static str> {
    let changes = hooks
        .entries()
        .any(|entry| matches!(entry.hook, Hook::PreUser | Hook::PostTool) && !entry.ops.is_empty());
    let checks = hooks.entries().any(|entry| entry.hook == Hook::PreTool);
    match (checks, changes) {
        (true, true) => Some("From now on, your Fonsos' tool calls run without its check, and they see your messages and results without it."),
        (false, true) => Some("From now on, your Fonsos see your messages and results without it."),
        (true, false) => Some("From now on, your Fonsos' tool calls run without its check."),
        (false, false) => None,
    }
}

pub fn denied_label(module: &str) -> String {
    format!("{module} may not work in your chats")
}

/// The label of a no to more, while the last yes still stands.
pub fn denied_more_label(module: &str) -> String {
    format!("{module} may not do more in your chats than you allowed before")
}

impl Asked<'_> {
    pub fn title(&self) -> String {
        let (module, computer) = (self.module, self.computer);
        match self.allowed {
            None => format!("Allow \"{module}\" in your chats on {computer}?"),
            Some(_) => format!("Allow \"{module}\" to do more in your chats on {computer}?"),
        }
    }

    /// Everything that a yes allows, one sentence in a line. On a card for
    /// more, the lines that the last yes doesn't cover begin with "New:".
    pub fn lines(&self) -> Vec<String> {
        let marked = |line: &str, new: bool| match new {
            true => format!("New: {line}"),
            false => line.to_owned(),
        };
        let mut lines = Vec::new();
        for entry in self.hooks.entries() {
            let new = self.allowed.is_some_and(|yes| !yes.covers_work(entry));
            push_once(&mut lines, marked(&work_line(entry), new));
        }
        lines.push(format!(
            "It counts for all your Fonsos on {} and for the work they hand out, until you remove it on the Permissions page.",
            self.computer
        ));
        for hook in [Hook::PreUser, Hook::PreTool, Hook::PostTool] {
            if !waits_for(self.hooks, hook) {
                continue;
            }
            if let Some(line) = wait_line(hook) {
                let new = self.allowed.is_some_and(|yes| !waits_for(yes, hook));
                lines.push(marked(line, new));
            }
        }
        lines
    }

    /// What holds while the card is open.
    fn no_answer(&self) -> String {
        let module = self.module;
        match self.allowed {
            None => format!("Until you answer, {module} isn't used in any chat."),
            Some(_) => {
                format!("Until you answer, {module} does only what you allowed before.")
            }
        }
    }

    fn facts(&self) -> Vec<Value> {
        let mut facts = vec![json!({"label": "Module", "value": self.module})];
        if let Some(program) = self.program {
            facts.push(json!({"label": "Program", "value": program}));
        }
        for entry in self.hooks.entries() {
            if let Some(tools) = entry.tools.as_ref().filter(|t| t.len() > TOOLS_NAMED) {
                let names: Vec<_> = tools.iter().map(String::as_str).collect();
                let fact = json!({"label": work_line(entry), "value": names.join(", ")});
                if !facts.contains(&fact) {
                    facts.push(fact);
                }
            }
        }
        facts
    }

    /// The filing for Approvals. One `dedup_key` for each module: a filing with
    /// other content takes the open card away, and the same content finds it.
    pub fn filing(&self) -> Value {
        let (module, hooks) = (self.module, self.hooks.to_value());
        json!({
            "kind": "consent",
            "title": self.title(),
            "prompt": self.lines().join("\n"),
            "target": {"kind": "module", "label": module},
            "facts": self.facts(),
            "options": [
                {"id": ALLOW, "label": "Allow", "effect": "grant"},
                {"id": DENY, "label": "Don't allow", "effect": "decline"},
            ],
            "default": DENY,
            "urgency": "normal",
            "on_expiry": "deny",
            "late_execution": "execute",
            "material_damage": true,
            "require_presence": true,
            "no_answer": self.no_answer(),
            "scope": {"operation": "module_hooks.allow", "module_id": module, "hooks": hooks},
            "dedup_key": format!("module-hooks:{module}"),
        })
    }
}

#[cfg(test)]
#[path = "card_tests.rs"]
mod tests;
