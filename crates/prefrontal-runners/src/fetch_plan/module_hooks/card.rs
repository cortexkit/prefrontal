//! What a person reads about a module's hooks: the card in Approvals and the
//! line on the Permissions page.

use std::collections::BTreeSet;

use prefrontal_core::causes::phrases::{self as p, Names, Text, Thing};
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

fn work_sentence(
    entry: &HookEntry,
) -> (
    &'static str,
    fn() -> Text,
    Option<(&'static str, &'static str)>,
) {
    let any = |ops: &[Op]| ops.iter().any(|op| entry.ops.contains(op));
    match (entry.hook, entry.phase) {
        (Hook::PreUser, _) if any(&[Op::Replace]) => (
            "Can read your messages and change them before the model sees them",
            p::hook_message_change,
            None,
        ),
        (Hook::PreUser, _) if any(&[Op::Prepend, Op::Append]) => (
            "Can read your messages and add text to them",
            p::hook_message_add,
            None,
        ),
        (Hook::PreUser, _) => ("Can read your messages", p::hook_message_read, None),
        (Hook::PreTool, Some(Phase::Validate)) => (
            "Can stop a tool call before it runs",
            p::hook_call_stop,
            Some(("call_stop", "Tool calls that it can stop")),
        ),
        (Hook::PreTool, Some(Phase::Approve)) => (
            "Can ask you before a tool call runs",
            p::hook_call_ask,
            Some(("call_ask", "Tool calls that it can ask you about")),
        ),
        (Hook::PreTool, _) => (
            "Can change a tool call before it runs",
            p::hook_call_change,
            Some(("call_change", "Tool calls that it can change")),
        ),
        (Hook::PostTool, _) if any(&[Op::Replace, Op::ReplaceStructured]) => (
            "Can read what tools return and change it before the model or a program sees it",
            p::hook_result_change,
            Some((
                "result_change",
                "Tools whose results it can read and change",
            )),
        ),
        (Hook::PostTool, _) if any(&[Op::Prepend, Op::Append]) => (
            "Can read what tools return and add text to it",
            p::hook_result_add,
            Some((
                "result_add",
                "Tools whose results it can read and add text to",
            )),
        ),
        (Hook::PostTool, _) => (
            "Can read what tools return",
            p::hook_result_read,
            Some(("result_read", "Tools whose results it can read")),
        ),
        (Hook::PostAssistant, _) if any(&[Op::Prepend, Op::Append]) => (
            "Can read the model's answers and add text to them",
            p::hook_answer_add,
            None,
        ),
        (Hook::PostAssistant, _) => ("Can read the model's answers", p::hook_answer_read, None),
    }
}

fn tools_suffix(tools: &BTreeSet<String>) -> String {
    if tools.is_empty() || tools.len() > TOOLS_NAMED {
        return format!(" (only {} tools)", tools.len());
    }
    format!(
        " (only {})",
        names_english(&tools.iter().map(String::as_str).collect::<Vec<_>>())
    )
}

fn names_english(names: &[&str]) -> String {
    match names {
        [] => String::new(),
        [name] => (*name).to_owned(),
        [first @ .., last] => format!("{} and {last}", first.join(", ")),
    }
}

fn work_line(entry: &HookEntry) -> String {
    let tools = entry.tools.as_ref().map(tools_suffix).unwrap_or_default();
    format!("{}{tools}", work_sentence(entry).0)
}

fn wait_line(hook: Hook) -> Option<(&'static str, fn() -> Text)> {
    match hook {
        Hook::PreUser => Some((
            "If it isn't running, your messages can't be sent.",
            p::hook_waits_messages,
        )),
        Hook::PreTool => Some((
            "If it isn't running, these tool calls don't run.",
            p::hook_waits_calls,
        )),
        Hook::PostTool => Some((
            "If it isn't running, the model doesn't get what these tools return.",
            p::hook_waits_results,
        )),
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

/// What the module may do, as one text for the Permissions page. Without words when
/// a tool's name would have to be shortened for them.
pub fn allowed_label(hooks: &HookList) -> (String, Option<Text>) {
    let mut works = Vec::new();
    for entry in hooks.entries() {
        let Some(work) = work_parts(entry) else {
            let mut lines = Vec::new();
            for entry in hooks.entries() {
                push_once(&mut lines, work_line(entry));
            }
            return (lines.join(". ") + ".", None);
        };
        if !works.contains(&work) {
            works.push(work);
        }
    }
    Part::join("sentences", " ", works.into_iter().flatten().collect()).with_words()
}

/// What changes when the person takes this yes back, or `None` when it covered
/// only reading and what is done with the model's answers.
pub fn removal_note(hooks: &HookList) -> Option<(String, Option<Text>)> {
    let changes = hooks
        .entries()
        .any(|entry| matches!(entry.hook, Hook::PreUser | Hook::PostTool) && !entry.ops.is_empty());
    let checks = hooks.entries().any(|entry| entry.hook == Hook::PreTool);
    let note = match (checks, changes) {
        (true, true) => Part::new("From now on, your Fonsos’ tool calls run without its check, and they see your messages and tool results without its changes.", p::hook_removed_both()),
        (false, true) => Part::new("From now on, your Fonsos see your messages and tool results without its changes.", p::hook_removed_changes()),
        (true, false) => Part::new("From now on, your Fonsos’ tool calls run without its check.", p::hook_removed_checks()),
        (false, false) => return None,
    };
    Some(note.with_words())
}

pub fn denied_label(module: &str) -> (String, Option<Text>) {
    let module = Thing::new(module, module);
    Part::new(
        format!("{} isn’t allowed to work in your chats.", module.name()),
        p::module_denied(&module),
    )
    .with_words()
}

/// The label of a no to more, while the last yes still stands.
pub fn denied_more_label(module: &str) -> (String, Option<Text>) {
    let module = Thing::new(module, module);
    Part::new(
        format!(
            "{} isn’t allowed to do more in your chats than you allowed before.",
            module.name()
        ),
        p::module_denied_more(&module),
    )
    .with_words()
}

#[derive(PartialEq)]
struct Part(String, Text);

impl Part {
    fn new(english: impl Into<String>, words: Text) -> Self {
        Self(english.into(), words)
    }

    fn join(join: &str, separator: &str, parts: Vec<Self>) -> Self {
        let (english, words): (Vec<_>, Vec<_>) = parts.into_iter().map(|Self(a, b)| (a, b)).unzip();
        Self(english.join(separator), Text::joined(join, words))
    }

    /// Its words only when an app can take them.
    fn with_words(self) -> (String, Option<Text>) {
        let Self(english, words) = self;
        let words = words.check().is_ok().then_some(words);
        (english, words)
    }

    fn line(new: bool, parts: impl IntoIterator<Item = Self>) -> Self {
        let prefix = new.then(|| Self::new("New:", p::hook_new()));
        Self::join("sentences", " ", prefix.into_iter().chain(parts).collect())
    }
}

/// What the module may do with one hook, and for which tools. `None` when a tool's
/// name would have to be shortened, which could hide what is allowed.
fn work_parts(entry: &HookEntry) -> Option<Vec<Part>> {
    let (sentence, phrase, _) = work_sentence(entry);
    let mut parts = vec![Part::new(
        format!("{}.", sentence.replace('\'', "’")),
        phrase(),
    )];
    if let Some(tools) = &entry.tools {
        if tools.is_empty() || tools.len() > TOOLS_NAMED {
            let count = tools.len() as u64;
            parts.push(Part::new(
                format!("Only for {} tools.", p::forms::count(count)),
                p::hook_only_count(count),
            ));
        } else {
            let names = Names::new(tools, tools.len());
            if !names.names.iter().eq(tools) {
                return None;
            }
            parts.push(Part::new(
                format!("Only for {}.", p::forms::names(&names)),
                p::hook_only_tools(&names),
            ));
        }
    }
    Some(parts)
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
            "This permission is for all your Fonsos on {} and for the work they hand out, until you revoke it on the Permissions page.",
            self.computer
        ));
        for hook in [Hook::PreUser, Hook::PreTool, Hook::PostTool] {
            if !waits_for(self.hooks, hook) {
                continue;
            }
            if let Some((line, _)) = wait_line(hook) {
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

    /// Returns no translated filing when the whole card cannot be represented.
    /// The English-only filing stays available for older Approvals providers.
    pub fn filing_with_words(&self, computer_id: &str) -> Option<Value> {
        let module = Thing::new(self.module, self.module);
        let on = Thing::new(computer_id, self.computer);
        // Never allow a shortened name to hide information about the permission.
        if module.name() != self.module || on.name() != self.computer {
            return None;
        }
        let (module_name, computer) = (module.name(), on.name());
        let (title, no_answer) = if self.allowed.is_some() {
            (
                Part::new(
                    format!("Allow “{module_name}” to do more in your chats on {computer}?"),
                    p::allow_module_more(&module, &on),
                ),
                Part::new(
                    format!("Until you answer, {module_name} does only what you allowed before."),
                    p::module_as_before_until_answer(&module),
                ),
            )
        } else {
            (
                Part::new(
                    format!("Allow “{module_name}” in your chats on {computer}?"),
                    p::allow_module(&module, &on),
                ),
                Part::new(
                    format!("Until you answer, {module_name} isn’t used in any chat."),
                    p::module_unused_until_answer(&module),
                ),
            )
        };
        let mut lines = Vec::new();
        let mut facts = vec![(
            Part::new("Module", p::module()),
            Part::new(module_name, Text::AsWritten),
        )];
        if let Some(program) = self.program {
            facts.push((
                Part::new("Program", p::program()),
                Part::new(program, Text::AsWritten),
            ));
        }
        for entry in self.hooks.entries() {
            if let Some(tools) = entry.tools.as_ref().filter(|t| t.len() > TOOLS_NAMED) {
                let (kind, label) = work_sentence(entry).2?;
                let names: Vec<_> = tools.iter().map(String::as_str).collect();
                let fact = (
                    Part::new(label, p::hook_tools(kind)),
                    Part::new(names.join(", "), Text::AsWritten),
                );
                if !facts.contains(&fact) {
                    facts.push(fact);
                }
            }
            let parts = work_parts(entry)?;
            let new = self.allowed.is_some_and(|yes| !yes.covers_work(entry));
            let line = Part::line(new, parts);
            if !lines.contains(&line) {
                lines.push(line);
            }
        }
        lines.push(Part::new(format!("This permission is for all your Fonsos on {computer} and for the work they hand out, until you revoke it on the Permissions page."), p::hook_until_removed(&on)));
        for hook in [Hook::PreUser, Hook::PreTool, Hook::PostTool] {
            if waits_for(self.hooks, hook) {
                if let Some((line, phrase)) = wait_line(hook) {
                    let new = self.allowed.is_some_and(|yes| !waits_for(yes, hook));
                    lines.push(Part::line(
                        new,
                        [Part::new(line.replace('\'', "’"), phrase())],
                    ));
                }
            }
        }
        let prompt = Part::join("lines", "\n", lines);
        let allow = Part::new("Allow", p::allow());
        let deny = Part::new("Don’t allow", p::do_not_allow());
        for part in [&title, &prompt, &no_answer, &allow, &deny]
            .into_iter()
            .chain(facts.iter().flat_map(|(label, value)| [label, value]))
        {
            part.1.check().ok()?;
        }
        let words = json!({
            "title": title.1,
            "prompt": prompt.1,
            "no_answer": no_answer.1,
            "target": {"label": Text::AsWritten},
            "facts": facts.iter().map(|(label, value)| json!({"label": label.1, "value": value.1})).collect::<Vec<_>>(),
            "options": {(ALLOW): {"label": allow.1}, (DENY): {"label": deny.1}},
        });
        if serde_json::to_vec(&words).ok()?.len() > 262_144 {
            return None;
        }
        let mut filing = self.filing();
        filing["title"] = json!(title.0);
        filing["prompt"] = json!(prompt.0);
        filing["no_answer"] = json!(no_answer.0);
        filing["options"][0]["label"] = json!(allow.0);
        filing["options"][1]["label"] = json!(deny.0);
        filing["facts"] = json!(facts
            .into_iter()
            .map(|(label, value)| json!({"label": label.0, "value": value.0}))
            .collect::<Vec<_>>());
        filing["words"] = words;
        Some(filing)
    }
}

#[cfg(test)]
#[path = "card_tests.rs"]
mod tests;
