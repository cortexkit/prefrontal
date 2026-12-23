use serde::Serialize;

use crate::persona::manifest::{is_option_id, is_valid_persona_id};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TemplateKind {
    Head,
    WorkspaceHead,
    Hire,
    WorkerV2,
    CatalogWorker,
    QuickSession,
}

use TemplateKind::*;

const GENERAL: &[TemplateKind] = &[Head, WorkspaceHead, Hire, WorkerV2, QuickSession];
const ALL: &[TemplateKind] = &[
    Head,
    WorkspaceHead,
    Hire,
    WorkerV2,
    CatalogWorker,
    QuickSession,
];
const WORKERS: &[TemplateKind] = &[WorkerV2, CatalogWorker];

#[derive(Debug, Clone, Copy, Serialize)]
pub struct VocabularyEntry {
    pub pattern: &'static str,
    #[serde(rename = "type")]
    pub value_type: &'static str,
    pub nullable: bool,
    pub can_be_undefined: bool,
    pub kinds: &'static [TemplateKind],
    #[serde(skip_serializing_if = "Option::is_none")]
    pub availability: Option<&'static str>,
    /// Human label the apps show for this template input.
    pub title: &'static str,
    /// Id of the `CATEGORIES` row the apps group this input under.
    pub category: &'static str,
}

/// A heading the apps use to group template inputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct VocabularyCategory {
    pub id: &'static str,
    pub title: &'static str,
    pub summary: &'static str,
}

#[derive(Debug, Serialize)]
pub struct Vocabulary {
    pub entries: Vec<VocabularyEntry>,
    /// Categories in display order, limited to those with at least one entry
    /// for the template kind being served.
    pub categories: Vec<VocabularyCategory>,
    pub key_rules: KeyRules,
    pub undefined_rule: &'static str,
}

#[derive(Debug, Serialize)]
pub struct KeyRules {
    pub persona_id: &'static str,
    pub option_id: &'static str,
    pub bracket_syntax: &'static str,
}

macro_rules! entry {
    (@availability $availability:literal) => { Some($availability) };
    (@availability) => { None };
    ($category:ident, $title:literal; $path:expr, $ty:literal, $kinds:expr, $nullable:expr, $undefined:expr $(, $availability:literal)?) => {
        VocabularyEntry { pattern: $path, value_type: $ty, nullable: $nullable,
            can_be_undefined: $undefined, kinds: $kinds,
            availability: entry!(@availability $($availability)?),
            title: $title, category: stringify!($category), }
    };
}

pub(super) const MODULE_LIMIT_PATH: &str = "limits.sidekick_readers";

macro_rules! category {
    ($id:literal, $title:literal, $summary:literal) => {
        VocabularyCategory {
            id: $id,
            title: $title,
            summary: $summary,
        }
    };
}

/// Every category in the order the apps show them.
static CATEGORIES: &[VocabularyCategory] = &[
    category!(
        "agent",
        "This Fonso",
        "Who the Fonso is: its name, role, project and who it works with."
    ),
    category!(
        "user",
        "User profile",
        "What the person set about themselves in their profile."
    ),
    category!("model", "Model", "The model this chat runs on."),
    category!(
        "harness",
        "Harness",
        "The program that runs the chat, and the features it supports."
    ),
    category!(
        "tools",
        "Tools and capabilities",
        "Which tools, MCP servers, modules and capabilities this Fonso has."
    ),
    category!(
        "options",
        "Persona options",
        "The choices the person made for this persona's options."
    ),
    category!(
        "project",
        "Project and computer",
        "The project folder, and the computer the chat runs on."
    ),
    category!(
        "threads_limits",
        "Threads and limits",
        "Whether threads are on, and how many sidekick readers may run at once."
    ),
    category!(
        "settings",
        "Settings",
        "Agent Coordination settings that shape what the Fonso is told."
    ),
    category!(
        "worker",
        "Worker templates",
        "Values only worker templates get: the task's demand, its contract and its lane."
    ),
    category!(
        "helpers",
        "Template helpers",
        "Functions you can call inside a template."
    ),
];

// Each entry starts with its category id and the title the apps show, then
// its pattern, value type, kinds, nullable, can-be-undefined and an optional
// availability note.
static ENTRIES: &[VocabularyEntry] = &[
    entry!(helpers, "Number range"; "range", "function", ALL, false, false),
    entry!(helpers, "Make a map"; "dict", "function", ALL, false, false),
    entry!(threads_limits, "Threads on"; "threads", "boolean", GENERAL, false, false),
    entry!(project, "Project"; "project", "map", GENERAL, false, false),
    entry!(project, "Project folder"; "project.root", "string", GENERAL, false, true),
    entry!(options, "Persona options"; "options", "map", GENERAL, false, false),
    entry!(options, "Option value"; "options.<option_id>", "string", GENERAL, false, true),
    entry!(agent, "Fonso"; "agent", "map", ALL, false, false),
    entry!(agent, "Fonso name"; "agent.name", "string", ALL, true, false),
    entry!(agent, "Fonso ID"; "agent.agent_id", "string", ALL, true, false),
    entry!(agent, "Project ID"; "agent.project", "string", ALL, true, false),
    entry!(agent, "Workspace ID"; "agent.workspace", "string", ALL, true, false),
    entry!(agent, "Role"; "agent.role", "string", ALL, false, false),
    entry!(agent, "Purpose"; "agent.purpose", "string", GENERAL, false, true),
    entry!(agent, "Supervisor's name"; "agent.supervisor_name", "string", GENERAL, false, true),
    entry!(agent, "Workspace name"; "agent.workspace_name", "string", GENERAL, false, true),
    entry!(agent, "Fonsos that report to it"; "agent.reports", "list", GENERAL, false, true),
    entry!(agent, "Reports to"; "agent.reports_to", "list", GENERAL, false, true),
    entry!(user, "User"; "user", "map", ALL, false, true),
    entry!(user, "Name"; "user.name", "string", ALL, true, true),
    entry!(user, "Address as"; "user.address_as", "string", ALL, true, true),
    entry!(user, "Pronouns"; "user.pronouns", "string", ALL, true, true),
    entry!(user, "Computer savviness"; "user.computer_savviness", "number", ALL, true, true),
    entry!(user, "Verbosity"; "user.verbosity", "string", ALL, true, true),
    entry!(user, "Time zone"; "user.time_zone", "string", ALL, true, true),
    entry!(user, "Expertise"; "user.effective_expertise", "map", ALL, false, true),
    entry!(user, "Expertise text"; "user.effective_expertise.text", "string", ALL, true, true),
    entry!(user, "Expertise source"; "user.effective_expertise.from", "map", ALL, false, true),
    entry!(user, "Source kind"; "user.effective_expertise.from.kind", "string", ALL, true, true),
    entry!(user, "Source ID"; "user.effective_expertise.from.id", "string", ALL, true, true),
    entry!(model, "Model"; "model", "map", ALL, false, false),
    entry!(model, "Provider"; "model.provider", "string", ALL, false, false),
    entry!(model, "Model ID"; "model.id", "string", ALL, false, false),
    entry!(model, "Model family"; "model.family", "string", ALL, false, true),
    entry!(model, "Variant"; "model.variant", "string", ALL, false, false),
    entry!(harness, "Harness"; "harness", "map", ALL, false, false),
    entry!(harness, "Harness ID"; "harness.id", "string", ALL, false, false),
    entry!(harness, "Harness features"; "harness.capabilities", "map", GENERAL, false, false),
    entry!(harness, "Harness feature"; "harness.capabilities.<key>", "boolean", GENERAL, false, true),
    entry!(harness, "Harness features"; "harness.capabilities", "map", &[CatalogWorker], false, true,
        "Set only for masons."),
    entry!(harness, "Remote runs"; "harness.capabilities.remote_runs", "boolean", &[CatalogWorker], false, true,
        "Set only for masons."),
    entry!(tools, "Tools"; "tools", "map", ALL, false, false),
    entry!(tools, "MCP servers"; "mcp", "map", ALL, false, false),
    entry!(tools, "Modules"; "modules", "map", ALL, false, false),
    entry!(tools, "Tool available"; "tools.<key>", "boolean", ALL, false, false),
    entry!(tools, "MCP server available"; "mcp.<key>", "boolean", ALL, false, false),
    entry!(tools, "Module available"; "modules.<key>", "boolean", ALL, false, false),
    entry!(tools, "Capabilities"; "capabilities", "map", GENERAL, false, false),
    entry!(tools, "Capability detail"; "capabilities.**", "any", GENERAL, true, true),
    entry!(worker, "Task demand"; "demand", "map", ALL, false, false),
    entry!(worker, "Reasoning demand"; "demand.iq", "number", ALL, false, false),
    entry!(worker, "Judgment demand"; "demand.eq", "number", ALL, false, false),
    entry!(settings, "Settings"; "config", "map", ALL, false, false),
    entry!(settings, "Tool settings"; "config.tools", "map", ALL, false, false),
    entry!(settings, "Tool mode"; "config.tools.mode", "string", ALL, false, false),
    entry!(settings, "Board settings"; "config.board", "map", ALL, false, false),
    // Not read from settings: core sets it from whether the composed tools
    // include `board` (see `persona::context::dispatch`).
    entry!(settings, "Board on"; "config.board.enabled", "boolean", ALL, false, false),
    entry!(settings, "Athena settings"; "config.athena", "map", ALL, false, false),
    entry!(settings, "Athena on"; "config.athena.enabled", "boolean", ALL, false, false),
    entry!(settings, "Status line settings"; "config.status_line", "map", ALL, false, false),
    entry!(settings, "GitHub in status line"; "config.status_line.gh", "boolean", ALL, false, false),
    entry!(settings, "Runner settings"; "config.substrates", "map", ALL, false, false),
    entry!(settings, "Default runner"; "config.substrates.default", "string", ALL, false, false),
    entry!(settings, "Runners by workload"; "config.substrates.workloads", "map", GENERAL, false, false),
    entry!(settings, "Workload runner"; "config.substrates.workloads.<key>", "string", GENERAL, false, true),
    entry!(project, "Computer"; "env", "map", ALL, false, false),
    entry!(project, "Operating system"; "env.os", "string", ALL, false, false),
    entry!(project, "Computer time zone"; "env.timezone", "string", ALL, false, false),
    entry!(project, "Locale"; "env.locale", "string", ALL, false, false),
    entry!(threads_limits, "Limits"; "limits", "map", GENERAL, false, false),
    entry!(threads_limits, "Sidekick readers at once"; MODULE_LIMIT_PATH, "number", GENERAL, false, false),
    entry!(worker, "Worker contract"; "contract", "text_or_map", WORKERS, false, true,
        "Set only when the worker's role defines a contract."),
    entry!(worker, "Submit tool"; "contract.submit_tool", "boolean", WORKERS, false, true,
        "Set only when the worker's role defines a contract."),
    entry!(worker, "Lane"; "lane", "string", &[CatalogWorker], false, true,
        "Set only for workers that run in a lane."),
];

pub fn vocabulary(kind: TemplateKind) -> Vocabulary {
    let entries: Vec<VocabularyEntry> = ENTRIES
        .iter()
        .copied()
        .filter(|entry| entry.kinds.contains(&kind))
        .map(|mut entry| {
            if kind == QuickSession {
                let root = entry.pattern.split('.').next().unwrap_or_default();
                if matches!(root, "agent" | "harness" | "demand" | "env" | "config")
                    || matches!(entry.pattern, "model.provider" | "model.variant")
                {
                    entry.can_be_undefined = true;
                    entry.availability =
                        Some("Quick sessions don't supply this value; check it with `is defined`.");
                }
            }
            entry
        })
        .collect();
    let categories = CATEGORIES
        .iter()
        .copied()
        .filter(|category| entries.iter().any(|entry| entry.category == category.id))
        .collect();
    Vocabulary {
        entries,
        categories,
        key_rules: KeyRules {
            persona_id: "is_valid_persona_id",
            option_id: "is_option_id",
            bracket_syntax: "Use dots for plain names and brackets for other keys, for example `mcp[\"linear-team\"]`.",
        },
        undefined_rule: "`is defined` checks one level below a value that exists. A missing key under `tools`, `mcp` or `modules` reads as false.",
    }
}

impl VocabularyEntry {
    fn matches(self, path: &[&str]) -> bool {
        let mut path = path.iter().copied();
        for segment in self.pattern.split('.') {
            if segment == "**" {
                return path.next().is_some();
            }
            let Some(value) = path.next() else {
                return false;
            };
            if !match segment {
                "<key>" => is_valid_persona_id(value),
                "<option_id>" => is_option_id(value),
                literal => literal == value,
            } {
                return false;
            }
        }
        path.next().is_none()
    }
}

pub(super) fn known_head_path(path: &[&str]) -> bool {
    ENTRIES
        .iter()
        .any(|entry| entry.kinds.contains(&Head) && entry.matches(path))
}

#[cfg(test)]
mod tests;
