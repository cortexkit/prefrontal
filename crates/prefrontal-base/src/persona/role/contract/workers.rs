//! Contracts that can be implemented by a catalog role. Built-in tool presets
//! are independent of this table.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultChannel {
    Text,
    Tool(&'static str),
    StructuredOutput,
}

#[derive(Debug, PartialEq, Eq)]
pub struct BuiltinRole {
    pub id: &'static str,
    pub lane: Option<&'static str>,
    pub result_channels: &'static [ResultChannel],
}

#[derive(Debug)]
pub struct WorkerContract {
    pub id: &'static str,
    /// ID recorded for a built-in choice. All four sidekick lanes share one ID.
    pub builtin_choice_id: &'static str,
    pub builtin_roles: &'static [BuiltinRole],
    pub required_tags: &'static [&'static str],
    pub refused_tags: &'static [&'static str],
    /// Always declared for catalog roles, in addition to the selected result tool, if any.
    pub tools: &'static [&'static str],
}

impl WorkerContract {
    pub(in crate::persona::role) fn tools_for(
        &self,
        channel: ResultChannel,
    ) -> impl Iterator<Item = &'static str> + '_ {
        self.tools.iter().copied().chain(match channel {
            ResultChannel::Tool(name) => Some(name),
            _ => None,
        })
    }
}

const READ: &str = "code.read/v1";
const EDIT: &str = "code.edit/v1";
/// Tools that change files or run commands.
pub(crate) const READ_ONLY_DENYLIST: &[&str] = &[EDIT, "shell.exec/v1"];
const READER_RESULTS: &[ResultChannel] = &[
    ResultChannel::Tool("submit"),
    ResultChannel::Tool("submit_result"),
];

pub const WORKER_CONTRACTS: &[WorkerContract] = &[
    WorkerContract {
        id: "prefrontal/worker.swe@1",
        builtin_choice_id: "builtin:mason",
        builtin_roles: &[BuiltinRole {
            id: "mason",
            lane: None,
            result_channels: &[ResultChannel::Tool("submit_result"), ResultChannel::Text],
        }],
        required_tags: &[READ, EDIT],
        refused_tags: &[],
        tools: &["ask", "notify", "knowhow", "sidekick"],
    },
    WorkerContract {
        id: "prefrontal/reader@1",
        builtin_choice_id: "builtin:sidekick",
        builtin_roles: &[
            BuiltinRole {
                id: "sidekick.explore",
                lane: Some("explore"),
                result_channels: READER_RESULTS,
            },
            BuiltinRole {
                id: "sidekick.reader",
                lane: Some("reader"),
                result_channels: &[ResultChannel::Text],
            },
            BuiltinRole {
                id: "sidekick.map",
                lane: Some("map"),
                result_channels: READER_RESULTS,
            },
            BuiltinRole {
                id: "sidekick.reviewer",
                lane: Some("review"),
                result_channels: &[ResultChannel::Text],
            },
        ],
        required_tags: &[READ],
        refused_tags: READ_ONLY_DENYLIST,
        tools: &["ask", "notify", "knowhow"],
    },
    WorkerContract {
        id: "prefrontal/panelist@1",
        builtin_choice_id: "builtin:athena.panel_member",
        builtin_roles: &[BuiltinRole {
            id: "athena.panel_member",
            lane: None,
            result_channels: &[ResultChannel::StructuredOutput, ResultChannel::Text],
        }],
        required_tags: &[READ],
        refused_tags: READ_ONLY_DENYLIST,
        tools: &["ask", "notify", "knowhow"],
    },
];

pub fn worker_contract(id: &str) -> Option<&'static WorkerContract> {
    WORKER_CONTRACTS.iter().find(|contract| contract.id == id)
}
