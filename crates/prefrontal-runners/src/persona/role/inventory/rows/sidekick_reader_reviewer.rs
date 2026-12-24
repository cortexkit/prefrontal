//! Inventory rows for the sidekick reader, which spec campaigns' pinned reader
//! dispatches, and the reviewer that answers a sidekick review task. Their
//! instructions are prose served verbatim, pinned by the recorded renders under
//! `tests/it/role_migration_calls/fixtures/`.

#[cfg(any(test, feature = "test-support"))]
use super::super::RoleFixture;
use super::super::{
    ContractKind, DispatchUnit, MigrationSource, MigrationSourceKind, ProducerInput,
    ProducerInputClass, ReplyConsumer, RoleInventoryRow, SymbolPath,
};

const READER_PREFIX: &[u8] = include_bytes!(
    "../../../../../../prefrontal-core-module/tests/it/role_migration_calls/fixtures/sidekick.reader.prefix.txt"
);
const REVIEWER_PREFIX: &[u8] = include_bytes!(
    "../../../../../../prefrontal-core-module/tests/it/role_migration_calls/fixtures/sidekick.reviewer.prefix.txt"
);

fn reader_producer_resolves() -> bool {
    let _ = crate::sidekick::lanes::task_first_message;
    true
}

fn reviewer_producer_resolves() -> bool {
    let _ = crate::sidekick::lanes::run_lanes::<dyn crate::sidekick::lanes::LaneBackend>;
    true
}

fn reviewer_consumer_resolves() -> bool {
    let _ = crate::sidekick::lanes::check_review;
    true
}

fn reader_fixture_resolves() -> bool {
    !READER_PREFIX.is_empty()
}

fn reviewer_fixture_resolves() -> bool {
    !REVIEWER_PREFIX.is_empty()
}

pub static READER_ROW: RoleInventoryRow = RoleInventoryRow {
    role_id: "sidekick.reader",
    producer_call_site: SymbolPath {
        canonical: "crate::sidekick::lanes::task_first_message",
        resolves: reader_producer_resolves,
    },
    // A reader's answer is delivered as written; nothing parses it.
    reply_consumer: ReplyConsumer::None,
    dispatch_unit: DispatchUnit::Call,
    contract: ContractKind::FrozenProse,
    migration_source: MigrationSource {
        kind: MigrationSourceKind::RustConst,
        symbol: SymbolPath {
            canonical: "tests/it/role_migration_calls/fixtures/sidekick.reader.prefix.txt",
            resolves: reader_fixture_resolves,
        },
    },
    producer_inputs: &[
        ProducerInput {
            name: "reader instructions",
            class: ProducerInputClass::FixedPrefix,
        },
        ProducerInput {
            name: "the question and the reader's working root",
            class: ProducerInputClass::DynamicMessage,
        },
    ],
    #[cfg(any(test, feature = "test-support"))]
    fixture: RoleFixture {
        persona_md: include_str!(
            "../../../../../../prefrontal-core-module/role_base/sidekick.reader/PERSONA.md"
        ),
        context_json: r#"{"agent":{"name":null,"agent_id":null,"project":null,"workspace":null,"role":"sidekick.reader"},"model":{"provider":"openai","id":"gpt-5.6-sol","family":"gpt-5","variant":"default"},"harness":{"id":"broca","capabilities":{"enqueue_native":false,"steer_native":false}},"tools":{"read":true,"search":true,"glob":true,"git_history":true},"mcp":{},"demand":{"iq":50,"eq":0},"config":{"tools":{"mode":"play"},"board":{"enabled":false},"athena":{"enabled":false},"status_line":{"gh":false},"substrates":{"default":"broca","workloads":{}}},"env":{"os":"darwin","timezone":"GMT","locale":"en-US"}}"#,
        expected_prefix: READER_PREFIX,
    },
};

pub static REVIEWER_ROW: RoleInventoryRow = RoleInventoryRow {
    role_id: "sidekick.reviewer",
    producer_call_site: SymbolPath {
        canonical: "crate::sidekick::lanes::run_lanes",
        resolves: reviewer_producer_resolves,
    },
    reply_consumer: ReplyConsumer::Symbol(SymbolPath {
        canonical: "crate::sidekick::lanes::check_review",
        resolves: reviewer_consumer_resolves,
    }),
    dispatch_unit: DispatchUnit::Call,
    contract: ContractKind::FrozenProse,
    migration_source: MigrationSource {
        kind: MigrationSourceKind::RustConst,
        symbol: SymbolPath {
            canonical: "tests/it/role_migration_calls/fixtures/sidekick.reviewer.prefix.txt",
            resolves: reviewer_fixture_resolves,
        },
    },
    producer_inputs: &[
        ProducerInput {
            name: "the review standard and reply shape",
            class: ProducerInputClass::FixedPrefix,
        },
        ProducerInput {
            name: "the capture, the session's files, core's capture facts and the caller's request",
            class: ProducerInputClass::DynamicMessage,
        },
    ],
    #[cfg(any(test, feature = "test-support"))]
    fixture: RoleFixture {
        persona_md: include_str!(
            "../../../../../../prefrontal-core-module/role_base/sidekick.reviewer/PERSONA.md"
        ),
        context_json: r#"{"agent":{"name":null,"agent_id":null,"project":null,"workspace":null,"role":"sidekick.reviewer"},"model":{"provider":"openai","id":"gpt-5.6-sol","family":"gpt-5","variant":"default"},"harness":{"id":"broca","capabilities":{"enqueue_native":false,"steer_native":false}},"tools":{"read":true,"search":true,"glob":true,"changed_text":true,"git_history":true},"mcp":{},"demand":{"iq":50,"eq":0},"config":{"tools":{"mode":"play"},"board":{"enabled":false},"athena":{"enabled":false},"status_line":{"gh":false},"substrates":{"default":"broca","workloads":{}}},"env":{"os":"darwin","timezone":"GMT","locale":"en-US"}}"#,
        expected_prefix: REVIEWER_PREFIX,
    },
};

#[cfg(test)]
mod tests {
    use crate::persona::role::check::check_role;
    use crate::persona::role::RoleRootInputs;

    /// Every sidekick role passes the same template check a served role does:
    /// a prompt that names a tool as code without a `tools.<name>` guard is
    /// refused at dispatch (`role_bare_tool_literal`), which would leave that
    /// session without instructions.
    #[test]
    fn every_sidekick_role_passes_the_role_check() {
        let catalog = crate::persona::ToolCatalog {
            version: "sidekick-session-tools".into(),
            tools: crate::sidekick::lanes::READ_TOOLS
                .into_iter()
                .chain(crate::forwarding_provider::reader_tools::NAMES)
                .chain(["changed_text", "git_history"])
                .chain(["submit", "codemode", "read_json"])
                .map(str::to_string)
                .collect(),
            mcp_tools: Default::default(),
        };
        let inputs = RoleRootInputs {
            home: std::path::PathBuf::from("/sidekick-role-check-home-does-not-exist"),
            project_root: None,
            project_id: None,
            workspace_id: None,
        };
        for role in [
            "sidekick.reader",
            "sidekick.reviewer",
            "sidekick.map",
            "sidekick.explore",
        ] {
            for catalog in [None, Some(&catalog)] {
                if let Err(failure) = check_role(&inputs, role, catalog) {
                    panic!("{role}: {} {}", failure.code, failure.message);
                }
            }
        }
    }
}
