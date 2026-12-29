//! Inventory row for the explore lane role: the researcher core opens for an
//! explore task. Its instructions are prose served verbatim, pinned by the
//! recorded render under `tests/it/role_migration_calls/fixtures/`.

#[cfg(any(test, feature = "test-support"))]
use super::super::RoleFixture;
use super::super::{
    ContractKind, DispatchUnit, MigrationSource, MigrationSourceKind, ProducerInput,
    ProducerInputClass, ReplyConsumer, RoleInventoryRow, SymbolPath,
};

#[cfg(any(test, feature = "test-support"))]
const EXPLORE_PREFIX: &[u8] = include_bytes!(
    "../../../../../../prefrontal-core-module/tests/it/role_migration_calls/fixtures/sidekick.explore.prefix.txt"
);

fn explore_producer_resolves() -> bool {
    let _ = crate::sidekick::lanes::task_first_message;
    true
}

fn explore_consumer_resolves() -> bool {
    let _ = crate::sidekick::lanes::citations::check;
    true
}

fn explore_migration_resolves() -> bool {
    let _ = crate::sidekick::lanes::explore::submit_tool_declaration;
    true
}

pub static EXPLORE_ROW: RoleInventoryRow = RoleInventoryRow {
    role_id: "sidekick.explore",
    producer_call_site: SymbolPath {
        canonical: "crate::sidekick::lanes::task_first_message",
        resolves: explore_producer_resolves,
    },
    // An explore answer is checked against the task's own reads; remaining
    // failures are added as the caller note.
    reply_consumer: ReplyConsumer::Symbol(SymbolPath {
        canonical: "crate::sidekick::lanes::citations::check",
        resolves: explore_consumer_resolves,
    }),
    dispatch_unit: DispatchUnit::Call,
    contract: ContractKind::FrozenProse,
    migration_source: MigrationSource {
        kind: MigrationSourceKind::RustConst,
        symbol: SymbolPath {
            canonical: "crate::sidekick::lanes::explore::submit_tool_declaration",
            resolves: explore_migration_resolves,
        },
    },
    producer_inputs: &[
        ProducerInput {
            name: "explore instructions",
            class: ProducerInputClass::FixedPrefix,
        },
        ProducerInput {
            name: "the caller's research question and the task's working root",
            class: ProducerInputClass::DynamicMessage,
        },
    ],
    #[cfg(any(test, feature = "test-support"))]
    fixture: RoleFixture {
        persona_md: include_str!(
            "../../../../../../prefrontal-core-module/role_base/sidekick.explore/PERSONA.md"
        ),
        context_json: r#"{"agent":{"name":null,"agent_id":null,"project":null,"workspace":null,"role":"sidekick.explore"},"model":{"provider":"openai","id":"gpt-5.6-sol","family":"gpt-5","variant":"default"},"harness":{"id":"broca","capabilities":{"enqueue_native":false,"steer_native":false}},"tools":{"read":true,"search":true,"glob":true,"git_history":true,"read_json":true,"submit":true,"codemode":true,"outline":true,"zoom":true,"grep":true,"web_search":true,"github_code_search":true},"mcp":{},"demand":{"iq":75,"eq":0},"config":{"tools":{"mode":"play"},"board":{"enabled":false},"athena":{"enabled":false},"status_line":{"gh":false},"substrates":{"default":"broca","workloads":{}}},"env":{"os":"darwin","timezone":"GMT","locale":"en-US"}}"#,
        expected_prefix: EXPLORE_PREFIX,
    },
};
