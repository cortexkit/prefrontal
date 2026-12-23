//! Executable inventory row for the mason role.

#[cfg(any(test, feature = "test-support"))]
use super::super::RoleFixture;
use super::super::{
    ContractKind, DispatchUnit, MigrationSource, MigrationSourceKind, ProducerInput,
    ProducerInputClass, ReplyConsumer, RoleInventoryRow, SymbolPath,
};

#[cfg(any(test, feature = "test-support"))]
const PERSONA_MD: &str =
    include_str!("../../../../../../prefrontal-core-module/role_base/mason/PERSONA.md");
// Recorded render of the embedded base (re-recorded by `record_prefix_fixtures`
// on every deliberate base edit). The record is the pin, not a proof of
// migration identity.
const RECORDED_PREFIX: &[u8] =
    include_bytes!("../../../../../../prefrontal-core-module/tests/it/role_migration_host_prompts/fixtures/mason.prefix.txt");
#[cfg(any(test, feature = "test-support"))]
// Broca workers ask their task-giver to manage delegated work. Their sidekick
// calls are blocking reads, so they need no work handles or lifecycle controls.
const CONTEXT_JSON: &str = r#"{
  "agent":{"name":null,"agent_id":null,"project":null,"workspace":null,"role":"mason"},
  "model":{"provider":"openai","id":"gpt-5.6-sol","family":"gpt-5","variant":"default"},
  "harness":{"id":"broca","capabilities":{"steer_native":false,"enqueue_native":false}},
  "tools":{"ask":true,"notify":true,"knowhow":true,"sidekick":true},
  "mcp":{},
  "demand":{"iq":0,"eq":0},
  "config":{"tools":{"mode":"work"},"board":{"enabled":false},"athena":{"enabled":false},"status_line":{"gh":true},"substrates":{"default":"opencode","workloads":{}}},
  "env":{"os":"darwin","timezone":"Europe/Lisbon","locale":"en-US"}
}"#;

fn producer_resolves() -> bool {
    let _ = crate::persona::role::load_role;
    true
}

fn reply_consumer_resolves() -> bool {
    crate::finalization_contract::check_mason_contract(None, None, || unreachable!()).is_err()
}

fn migration_fixture_resolves() -> bool {
    !RECORDED_PREFIX.is_empty()
}

pub static ROW: RoleInventoryRow = RoleInventoryRow {
    role_id: "mason",
    producer_call_site: SymbolPath {
        canonical: "crate::persona::role::load_role",
        resolves: producer_resolves,
    },
    reply_consumer: ReplyConsumer::Symbol(SymbolPath {
        canonical: "crate::finalization_contract::check_mason_contract",
        resolves: reply_consumer_resolves,
    }),
    dispatch_unit: DispatchUnit::Spawn,
    producer_inputs: &[
        ProducerInput {
            name: "mason role instructions",
            class: ProducerInputClass::FixedPrefix,
        },
        ProducerInput {
            name: "promptAppend resolved by the host after serve",
            class: ProducerInputClass::PostServeHostAppend,
        },
        ProducerInput {
            name: "environment suffix appended by the host",
            class: ProducerInputClass::PostServeHostAppend,
        },
    ],
    contract: ContractKind::FrozenProse,
    migration_source: MigrationSource {
        kind: MigrationSourceKind::TypeScriptBuilder,
        symbol: SymbolPath {
            canonical: "tests/it/role_migration_host_prompts/fixtures/mason.prefix.txt",
            resolves: migration_fixture_resolves,
        },
    },
    #[cfg(any(test, feature = "test-support"))]
    fixture: RoleFixture {
        persona_md: PERSONA_MD,
        context_json: CONTEXT_JSON,
        expected_prefix: RECORDED_PREFIX,
    },
};
