use super::super::{
    ContractKind, DispatchUnit, MigrationSource, MigrationSourceKind, ProducerInput,
    ProducerInputClass, ReplyConsumer, RoleInventoryRow, SymbolPath,
};

fn producer_resolves() -> bool {
    true
}

fn consumer_resolves() -> bool {
    let _ = crate::gather::reply::decode_gather_reply;
    true
}

fn migration_capture_resolves() -> bool {
    !include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../prefrontal-core-module/tests/fixtures/prefix/sidekick_lane_context_blocks.json"
    ))
    .is_empty()
}

pub(in crate::persona::role::inventory) const ROW: RoleInventoryRow = RoleInventoryRow {
    role_id: "sidekick.gather",
    producer_call_site: SymbolPath {
        canonical: "crate::manager_runtime::ManagerRuntime::prepare_gather_attempt",
        resolves: producer_resolves,
    },
    reply_consumer: ReplyConsumer::Symbol(SymbolPath {
        canonical: "crate::gather::reply::decode_gather_reply",
        resolves: consumer_resolves,
    }),
    dispatch_unit: DispatchUnit::Spawn,
    contract: ContractKind::Derived,
    migration_source: MigrationSource {
        kind: MigrationSourceKind::RustConst,
        symbol: SymbolPath {
            canonical: "tests/fixtures/prefix/sidekick_lane_context_blocks.json",
            resolves: migration_capture_resolves,
        },
    },
    producer_inputs: &[
        ProducerInput {
            name: "gather method, tool inventory, and derived Evidence IR contract",
            class: ProducerInputClass::FixedPrefix,
        },
        ProducerInput {
            name: "normalized gather request",
            class: ProducerInputClass::DynamicMessage,
        },
    ],
    #[cfg(any(test, feature = "test-support"))]
    fixture: super::super::RoleFixture {
        persona_md: include_str!(
            "../../../../../../prefrontal-core-module/role_base/sidekick.gather/PERSONA.md"
        ),
        context_json: r#"{"agent":{"name":null,"agent_id":null,"project":null,"workspace":null,"role":"sidekick.gather"},"model":{"provider":"openai","id":"gpt-5.6-sol","family":"gpt-5","variant":"default"},"harness":{"id":"broca","capabilities":{"enqueue_native":false,"steer_native":false}},"tools":{"ask":true,"read":true,"search":true,"glob":true},"mcp":{},"demand":{"iq":30,"eq":0},"config":{"tools":{"mode":"play"},"board":{"enabled":false},"athena":{"enabled":false},"status_line":{"gh":false},"substrates":{"default":"broca","workloads":{}}},"env":{"os":"darwin","timezone":"GMT","locale":"en-US"}}"#,
        expected_prefix: include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../prefrontal-core-module/tests/fixtures/prefix/sidekick_lane_context_blocks.json"
        )),
    },
};
