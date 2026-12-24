use super::super::{
    ContractKind, DispatchUnit, MigrationSource, MigrationSourceKind, ProducerInput,
    ProducerInputClass, ReplyConsumer, RoleInventoryRow, SymbolPath,
};

fn producer_resolves() -> bool {
    include_str!("../../../../wake_author.rs")
        .contains("pub async fn author_with_role_material_retries")
}

fn consumer_resolves() -> bool {
    let _ = crate::wake_author::parse_wake_author_response;
    true
}

pub fn legacy_source_record() -> bool {
    !include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../prefrontal-core-module/tests/it/role_migration_calls/fixtures/wake.author.txt"
    ))
    .is_empty()
}

pub const ROW: RoleInventoryRow = RoleInventoryRow {
    role_id: "wake.author",
    producer_call_site: SymbolPath {
        canonical: "crate::wake_author::author_with_role_material_retries",
        resolves: producer_resolves,
    },
    reply_consumer: ReplyConsumer::Symbol(SymbolPath {
        canonical: "crate::wake_author::parse_wake_author_response",
        resolves: consumer_resolves,
    }),
    dispatch_unit: DispatchUnit::Call,
    contract: ContractKind::Derived,
    migration_source: MigrationSource {
        kind: MigrationSourceKind::RustConst,
        symbol: SymbolPath {
            canonical: "crate::persona::role::inventory::rows::wake_author::legacy_source_record",
            resolves: legacy_source_record,
        },
    },
    producer_inputs: &[
        ProducerInput {
            name: "wake author system instructions",
            class: ProducerInputClass::FixedPrefix,
        },
        ProducerInput {
            name: "inventory, author identity, and ask",
            class: ProducerInputClass::DynamicMessage,
        },
        ProducerInput {
            name: "decoder error correction notice",
            class: ProducerInputClass::DynamicMessage,
        },
    ],
    #[cfg(any(test, feature = "test-support"))]
    fixture: super::super::RoleFixture {
        persona_md: include_str!(
            "../../../../../../prefrontal-core-module/role_base/wake.author/PERSONA.md"
        ),
        context_json: r#"{"agent":{"name":null,"agent_id":null,"project":null,"workspace":null,"role":"wake.author"},"model":{"provider":"openai","id":"gpt-5.6-sol","family":"gpt-5","variant":"default"},"harness":{"id":"opencode","capabilities":{"enqueue_native":false,"steer_native":false}},"tools":{},"mcp":{},"demand":{"iq":30,"eq":0},"config":{"tools":{"mode":"play"},"board":{"enabled":false},"athena":{"enabled":false},"status_line":{"gh":true},"substrates":{"default":"opencode","workloads":{}}},"env":{"os":"darwin","timezone":"GMT","locale":"en-US"}}"#,
        expected_prefix: include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../prefrontal-core-module/tests/it/role_migration_calls/fixtures/wake.author.txt"
        )),
    },
};
