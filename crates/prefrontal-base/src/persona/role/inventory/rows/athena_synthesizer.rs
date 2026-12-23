use super::super::{
    ContractKind, DispatchUnit, MigrationSource, MigrationSourceKind, ProducerInput,
    ProducerInputClass, ReplyConsumer, RoleInventoryRow, SymbolPath,
};

fn producer_resolves() -> bool {
    true
}

fn consumer_resolves() -> bool {
    std::mem::size_of::<prefrontal_core::consult::types::SynthesisResultRecord>() > 0
}

pub fn legacy_source_record() -> bool {
    !include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../prefrontal-core-module/tests/it/role_migration_calls/fixtures/athena.synthesizer.txt"
    ))
    .is_empty()
}

pub const ROW: RoleInventoryRow = RoleInventoryRow {
    role_id: "athena.synthesizer",
    producer_call_site: SymbolPath {
        canonical:
            "crate::manager_runtime::ManagerRuntime::consult_runtime_drive_consult_synthesize",
        resolves: producer_resolves,
    },
    reply_consumer: ReplyConsumer::Symbol(SymbolPath {
        canonical: "prefrontal_core::consult::types::SynthesisResultRecord",
        resolves: consumer_resolves,
    }),
    dispatch_unit: DispatchUnit::Campaign,
    contract: ContractKind::Derived,
    migration_source: MigrationSource {
        kind: MigrationSourceKind::RustConst,
        symbol: SymbolPath {
            canonical:
                "crate::persona::role::inventory::rows::athena_synthesizer::legacy_source_record",
            resolves: legacy_source_record,
        },
    },
    producer_inputs: &[
        ProducerInput {
            name: "synthesizer system instructions",
            class: ProducerInputClass::FixedPrefix,
        },
        ProducerInput {
            name: "evidence header and mechanical assessment",
            class: ProducerInputClass::DynamicMessage,
        },
    ],
    #[cfg(any(test, feature = "test-support"))]
    fixture: super::super::RoleFixture {
        persona_md: include_str!("../../../../../../prefrontal-core-module/role_base/athena.synthesizer/PERSONA.md"),
        context_json: r#"{"agent":{"name":null,"agent_id":null,"project":null,"workspace":null,"role":"athena.synthesizer"},"model":{"provider":"openai","id":"gpt-5.6-sol","family":"gpt-5","variant":"default"},"harness":{"id":"opencode","capabilities":{"enqueue_native":false,"steer_native":false}},"tools":{},"mcp":{},"demand":{"iq":100,"eq":90},"config":{"tools":{"mode":"play"},"board":{"enabled":false},"athena":{"enabled":true},"status_line":{"gh":true},"substrates":{"default":"opencode","workloads":{}}},"env":{"os":"darwin","timezone":"GMT","locale":"en-US"}}"#,
        expected_prefix: include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../prefrontal-core-module/tests/it/role_migration_calls/fixtures/athena.synthesizer.txt"
        )),
    },
};
