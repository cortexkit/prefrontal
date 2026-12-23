use super::super::{
    ContractKind, DispatchUnit, MigrationSource, MigrationSourceKind, ProducerInput,
    ProducerInputClass, ReplyConsumer, RoleInventoryRow, SymbolPath,
};

fn producer_resolves() -> bool {
    true
}

fn consumer_resolves() -> bool {
    std::mem::size_of::<prefrontal_core::consult::types::MemberVerdict>() > 0
}

pub fn legacy_source_record() -> bool {
    !include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../prefrontal-core-module/tests/it/role_migration_calls/fixtures/athena.panel_member.txt"
    ))
    .is_empty()
}

pub const ROW: RoleInventoryRow = RoleInventoryRow {
    role_id: "athena.panel_member",
    producer_call_site: SymbolPath {
        canonical: "crate::manager_runtime::ManagerRuntime::prepare_member_attempt",
        resolves: producer_resolves,
    },
    reply_consumer: ReplyConsumer::Symbol(SymbolPath {
        canonical: "prefrontal_core::consult::types::MemberVerdict",
        resolves: consumer_resolves,
    }),
    dispatch_unit: DispatchUnit::Campaign,
    contract: ContractKind::Derived,
    migration_source: MigrationSource {
        kind: MigrationSourceKind::RustConst,
        symbol: SymbolPath {
            canonical:
                "crate::persona::role::inventory::rows::athena_panel_member::legacy_source_record",
            resolves: legacy_source_record,
        },
    },
    producer_inputs: &[
        ProducerInput {
            name: "panel member system instructions",
            class: ProducerInputClass::FixedPrefix,
        },
        ProducerInput {
            name: "request, evidence package, correction digest, and round instruction",
            class: ProducerInputClass::DynamicMessage,
        },
    ],
    #[cfg(any(test, feature = "test-support"))]
    fixture: super::super::RoleFixture {
        persona_md: include_str!("../../../../../../prefrontal-core-module/role_base/athena.panel_member/PERSONA.md"),
        context_json: r#"{"agent":{"name":null,"agent_id":null,"project":null,"workspace":null,"role":"athena.panel_member"},"model":{"provider":"openai","id":"gpt-5.6-sol","family":"gpt-5","variant":"default"},"harness":{"id":"opencode","capabilities":{"enqueue_native":false,"steer_native":false}},"tools":{},"mcp":{},"demand":{"iq":100,"eq":90},"config":{"tools":{"mode":"play"},"board":{"enabled":false},"athena":{"enabled":true},"status_line":{"gh":true},"substrates":{"default":"opencode","workloads":{}}},"env":{"os":"darwin","timezone":"GMT","locale":"en-US"}}"#,
        expected_prefix: include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../prefrontal-core-module/tests/it/role_migration_calls/fixtures/athena.panel_member.txt"
        )),
    },
};
