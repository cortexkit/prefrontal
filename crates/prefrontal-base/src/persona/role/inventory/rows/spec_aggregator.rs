#[cfg(any(test, feature = "test-support"))]
use super::super::RoleFixture;
use super::super::{
    ContractKind, DispatchUnit, MigrationSource, MigrationSourceKind, ProducerInput,
    ProducerInputClass, ReplyConsumer, RoleInventoryRow, SymbolPath,
};

fn producer_resolves() -> bool {
    true
}

fn consumer_resolves() -> bool {
    let _ = prefrontal_core::campaign::spec::SpecAggregatorReply::validate;
    let _ = crate::persona::role::contract::spec::emit_section_tool_declaration;
    true
}

pub(in crate::persona::role::inventory) const ROW: RoleInventoryRow = RoleInventoryRow {
    role_id: "spec.aggregator",
    producer_call_site: SymbolPath {
        canonical: "crate::spec::campaign::spec_aggregator_role_leg",
        resolves: producer_resolves,
    },
    reply_consumer: ReplyConsumer::Symbol(SymbolPath {
        canonical: "prefrontal_core::campaign::spec::SpecAggregatorReply::validate + crate::spec::emit_section_tool_declaration",
        resolves: consumer_resolves,
    }),
    dispatch_unit: DispatchUnit::Campaign,
    contract: ContractKind::Derived,
    producer_inputs: &[
        ProducerInput { name: "aggregation instruction and derived reply contract", class: ProducerInputClass::FixedPrefix },
        ProducerInput { name: "panel findings and section inputs", class: ProducerInputClass::DynamicMessage },
    ],
    migration_source: MigrationSource {
        kind: MigrationSourceKind::RustConst,
        symbol: SymbolPath {
            canonical: "crate::spec::campaign::spec_aggregator_role_leg",
            resolves: producer_resolves,
        },
    },
    #[cfg(any(test, feature = "test-support"))]
    fixture: RoleFixture {
        persona_md: include_str!("../../../../../../prefrontal-core-module/role_base/spec.aggregator/PERSONA.md"),
        context_json: include_str!(
            "../../../../../../prefrontal-core-module/tests/role_migration_spec/fixtures/spec.aggregator.context.json"
        ),
        expected_prefix: include_bytes!(
            "../../../../../../prefrontal-core-module/tests/role_migration_spec/fixtures/spec.aggregator.prefix.txt"
        ),
    },
};
