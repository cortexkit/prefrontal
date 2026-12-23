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
    true
}

pub(in crate::persona::role::inventory) const ROW: RoleInventoryRow = RoleInventoryRow {
    role_id: "spec.gather",
    producer_call_site: SymbolPath {
        canonical: "crate::spec::gather::spec_gather_role_leg",
        resolves: producer_resolves,
    },
    reply_consumer: ReplyConsumer::Symbol(SymbolPath {
        canonical: "crate::spec::gather::decode_spec_gather_evidence_ir",
        resolves: consumer_resolves,
    }),
    dispatch_unit: DispatchUnit::Campaign,
    contract: ContractKind::Derived,
    producer_inputs: &[
        ProducerInput {
            name: "gather instruction and derived reply contract",
            class: ProducerInputClass::FixedPrefix,
        },
        ProducerInput {
            name: "campaign draft and gathered evidence request",
            class: ProducerInputClass::DynamicMessage,
        },
    ],
    migration_source: MigrationSource {
        kind: MigrationSourceKind::RustConst,
        symbol: SymbolPath {
            canonical: "crate::spec::gather::spec_gather_role_leg",
            resolves: producer_resolves,
        },
    },
    #[cfg(any(test, feature = "test-support"))]
    fixture: RoleFixture {
        persona_md: include_str!("../../../../../../prefrontal-core-module/role_base/spec.gather/PERSONA.md"),
        context_json: include_str!(
            "../../../../../../prefrontal-core-module/tests/role_migration_spec/fixtures/spec.gather.context.json"
        ),
        expected_prefix: include_bytes!(
            "../../../../../../prefrontal-core-module/tests/role_migration_spec/fixtures/spec.gather.prefix.txt"
        ),
    },
};
