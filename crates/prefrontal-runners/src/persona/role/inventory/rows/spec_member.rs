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
    let _ = prefrontal_core::campaign::spec::SpecMemberReply::validate;
    true
}

pub(in crate::persona::role::inventory) const ROW: RoleInventoryRow = RoleInventoryRow {
    role_id: "spec.member",
    producer_call_site: SymbolPath {
        canonical: "crate::spec::campaign::spec_member_role_leg",
        resolves: producer_resolves,
    },
    reply_consumer: ReplyConsumer::Symbol(SymbolPath {
        canonical: "prefrontal_core::campaign::spec::SpecMemberReply::validate",
        resolves: consumer_resolves,
    }),
    dispatch_unit: DispatchUnit::Campaign,
    contract: ContractKind::Derived,
    producer_inputs: &[
        ProducerInput {
            name: "panel instruction and derived reply contract",
            class: ProducerInputClass::FixedPrefix,
        },
        ProducerInput {
            name: "campaign draft, evidence package, and round state",
            class: ProducerInputClass::DynamicMessage,
        },
    ],
    migration_source: MigrationSource {
        kind: MigrationSourceKind::RustConst,
        symbol: SymbolPath {
            canonical: "crate::spec::campaign::spec_member_role_leg",
            resolves: producer_resolves,
        },
    },
    #[cfg(any(test, feature = "test-support"))]
    fixture: RoleFixture {
        persona_md: include_str!("../../../../../../prefrontal-core-module/role_base/spec.member/PERSONA.md"),
        context_json: include_str!(
            "../../../../../../prefrontal-core-module/tests/role_migration_spec/fixtures/spec.member.context.json"
        ),
        expected_prefix: include_bytes!(
            "../../../../../../prefrontal-core-module/tests/role_migration_spec/fixtures/spec.member.prefix.txt"
        ),
    },
};
