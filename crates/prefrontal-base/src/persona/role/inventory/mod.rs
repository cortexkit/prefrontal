//! Executable registry of catalog roles and their migration evidence.

pub mod rows;
mod table;

#[cfg(test)]
mod fixture_test;

use std::fmt;
use std::sync::OnceLock;

use super::is_valid_role_id;

/// The dispatch lifetime over which a role's fixed prefix remains pinned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DispatchUnit {
    Campaign,
    Spawn,
    Call,
}

impl DispatchUnit {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Campaign => "campaign",
            Self::Spawn => "spawn",
            Self::Call => "call",
        }
    }
}

/// Classification of one producer input at the role-material boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProducerInputClass {
    FixedPrefix,
    DynamicMessage,
    PostServeHostAppend,
}

/// One named producer input and the boundary that owns it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProducerInput {
    pub name: &'static str,
    pub class: ProducerInputClass,
}

/// Whether the role's reply contract is derived or preserved as prose.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContractKind {
    Derived,
    FrozenProse,
}

impl ContractKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Derived => "derived",
            Self::FrozenProse => "frozen prose",
        }
    }
}

/// A source-level symbol plus a probe compiled into its inventory row.
///
/// Rust row probes reference the item directly, so removing or renaming it is a
/// compile error. TypeScript exports are checked by source-tree tests because a
/// Rust binary must not depend on the host's TypeScript package tree.
#[derive(Clone, Copy)]
pub struct SymbolPath {
    pub canonical: &'static str,
    pub resolves: fn() -> bool,
}

impl fmt::Debug for SymbolPath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SymbolPath")
            .field("canonical", &self.canonical)
            .finish_non_exhaustive()
    }
}

/// The reply consumer is the only inventory cell that may carry `none`.
#[derive(Debug, Clone, Copy)]
pub enum ReplyConsumer {
    Symbol(SymbolPath),
    None,
}

/// The language and source symbol whose fixed prefix will be migrated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationSourceKind {
    RustConst,
    TypeScriptBuilder,
}

#[derive(Debug, Clone, Copy)]
pub struct MigrationSource {
    pub kind: MigrationSourceKind,
    pub symbol: SymbolPath,
}

/// Frozen inputs and output used to prove byte identity through the role loader.
#[cfg(any(test, feature = "test-support"))]
#[derive(Debug, Clone, Copy)]
pub struct RoleFixture {
    pub persona_md: &'static str,
    pub context_json: &'static str,
    pub expected_prefix: &'static [u8],
}

/// One executable row in the authoritative catalog-role inventory.
#[derive(Debug, Clone, Copy)]
pub struct RoleInventoryRow {
    pub role_id: &'static str,
    pub producer_call_site: SymbolPath,
    pub reply_consumer: ReplyConsumer,
    pub dispatch_unit: DispatchUnit,
    pub contract: ContractKind,
    pub migration_source: MigrationSource,
    pub producer_inputs: &'static [ProducerInput],
    #[cfg(any(test, feature = "test-support"))]
    pub fixture: RoleFixture,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InventoryValidationError {
    InvalidRoleId(String),
    PlaceholderCell { role_id: String, cell: &'static str },
    UnresolvedSymbol { role_id: String, symbol: String },
    NoneReplyRequiresFrozenProse(String),
}

impl fmt::Display for InventoryValidationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRoleId(role_id) => write!(formatter, "invalid role id `{role_id}`"),
            Self::PlaceholderCell { role_id, cell } => {
                write!(
                    formatter,
                    "role `{role_id}` has an empty or provisional `{cell}` cell"
                )
            }
            Self::UnresolvedSymbol { role_id, symbol } => {
                write!(
                    formatter,
                    "role `{role_id}` symbol `{symbol}` no longer resolves"
                )
            }
            Self::NoneReplyRequiresFrozenProse(role_id) => write!(
                formatter,
                "role `{role_id}` uses reply consumer `none` without contract `frozen prose`"
            ),
        }
    }
}

impl std::error::Error for InventoryValidationError {}

/// Return every registered role row. This is the sole enumeration source.
pub fn rows() -> &'static [RoleInventoryRow] {
    static ROWS: OnceLock<Box<[RoleInventoryRow]>> = OnceLock::new();
    ROWS.get_or_init(|| {
        table::ROWS
            .iter()
            .copied()
            .collect::<Vec<_>>()
            .into_boxed_slice()
    })
}

/// Resolve an inventory id to its executable row.
pub fn find(role_id: &str) -> Option<&'static RoleInventoryRow> {
    rows().iter().find(|row| row.role_id == role_id)
}

/// Validate all structural and symbol-resolution obligations for one row.
pub fn validate_row(row: &RoleInventoryRow) -> Result<(), InventoryValidationError> {
    if !is_valid_role_id(row.role_id) {
        return Err(InventoryValidationError::InvalidRoleId(
            row.role_id.to_string(),
        ));
    }

    validate_symbol(row.role_id, "producer call site", row.producer_call_site)?;
    match row.reply_consumer {
        ReplyConsumer::Symbol(symbol) => validate_symbol(row.role_id, "reply consumer", symbol)?,
        ReplyConsumer::None if row.contract != ContractKind::FrozenProse => {
            return Err(InventoryValidationError::NoneReplyRequiresFrozenProse(
                row.role_id.to_string(),
            ));
        }
        ReplyConsumer::None => {}
    }
    validate_symbol(row.role_id, "migration source", row.migration_source.symbol)?;
    if row.producer_inputs.is_empty()
        || row
            .producer_inputs
            .iter()
            .any(|input| input.name.trim().is_empty())
    {
        return Err(InventoryValidationError::PlaceholderCell {
            role_id: row.role_id.to_string(),
            cell: "producer inputs",
        });
    }
    Ok(())
}

fn validate_symbol(
    role_id: &str,
    cell: &'static str,
    symbol: SymbolPath,
) -> Result<(), InventoryValidationError> {
    let canonical = symbol.canonical.trim();
    let provisional = canonical.is_empty()
        || canonical.eq_ignore_ascii_case("none")
        || canonical.contains('<')
        || canonical.contains('>')
        || ["todo", "tbd", "placeholder"]
            .iter()
            .any(|token| canonical.to_ascii_lowercase().contains(token));
    if provisional {
        return Err(InventoryValidationError::PlaceholderCell {
            role_id: role_id.to_string(),
            cell,
        });
    }
    if !(symbol.resolves)() {
        return Err(InventoryValidationError::UnresolvedSymbol {
            role_id: role_id.to_string(),
            symbol: canonical.to_string(),
        });
    }
    Ok(())
}

#[cfg(any(test, feature = "test-support"))]
use crate::persona::context::v2::{inject_contract, PERSONA_CONTEXT_V2};
#[cfg(any(test, feature = "test-support"))]
use crate::persona::context::{ContextTargetKind, PersonaContext};
#[cfg(any(test, feature = "test-support"))]
use crate::persona::role::contract::derive_contract;
#[cfg(any(test, feature = "test-support"))]
use crate::persona::role::embedded_base::with_test_embedded_role;
#[cfg(any(test, feature = "test-support"))]
use crate::persona::role::{load_role, prepare_role_revision, RoleRootInputs};
#[cfg(any(test, feature = "test-support"))]
use crate::persona::wire::PersonaKind;
#[cfg(any(test, feature = "test-support"))]
use serde_json::Value;
#[cfg(any(test, feature = "test-support"))]
use std::path::PathBuf;

/// Render an inventory row's fixture exactly as production renders the role: the
/// embedded base for `row.role_id` against the fixture context, with the derived
/// contract injected. Test-only: this is what a role's send payload carries today,
/// which for a role whose CONTRACT_FROZEN waiver was retired is no longer the
/// const-era `expected_prefix`.
#[cfg(any(test, feature = "test-support"))]
pub fn render_fixture_row(row: &RoleInventoryRow) -> String {
    render_fixture_row_with_tools(row, &[])
}

/// [`render_fixture_row`] with `tools` granted on top of the fixture context,
/// for roles whose material branches on a tool grant.
#[cfg(any(test, feature = "test-support"))]
pub fn render_fixture_row_with_tools(row: &RoleInventoryRow, tools: &[&str]) -> String {
    let mut context: Value = serde_json::from_str(row.fixture.context_json)
        .unwrap_or_else(|error| panic!("role `{}` context is invalid: {error}", row.role_id));
    for tool in tools {
        context["tools"][*tool] = Value::Bool(true);
    }
    let mut inputs = RoleRootInputs::from_environment(None);
    inputs.home = PathBuf::from("/inventory-fixture-home-does-not-exist");
    inputs.workspace_id = None;
    with_test_embedded_role(row.role_id, row.fixture.persona_md, || {
        let mut loaded = load_role(&inputs, row.role_id, None)
            .unwrap_or_else(|error| panic!("role `{}` failed to load: {error:?}", row.role_id))
            .unwrap_or_else(|| panic!("role `{}` fixture did not load", row.role_id));
        loaded
            .templates
            .set_target(row.role_id, PersonaKind::Role, PERSONA_CONTEXT_V2);
        prepare_role_revision(&inputs, &loaded)
            .unwrap_or_else(|error| panic!("role `{}` revision failed: {error:?}", row.role_id));
        let parsed_context = PersonaContext::parse(&context, ContextTargetKind::Role)
            .unwrap_or_else(|error| panic!("role `{}` context failed: {error:?}", row.role_id));
        let contract = derive_contract(row.role_id);
        loaded
            .render_material(&inject_contract(
                &parsed_context,
                contract.as_ref().map(|value| value.rendered.as_str()),
            ))
            .unwrap_or_else(|error| {
                panic!("role `{}` fixture failed to render: {error:?}", row.role_id)
            })
    })
}
