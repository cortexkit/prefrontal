//! Shared campaign machinery: the Athena request path, starting a spec
//! campaign (the multi-slice build pipeline the `work` tool's `spec` action
//! runs from a draft), campaign leases, and the role pins those campaigns
//! record.

pub(crate) mod default_branch;
mod foreign_evidence_checkout;
mod integration;
#[cfg(test)]
mod ops_campaign_pin_tests;
#[cfg(test)]
mod pin_capture_tests;
#[cfg(test)]
mod pin_test_support;
mod ports;
pub mod role_pin_map;
pub mod scaffolding;
mod seams;
mod service;

pub use ports::{CampaignPass, CampaignPorts, CatalogPanelistGrant, PanelistMaterial};
pub use service::{CampaignService, OwnedCampaignCx};
pub const SLOW_SWEEP_MS: u64 = 30_000;
#[cfg(any(test, feature = "test-support"))]
pub use service::ConsultDriveStall;

/// A drive that finds the campaign lease held by another owner is contending,
/// not failing: the holder is usually the previous process instance, whose lease
/// outlives a restart by its TTL. The consult drive classifies this text as an
/// environment wait so it never spends a strike.
pub const CAMPAIGN_LEASE_HELD_MESSAGE: &str = "campaign lease is held by another owner";
