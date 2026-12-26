//! Acceptance rig and provisioning fixture for the NATS message bus.
//!
//! What a run can't check is recorded as a named skip. Local results are accepted only
//! after F-PROV has created the normative broker resources and census entries.

pub mod constants;
pub mod golden;
pub mod provisioning;
pub mod report;
pub mod server;

pub use golden::{check_permission_golden, GoldenCheck, GoldenError};
pub use provisioning::{
    CensusValue, CredentialKind, DurableConsumer, FProvPlan, MintedCredential, ProvisionError,
    ProvisionedFProv,
};
pub use report::{
    ArmId, ArmRecord, FProvEvidence, ReportError, ResultStatus, RigReport, SkipRecord,
    REQUIRED_ARMS,
};
pub use server::{
    classify_observed_version, server_at_least_minimum, AvailableServer, DiscoverySource,
    ServerDiscovery, ServerSkip, SERVER_ABSENT_REASON, SERVER_TOO_OLD_REASON,
};
