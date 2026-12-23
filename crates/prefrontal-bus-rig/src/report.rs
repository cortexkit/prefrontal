use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt;

use cortexkit_bus_naming::AccountNames;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ArmId {
    A1SupervisedLifecycle,
    A2SeedAbsence,
    A3CensusRevocation,
    A4DurabilityFanoutRekey,
    A5TrustAndLink,
    A8Sentinel,
    A9GrantConformance,
    ColdStartHerd,
}

impl ArmId {
    pub const fn name(self) -> &'static str {
        match self {
            Self::A1SupervisedLifecycle => "A1",
            Self::A2SeedAbsence => "A2-seed",
            Self::A3CensusRevocation => "A3",
            Self::A4DurabilityFanoutRekey => "A4",
            Self::A5TrustAndLink => "A5",
            Self::A8Sentinel => "A8",
            Self::A9GrantConformance => "A9",
            Self::ColdStartHerd => "cold-start-herd",
        }
    }

    pub const fn requires_f_prov(self) -> bool {
        !matches!(self, Self::A1SupervisedLifecycle)
    }

    pub const fn declared_controls(self) -> &'static [&'static str] {
        match self {
            Self::A1SupervisedLifecycle => &[
                "declaration-removed-hits-drain-ceiling",
                "script-under-declaration-dies-by-sigterm",
            ],
            Self::A2SeedAbsence => &["parent-sign-succeeds"],
            Self::A3CensusRevocation => &[
                "present-unkicked-reconnects",
                "watch-disabled-still-revoked",
                "kick-without-claims-update-reconnects",
                "signing-record-delete-is-local-absent",
                "census-read-removed-blocks-revocation-step-1",
            ],
            Self::A4DurabilityFanoutRekey => &[
                "withheld-census-key-denies-before-server",
                "delete-and-recreate-orphans-consumer",
            ],
            Self::A5TrustAndLink => &["different-spki-is-refused", "inbound-leaf-dial-is-blocked"],
            Self::A8Sentinel => &[
                "misrouted-reply-reports-down",
                "healthy-server-without-inbox-publish-is-denied",
                "stopped-server-with-inbox-publish-is-unavailable",
                "default-inbox-connects-then-subscribe-is-denied",
            ],
            Self::A9GrantConformance => &[
                "partial-token-wildcard-is-refused",
                "deny-entry-is-refused",
                "invalid-account-token-is-refused",
                "default-inbox-connects-then-subscribe-is-denied",
            ],
            Self::ColdStartHerd => &[
                "limiter-removed-exceeds-window",
                "burst-16-then-paced-16-per-second-exceeds-window",
            ],
        }
    }
}

pub const REQUIRED_ARMS: &[ArmId] = &[
    ArmId::A1SupervisedLifecycle,
    ArmId::A2SeedAbsence,
    ArmId::A3CensusRevocation,
    ArmId::A4DurabilityFanoutRekey,
    ArmId::A5TrustAndLink,
    ArmId::A8Sentinel,
    ArmId::A9GrantConformance,
    ArmId::ColdStartHerd,
];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FProvEvidence {
    pub account: String,
    pub stream_count: usize,
    pub census_bucket: String,
    pub durable_consumers: usize,
    pub declared_durable_consumers: usize,
    pub minted_credentials: usize,
    pub declared_credentials: usize,
    pub census_keys: usize,
    pub census_written_before_first_publish: bool,
}

impl FProvEvidence {
    pub fn validates(&self) -> bool {
        AccountNames::derive(&self.account)
            .is_ok_and(|account| self.stream_count == account.streams().all().len())
            && self.durable_consumers > 0
            && self.durable_consumers == self.declared_durable_consumers
            && self.minted_credentials > 0
            && self.minted_credentials == self.declared_credentials
            && self.census_keys == self.minted_credentials
            && self.census_written_before_first_publish
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkipRecord {
    pub prerequisite: String,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed: Option<String>,
}

impl SkipRecord {
    pub fn named(
        prerequisite: impl Into<String>,
        reason: impl Into<String>,
        observed: Option<String>,
    ) -> Result<Self, ReportError> {
        let prerequisite = prerequisite.into();
        let reason = reason.into();
        if prerequisite.trim().is_empty() || reason.trim().is_empty() {
            return Err(ReportError::UnnamedSkip);
        }
        Ok(Self {
            prerequisite,
            reason,
            observed,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ResultStatus {
    Passed,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArmResult {
    pub status: ResultStatus,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArmRecord {
    pub arm: ArmId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<ArmResult>,
    pub controls: BTreeMap<String, bool>,
    pub skips: Vec<SkipRecord>,
}

impl ArmRecord {
    fn new(arm: ArmId) -> Self {
        Self {
            arm,
            result: None,
            controls: BTreeMap::new(),
            skips: Vec::new(),
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RigReport {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub f_prov: Option<FProvEvidence>,
    pub arms: BTreeMap<ArmId, ArmRecord>,
}

impl RigReport {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_f_prov(&mut self, evidence: FProvEvidence) -> Result<(), ReportError> {
        if !evidence.validates() {
            return Err(ReportError::InvalidFProv);
        }
        self.f_prov = Some(evidence);
        Ok(())
    }

    pub fn record_result(
        &mut self,
        arm: ArmId,
        status: ResultStatus,
        detail: impl Into<String>,
        controls: impl IntoIterator<Item = (&'static str, bool)>,
    ) -> Result<(), ReportError> {
        if arm.requires_f_prov() && self.f_prov.is_none() {
            return Err(ReportError::ResultWithoutFProv { arm });
        }
        let detail = detail.into();
        let controls = controls
            .into_iter()
            .map(|(name, passed)| (name.to_owned(), passed))
            .collect::<BTreeMap<_, _>>();
        let expected = arm
            .declared_controls()
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<BTreeSet<_>>();
        let observed = controls.keys().cloned().collect::<BTreeSet<_>>();
        if observed != expected {
            return Err(ReportError::ControlSetMismatch {
                arm,
                missing: expected.difference(&observed).cloned().collect(),
                unexpected: observed.difference(&expected).cloned().collect(),
            });
        }
        if status == ResultStatus::Passed && controls.values().any(|passed| !passed) {
            return Err(ReportError::PassedWithFailingControl { arm });
        }
        let record = self.arms.entry(arm).or_insert_with(|| ArmRecord::new(arm));
        if record.result.is_some() {
            return Err(ReportError::DuplicateResult { arm });
        }
        record.result = Some(ArmResult { status, detail });
        record.controls = controls;
        Ok(())
    }

    pub fn record_skip(&mut self, arm: ArmId, skip: SkipRecord) {
        self.arms
            .entry(arm)
            .or_insert_with(|| ArmRecord::new(arm))
            .skips
            .push(skip);
    }

    pub fn validate(&self) -> Result<(), ReportError> {
        for arm in REQUIRED_ARMS {
            let Some(record) = self.arms.get(arm) else {
                return Err(ReportError::MissingArm { arm: *arm });
            };
            if record.result.is_none() && record.skips.is_empty() {
                return Err(ReportError::MissingDisposition { arm: *arm });
            }
            for skip in &record.skips {
                if skip.reason.trim().is_empty() || skip.prerequisite.trim().is_empty() {
                    return Err(ReportError::UnnamedSkip);
                }
            }
            if record.result.is_some() && arm.requires_f_prov() && self.f_prov.is_none() {
                return Err(ReportError::ResultWithoutFProv { arm: *arm });
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReportError {
    InvalidFProv,
    UnnamedSkip,
    ResultWithoutFProv {
        arm: ArmId,
    },
    MissingArm {
        arm: ArmId,
    },
    MissingDisposition {
        arm: ArmId,
    },
    DuplicateResult {
        arm: ArmId,
    },
    PassedWithFailingControl {
        arm: ArmId,
    },
    ControlSetMismatch {
        arm: ArmId,
        missing: Vec<String>,
        unexpected: Vec<String>,
    },
}

impl fmt::Display for ReportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFProv => write!(f, "F-PROV evidence is incomplete"),
            Self::UnnamedSkip => write!(f, "every skip requires a prerequisite and named reason"),
            Self::ResultWithoutFProv { arm } => {
                write!(f, "{} reported a result without F-PROV", arm.name())
            }
            Self::MissingArm { arm } => write!(f, "{} has no rig record", arm.name()),
            Self::MissingDisposition { arm } => {
                write!(f, "{} has neither a result nor a recorded skip", arm.name())
            }
            Self::DuplicateResult { arm } => {
                write!(f, "{} reported more than one result", arm.name())
            }
            Self::PassedWithFailingControl { arm } => {
                write!(f, "{} passed while a declared control failed", arm.name())
            }
            Self::ControlSetMismatch {
                arm,
                missing,
                unexpected,
            } => write!(
                f,
                "{} control set mismatch: missing {:?}, unexpected {:?}",
                arm.name(),
                missing,
                unexpected
            ),
        }
    }
}

impl Error for ReportError {}
