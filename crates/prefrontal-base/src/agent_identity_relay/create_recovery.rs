use super::{now, register_create_head, storage, IdentityRelay, RegistryOpError};
use prefrontal_core_store::{agent_identity_replica::DueIdentityCreate, AlfonsoCoreStore};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub(super) const CREATE_RECOVERY_BATCH: u32 = 8;
pub(super) const INITIAL_RETRY_MS: i64 = 5_000;
pub(super) const MAX_RETRY_MS: i64 = 5 * 60_000;

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum CreateRefusalCode {
    AgentHeldElsewhere,
    ResidenceChanged,
    AgentArchived,
    ProjectRootTooBroad,
    TransientStorageFailure,
}

impl CreateRefusalCode {
    fn as_str(self) -> &'static str {
        match self {
            Self::AgentHeldElsewhere => "agent_held_elsewhere",
            Self::ResidenceChanged => "residence_changed",
            Self::AgentArchived => "agent_archived",
            Self::ProjectRootTooBroad => "project_root_too_broad",
            Self::TransientStorageFailure => "transient_storage_failure",
        }
    }
}

#[derive(Deserialize, Serialize)]
pub(super) struct StoredCreateRefusal {
    code: CreateRefusalCode,
    message: String,
    detail: Option<Value>,
}

impl StoredCreateRefusal {
    fn into_error(self) -> RegistryOpError {
        let mut error = RegistryOpError::new(self.code.as_str(), self.message);
        error.detail = self.detail;
        error
    }
}

pub(super) enum CreateHeadError {
    Retryable(RegistryOpError),
    Refused(StoredCreateRefusal),
}

impl CreateHeadError {
    pub(super) fn refusal(
        code: CreateRefusalCode,
        message: impl Into<String>,
        detail: Option<Value>,
    ) -> Self {
        Self::Refused(StoredCreateRefusal {
            code,
            message: message.into(),
            detail,
        })
    }

    pub(super) fn frozen_fields(error: impl std::fmt::Display) -> Self {
        let error = storage(error);
        Self::refusal(
            CreateRefusalCode::TransientStorageFailure,
            error.message,
            None,
        )
    }

    pub(super) fn into_error(self) -> RegistryOpError {
        match self {
            Self::Retryable(error) => error,
            Self::Refused(refusal) => refusal.into_error(),
        }
    }
}

impl From<RegistryOpError> for CreateHeadError {
    fn from(error: RegistryOpError) -> Self {
        Self::Retryable(error)
    }
}

pub(super) fn saved_create_refusal(
    store: &AlfonsoCoreStore,
    key: &str,
) -> Result<Option<RegistryOpError>, RegistryOpError> {
    store
        .agent_identity_create_refusal(key)
        .map_err(storage)?
        .map(|receipt| {
            serde_json::from_value::<StoredCreateRefusal>(receipt)
                .map(StoredCreateRefusal::into_error)
                .map_err(storage)
        })
        .transpose()
}

/// Recover a bounded batch of replica-ready commits, without resending the
/// identity write or waiting for an unread ownership claim to become visible.
pub async fn recover_local_creates(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
) -> Result<usize, RegistryOpError> {
    recover_local_creates_with_clock(store, relay, now).await
}

pub(super) async fn recover_local_creates_with_clock(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    clock: impl Fn() -> i64,
) -> Result<usize, RegistryOpError> {
    // Test builds can open a store that predates the relay table.
    #[cfg(any(test, feature = "fault-seams"))]
    if !store.is_agent_identity_cut() {
        return Ok(0);
    }
    let pending = store
        .due_agent_identity_creates(clock(), CREATE_RECOVERY_BATCH)
        .map_err(storage)?;
    let mut count = 0;
    let mut first_error = None;
    for row in pending {
        match recover_one(store, relay, row, &clock).await {
            Ok(bound) => count += usize::from(bound),
            Err(error) => {
                first_error.get_or_insert(error);
            }
        }
    }
    if count > 0 {
        crate::scope_owner::scope_set_changed();
    }
    match first_error {
        Some(error) if count == 0 => Err(error),
        _ => Ok(count),
    }
}

async fn recover_one(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    row: DueIdentityCreate,
    clock: &impl Fn() -> i64,
) -> Result<bool, RegistryOpError> {
    let key = &row.request_key;
    let id = &row.agent_id;
    if row.live && row.is_head {
        match register_create_head(store, relay, key, id, None).await {
            Ok(()) => {}
            Err(CreateHeadError::Refused(refusal)) => {
                // The ownership check did not run on a residence conflict. Do
                // not try to bind here even if that residence has since cleared.
                let elsewhere = matches!(refusal.code, CreateRefusalCode::ResidenceChanged);
                let receipt = serde_json::to_value(&refusal).map_err(storage)?;
                store
                    .settle_agent_identity_create_refusal(key, elsewhere, &receipt, clock())
                    .map_err(storage)?;
                return Err(refusal.into_error());
            }
            Err(CreateHeadError::Retryable(error)) => {
                defer(store, key, clock())?;
                return Err(error);
            }
        }
    }
    let finished = if row.live {
        store
            .finish_agent_identity_create(key, id, clock())
            .map(|state| state == "bound")
    } else {
        store
            .close_agent_identity_relay(key, clock())
            .map(|()| false)
    };
    finished.map_err(storage).or_else(|error| {
        defer(store, key, clock())?;
        Err(error)
    })
}

fn defer(store: &AlfonsoCoreStore, key: &str, now: i64) -> Result<(), RegistryOpError> {
    store
        .defer_agent_identity_create_recovery(key, now, INITIAL_RETRY_MS, MAX_RETRY_MS)
        .map_err(storage)
}
