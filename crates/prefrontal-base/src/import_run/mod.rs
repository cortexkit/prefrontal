//! Durable driver for chat imports admitted by the desktop app.

mod driver;
mod identity;
mod policy;

#[cfg(test)]
mod tests;

use std::time::Duration;

use prefrontal_core_store::import_run::{
    FrozenAvatar, FrozenPick, FrozenProject, ImportBinding, ImportRow,
};
use rand_core::{OsRng, RngCore};
use serde::{Deserialize, Deserializer};
use serde_json::Value;

use crate::agent_registry_ops::{validate_avatar_shape, RegistryOpError};

pub use driver::Driver;
pub use policy::{can_retry_with_model, failed_model, failure_cause, failure_view, retry_row};

pub trait Sources: Send + Sync {
    fn now_ms(&self) -> i64;
    fn fill_random(&self, bytes: &mut [u8]);
}

pub struct SystemSources;

impl Sources for SystemSources {
    fn now_ms(&self) -> i64 {
        crate::clock::now_ms()
    }

    fn fill_random(&self, bytes: &mut [u8]) {
        OsRng.fill_bytes(bytes);
    }
}

fn random_hex(sources: &dyn Sources, size: usize) -> String {
    let mut bytes = vec![0; size];
    sources.fill_random(&mut bytes);
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AvatarInput {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default, deserialize_with = "deserialize_present")]
    genome: Option<String>,
    #[serde(default, deserialize_with = "deserialize_present")]
    version: Option<i64>,
}

fn deserialize_present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

impl AvatarInput {
    pub fn freeze(&self, sources: &dyn Sources) -> Result<FrozenAvatar, RegistryOpError> {
        freeze_avatar(sources, &self.kind, self.genome.as_deref(), self.version)
    }
}

/// Freeze the selected genome and its version so replays repeat the same write.
fn freeze_avatar(
    sources: &dyn Sources,
    avatar_type: &str,
    genome: Option<&str>,
    version: Option<i64>,
) -> Result<FrozenAvatar, RegistryOpError> {
    let genome = match genome {
        Some(genome) => {
            validate_avatar_shape(avatar_type, genome)?;
            genome.to_owned()
        }
        // Only the two legacy picks support local generation. Other picks must
        // supply their genome rather than having Prefrontal guess the layout.
        None => match avatar_type {
            "creature.classic" => random_hex(sources, 1024),
            "creature.wild" => random_hex(sources, 16_384),
            _ => {
                return Err(RegistryOpError::invalid(
                    "Send the genome with this avatar type. A genome is drawn here only for creature.classic and creature.wild.",
                ))
            }
        },
    };
    Ok(FrozenAvatar {
        avatar_type: avatar_type.into(),
        genome,
        version,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OwnerCall {
    Knowledge,
    Check,
    Prepare,
    ListSources,
    Install,
    CodeHistory,
    History,
    FirstView,
    Compose,
    Record,
    SyncBinding,
    HostStart,
    SessionAdopt,
    AwaitFirstSend,
    RegisterSession,
}

impl OwnerCall {
    /// Durable name used to retrieve a preceding call's raw success from `row.calls`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Knowledge => "knowledge",
            Self::Check => "check",
            Self::Prepare => "prepare",
            Self::ListSources => "import.list_sources",
            Self::Install => "install",
            Self::CodeHistory => "code_history",
            Self::History => "history",
            Self::FirstView => "first_view",
            Self::Compose => "compose",
            Self::Record => "record",
            Self::SyncBinding => "sync_binding",
            Self::HostStart => "harness.host_start",
            Self::SessionAdopt => "session.adopt",
            Self::AwaitFirstSend => "await_first_send",
            Self::RegisterSession => "agent.register_session",
        }
    }
}

pub struct OwnerRequest<'a> {
    pub call: OwnerCall,
    pub project: &'a FrozenProject,
    /// Absent for `Knowledge`, the project-level call.
    pub pick: Option<&'a FrozenPick>,
    pub row: &'a ImportRow,
    /// Stable for this call and attempt. Model Runner `Install` uses this as
    /// its `import_id`. Magic Context's `Knowledge`, `Check`, and `History`
    /// are keyless: use `row.import_id` in the body and omit `request_key`.
    pub request_key: &'a str,
    /// The attempted mark already existed before preparing this send.
    pub is_resend: bool,
}

#[derive(Debug)]
pub enum OwnerOutcome {
    Done {
        reply: Value,
        binding: Option<ImportBinding>,
    },
    Retry {
        code: String,
        retry_after: Option<Duration>,
        /// Raw `progress` object from a `running` reply, unvalidated because it
        /// comes from another module; never affects retry timing.
        progress: Option<Value>,
    },
    Stop {
        code: String,
        detail: Value,
    },
}

/// Keep owner diagnostics separate from the import's user-facing explanation.
pub fn detail_with_owner_message(detail: Value, message: Option<&str>) -> Value {
    let Some(message) = message else {
        return detail;
    };
    let mut fields = match detail {
        Value::Object(fields) => fields,
        Value::Null => Default::default(),
        other => serde_json::Map::from_iter([("owner_detail".into(), other)]),
    };
    let message = crate::text_bounds::truncate_utf8_bytes(message, 1024);
    fields.insert("owner_message".into(), Value::String(message.into()));
    Value::Object(fields)
}

/// Executes one import call outside the store writer. Use the frozen project
/// and pick, and the prerequisite replies in `row.calls`, to reproduce the
/// same body after a restart. `ListSources` reads all pages and returns the
/// matched source to persist before `Install`; map a listing refusal or
/// unknown operation to `owner_unavailable` and local match validation to
/// `not_found`, `unsupported`, or `source_ambiguous`.
/// Thalamus `Install` and `FirstView` use its management route; only `HostStart`
/// and `SessionAdopt` use the installed session's bind identity. Broca's
/// session name is already in the staged binding before `Install`.
///
/// Return `Done` with the raw success body (`null` for unit) and a binding only
/// for `Compose` (a clone of the staged binding with plan and plan identity).
/// Thalamus `Install` must include its bare `session_id_new` in the reply.
/// `Record` checks folder approval only; the driver atomically commits the
/// live binding and the record checkpoint afterwards. `SyncBinding` syncs
/// that committed binding to the daemon before any runner call. `AwaitFirstSend`
/// marks Broca as awaiting its first ordinary delivery; it does not send one.
///
/// Return `Retry` for `busy` and transport uncertainty. Return `Stop` for an
/// answered refusal with the owner's code and detail. Include any owner
/// message in the detail; the driver decides whether Try again is allowed
/// and whether it changes the key.
/// For example, return `Stop` with `already_adopted` unchanged; the driver
/// accepts it only on a `SessionAdopt` replay.
#[async_trait::async_trait]
pub trait Owners: Send + Sync {
    async fn call(&self, request: OwnerRequest<'_>) -> OwnerOutcome;

    /// Release a Thalamus preparation by ID. Both `{discarded: true}` and
    /// `{discarded: false}` are success; false means install already owns it.
    async fn discard(&self, prepare_id: &str) -> OwnerOutcome;
}
