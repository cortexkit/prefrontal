//! Keeps the list Agents and Projects has of each Fonso's sealed parts up to
//! date, so that a move or an archive takes them along.
//!
//! The store decides whose list has to go out
//! (`prefrontal_core_store::sealed_part_registration`), and `follow` sends it
//! after a harness switch or a deleted part, and after the start. Where nothing
//! changed nothing is sent. A failed call is repeated with growing pauses. The
//! call sets the whole list, so repeating one whose answer was lost is safe.

use std::time::Duration;

use prefrontal_core_store::{
    sealed_part_registration::{KeptPart, PartsToRegister},
    AlfonsoCoreStore, CoreStoreError,
};
use serde::{Deserialize, Serialize};
use subc_client_rs::CatalogList;
use subc_protocol::ErrorBody;
use tokio::sync::Notify;

use crate::entorhinal_sessions::{Envelope, SessionService, ENTORHINAL_MODULE_ID};
use crate::llm_runner_consumer::{MODULE_ID, THALAMUS_MODULE_ID};
use crate::runner_session_release::retry_delay_ms;

pub const SET_DATA_REFS: &str = "agent.set_data_refs";
/// What Agents and Projects declares when it serves [`SET_DATA_REFS`].
pub const CAPABILITY: &str = "agent-data-refs/v1";

/// The kinds of sealed parts, one for each module that writes them, as contract
/// §9.31.7 of `cortexkit-role-llm-runner` names them. From version 0.10.78 on
/// the crate has them as `sealed::part_ref_kinds`, to use instead of these.
mod part_ref_kinds {
    pub const BROCA: &str = "broca-sealed-part";
    pub const THALAMUS: &str = "thalamus-sealed-part";
}

const FIRST_RETRY_MS: i64 = 1_000;
/// How often the store is asked for work. Only this finds a retry that is due
/// or a Fonso that arrived; it sends nothing when there is none.
const LOOK_EVERY: Duration = Duration::from_secs(30);

static CHANGED: Notify = Notify::const_new();

/// The parts of a Fonso's chat changed, so its list may have to go out. Call it
/// after the change is saved.
pub fn changed() {
    CHANGED.notify_one();
}

pub fn advertised(catalog: &CatalogList) -> bool {
    catalog.modules.iter().any(|module| {
        module.module_id == ENTORHINAL_MODULE_ID
            && crate::catalog_follower::catalog_entry_is_present(module)
            && module.capabilities.as_ref().is_some_and(|capabilities| {
                capabilities.provides.iter().any(|name| name == CAPABILITY)
            })
    })
}

/// Names one piece of a Fonso's data that no session runs.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct DataRef {
    pub ref_kind: String,
    pub r#ref: String,
}

#[derive(Serialize)]
struct SetDataRefs<'a> {
    agent_id: &'a str,
    refs: &'a [DataRef],
}

#[derive(Deserialize)]
struct DataRefsSet {
    agent_id: String,
    changed: bool,
    count: usize,
}

/// Set the Fonso's whole list. The answer says whether that changed anything.
pub async fn set_data_refs(
    service: &dyn SessionService,
    agent_id: &str,
    refs: &[DataRef],
) -> Result<bool, ErrorBody> {
    let params = serde_json::to_value(SetDataRefs { agent_id, refs })
        .expect("a list of data references serializes");
    let bytes = service.call(SET_DATA_REFS, params).await?;
    let invalid = |reason: String| ErrorBody::new("invalid_reply", reason);
    let reply = serde_json::from_slice::<Envelope<DataRefsSet>>(&bytes)
        .map_err(|error| invalid(error.to_string()))?
        .result;
    if reply.agent_id != agent_id || reply.count != refs.len() {
        return Err(invalid(format!(
            "sent {} references for {agent_id}, answered {} for {}",
            refs.len(),
            reply.count,
            reply.agent_id
        )));
    }
    Ok(reply.changed)
}

fn data_ref(part: &KeptPart) -> Option<DataRef> {
    // A runner names its store after its module.
    let ref_kind = match part.store.as_str() {
        MODULE_ID => part_ref_kinds::BROCA,
        THALAMUS_MODULE_ID => part_ref_kinds::THALAMUS,
        _ => return None,
    };
    Some(DataRef {
        ref_kind: ref_kind.into(),
        r#ref: part.locator.clone(),
    })
}

/// The list as it goes out. A part that can't be named stops the whole list:
/// a move that counted on a shorter one would lose the part's messages.
fn data_refs(parts: Option<&[KeptPart]>) -> Result<Vec<DataRef>, ErrorBody> {
    parts
        .ok_or_else(|| {
            ErrorBody::new(
                "sealed_parts_unreadable",
                "the record of where the older messages are can't be read",
            )
        })?
        .iter()
        .map(|part| {
            data_ref(part).ok_or_else(|| {
                ErrorBody::new(
                    "unknown_sealed_store",
                    format!("no kind of data is known for the store {}", part.store),
                )
            })
        })
        .collect()
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RegistrationPass {
    pub registered: usize,
    pub deferred: usize,
    /// Refused in a way that repeating can't change.
    pub stopped: usize,
}

/// Sends the lists that are due, as long as Agents and Projects takes them.
#[derive(Default)]
pub struct Registrar {
    served: bool,
}

impl Registrar {
    pub async fn run_pass(
        &mut self,
        store: &AlfonsoCoreStore,
        service: &dyn SessionService,
        now: i64,
    ) -> RegistrationPass {
        self.try_pass(store, service, now)
            .await
            .unwrap_or_else(|error| {
                tracing::warn!(%error, "could not read or save which sealed parts Agents and Projects knows; the next pass tries again");
                RegistrationPass::default()
            })
    }

    async fn try_pass(
        &mut self,
        store: &AlfonsoCoreStore,
        service: &dyn SessionService,
        now: i64,
    ) -> Result<RegistrationPass, CoreStoreError> {
        let mut pass = RegistrationPass::default();
        // Pauses are ignored here, because they end when the module comes back.
        if store.sealed_parts_to_register(i64::MAX)?.is_empty() {
            return Ok(pass);
        }
        if !service.data_refs_advertised().await {
            self.served = false;
            return Ok(pass);
        }
        if !self.served {
            store.retry_sealed_parts_registrations_now()?;
            self.served = true;
        }
        for work in store.sealed_parts_to_register(now)? {
            register(store, service, work, now, &mut pass).await?;
        }
        Ok(pass)
    }
}

async fn register(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    work: PartsToRegister,
    now: i64,
    pass: &mut RegistrationPass,
) -> Result<(), CoreStoreError> {
    let agent = &work.agent_id;
    let parts = work.parts.as_deref();
    let answer = match data_refs(parts) {
        Ok(refs) => set_data_refs(service, agent, &refs).await,
        Err(error) => Err(error),
    };
    let parts = parts.unwrap_or_default();
    let error = match answer {
        Ok(_) => {
            store.record_sealed_parts_registered(agent, parts)?;
            pass.registered += 1;
            return Ok(());
        }
        Err(error) => error,
    };
    let code = error.code.as_str();
    let new_code = work.last_error.as_deref() != Some(code);
    match code {
        // Whoever holds the Fonso sends its list. An arrival starts it again here.
        "agent_held_elsewhere" => {}
        "unknown_agent" if new_code => {
            tracing::warn!(
                agent_id = agent,
                "Agents and Projects doesn't know this Fonso, so its sealed parts aren't registered"
            );
        }
        "unknown_agent" => {}
        _ => {
            // Both pass by themselves.
            let expected = matches!(code, "move_in_progress" | "hub_not_ready");
            if new_code && !expected {
                tracing::warn!(agent_id = agent, code, message = %error.message, "registering a Fonso's sealed parts failed; retrying with backoff");
            }
            let next = now.saturating_add(retry_delay_ms(FIRST_RETRY_MS, work.attempts));
            store.defer_sealed_parts_registration(agent, code, next)?;
            pass.deferred += 1;
            return Ok(());
        }
    }
    store.record_sealed_parts_refused(agent, parts, code)?;
    pass.stopped += 1;
    Ok(())
}

/// Run until the caller drops it.
pub async fn follow(store: &AlfonsoCoreStore, service: &dyn SessionService) {
    let mut registrar = Registrar::default();
    let mut look = tokio::time::interval(LOOK_EVERY);
    look.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = look.tick() => {}
            _ = CHANGED.notified() => {}
        }
        registrar
            .run_pass(store, service, crate::clock::now_ms())
            .await;
    }
}

#[cfg(test)]
#[path = "sealed_part_registration_tests.rs"]
mod tests;
