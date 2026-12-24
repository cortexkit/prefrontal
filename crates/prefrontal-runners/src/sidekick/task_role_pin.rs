//! In-memory snapshots of role prompts, held stable across sidekick retries.
//!
//! Two caller-held pin lifetimes:
//! 1. Call units (e.g. one sidekick research call's planner and writer):
//!    Core holds a `CallPinGuard` for the life of the request, including cancellation.
//!    Remote call pins belong to the authenticated session and end at a
//!    one-hour abandoned-call backstop on the module cadence.
//! 2. Lane spawn units (`sidekick.lane.<lane>`):
//!    Keyed on the background task id (`bg_*`) carried on the task row.
//!    Caller-held under the background task id for the life of the lane.
//!    Never keyed on the parent mason session (which would prevent later lanes
//!    from picking up edits), never written to store, dies with task frame.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use crate::persona::role::launch::{WorkerRoleChoice, WorkerRoleSelection};
use crate::persona::role::pin::material::PinnedRoleMaterial;
use crate::persona::wire::{codes, WireError};

// ─────────────────────────────────────────────────────────────────────────────
// Call-Unit Pins (Caller-Held)
// ─────────────────────────────────────────────────────────────────────────────

const ABANDONED_CALL_MS: i64 = 60 * 60 * 1000;

/// Core dispatch assigns permission to use its generated call ID. An external
/// request's correlation selects a call ID, but does not prove ownership of it.
#[derive(Clone, Copy)]
pub enum CallPinAuthority<'a> {
    ExternalSession { session_id: &'a str },
    InternalCall { call_id: &'a str },
}

#[derive(PartialEq, Eq)]
enum CallOwner {
    Session(String),
    Core,
}

struct CallPins {
    owner: CallOwner,
    pins: HashMap<String, PinnedRoleMaterial>,
    worker_role: Option<WorkerRoleChoice>,
}
prefrontal_core::held_bytes!(CallPins { pins });

static CALL_PINS: OnceLock<Mutex<HashMap<String, CallPins>>> = OnceLock::new();

fn owner(
    authority: CallPinAuthority<'_>,
    call_id: &str,
) -> Result<CallOwner, crate::persona::wire::WireError> {
    use crate::persona::wire::{codes, WireError};
    match authority {
        CallPinAuthority::ExternalSession { session_id } if !session_id.is_empty() => {
            Ok(CallOwner::Session(session_id.to_owned()))
        }
        CallPinAuthority::InternalCall {
            call_id: authorized,
        } if authorized == call_id => Ok(CallOwner::Core),
        _ => Err(WireError::new(
            codes::PERSONA_ROLE_PIN_FORBIDDEN,
            "call pin authority does not belong to this call",
        )),
    }
}

fn check_owner(
    pins: Option<&CallPins>,
    owner: &CallOwner,
) -> Result<(), crate::persona::wire::WireError> {
    if pins.is_some_and(|pins| &pins.owner != owner)
        || (pins.is_none() && *owner == CallOwner::Core)
    {
        return Err(crate::persona::wire::WireError::new(
            crate::persona::wire::codes::PERSONA_ROLE_PIN_FORBIDDEN,
            "call pin belongs to another caller or the core call has ended",
        ));
    }
    Ok(())
}

/// Check ownership before reading a saved role prompt or its cached wire response,
/// so neither lookup can disclose another caller's material.
/// The caller holds the dispatch-unit lock through lookup and publication.
pub fn authorize_call_pin(
    authority: CallPinAuthority<'_>,
    call_id: &str,
) -> Result<(), crate::persona::wire::WireError> {
    let owner = owner(authority, call_id)?;
    let map = prefrontal_core::held_memory::once("persona.call_pins", &CALL_PINS)
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    check_owner(map.get(call_id), &owner)
}

/// Return a saved role prompt only when the remote call belongs to this session.
pub fn get_call_pin(session_id: &str, call_id: &str, role_id: &str) -> Option<PinnedRoleMaterial> {
    get_authorized_call_pin(
        CallPinAuthority::ExternalSession { session_id },
        call_id,
        role_id,
    )
}

pub fn get_authorized_call_pin(
    authority: CallPinAuthority<'_>,
    call_id: &str,
    role_id: &str,
) -> Option<PinnedRoleMaterial> {
    let owner = owner(authority, call_id).ok()?;
    prefrontal_core::held_memory::once("persona.call_pins", &CALL_PINS)
        .lock()
        .ok()?
        .get(call_id)
        .filter(|pins| pins.owner == owner)?
        .pins
        .get(role_id)
        .cloned()
}

pub fn set_call_pin(
    authority: CallPinAuthority<'_>,
    call_id: &str,
    role_id: &str,
    material: PinnedRoleMaterial,
) -> Result<(), crate::persona::wire::WireError> {
    let owner = owner(authority, call_id)?;
    let mut map = prefrontal_core::held_memory::once("persona.call_pins", &CALL_PINS)
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    check_owner(map.get(call_id), &owner)?;
    map.entry(call_id.to_owned())
        .or_insert_with(|| CallPins {
            owner,
            pins: HashMap::new(),
            worker_role: None,
        })
        .pins
        .insert(role_id.to_owned(), material);
    Ok(())
}

fn drop_call_pin(
    authority: CallPinAuthority<'_>,
    call_id: &str,
) -> Result<(), crate::persona::wire::WireError> {
    let owner = owner(authority, call_id)?;
    let lock = crate::persona::role::pin::store::dispatch_unit_lock(&format!("call:{call_id}"));
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    let mut map = prefrontal_core::held_memory::once("persona.call_pins", &CALL_PINS)
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    check_owner(map.get(call_id), &owner)?;
    map.remove(call_id);
    // The served-material short-circuit is keyed on the same unit; without this the
    // process-global cache grows by one entry per call for the daemon's lifetime.
    crate::persona::role::forget_served_dispatch_unit(&format!("call:{call_id}"));
    Ok(())
}

/// Drop a remote session's call pins; tests use it to clean up seeded pins.
/// Production remote pins end at the one-hour abandoned-call backstop.
#[cfg(test)]
fn release_call_pin(
    session_id: &str,
    call_id: &str,
) -> Result<(), crate::persona::wire::WireError> {
    drop_call_pin(CallPinAuthority::ExternalSession { session_id }, call_id)
}

/// Clears saved role prompts and cached responses when the core request's scope
/// ends, including when its async future is dropped before returning.
#[derive(Debug)]
pub struct CallPinGuard {
    call_id: String,
    registered: bool,
}

impl CallPinGuard {
    pub fn new(call_id: impl Into<String>) -> Self {
        let call_id = call_id.into();
        let lock = crate::persona::role::pin::store::dispatch_unit_lock(&format!("call:{call_id}"));
        let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut map = prefrontal_core::held_memory::once("persona.call_pins", &CALL_PINS)
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let registered =
            if let std::collections::hash_map::Entry::Vacant(entry) = map.entry(call_id.clone()) {
                entry.insert(CallPins {
                    owner: CallOwner::Core,
                    pins: HashMap::new(),
                    worker_role: None,
                });
                true
            } else {
                false
            };
        Self {
            call_id,
            registered,
        }
    }

    /// Record the choice before a call starts any lane, including built-in lanes.
    pub fn admit_worker_role(&self, choice: WorkerRoleChoice) -> Result<(), WireError> {
        if !self.registered {
            return Err(worker_pin_missing());
        }
        let mut map = prefrontal_core::held_memory::once("persona.call_pins", &CALL_PINS)
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let pins = map.get_mut(&self.call_id).ok_or_else(worker_pin_missing)?;
        if pins.worker_role.is_some() {
            return Err(worker_pin_missing());
        }
        pins.worker_role = Some(choice);
        Ok(())
    }
}

fn worker_pin_missing() -> WireError {
    WireError::new(
        codes::PERSONA_ROLE_PIN_FORBIDDEN,
        "call pin belongs to another caller or the core call has ended",
    )
}

/// Check the recorded source against current catalog state without waiting for
/// readiness again. Serialize replacement with built-in material lookup so a
/// new choice cannot inherit an old lane's saved prompt.
pub fn check_call_worker_role(
    call_id: &str,
    check: impl FnOnce(&WorkerRoleChoice) -> Result<WorkerRoleSelection, WireError>,
) -> Result<WorkerRoleSelection, WireError> {
    let unit = format!("call:{call_id}");
    let lock = crate::persona::role::pin::store::dispatch_unit_lock(&unit);
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    let mut map = prefrontal_core::held_memory::once("persona.call_pins", &CALL_PINS)
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let pins = map
        .get_mut(call_id)
        .filter(|pins| pins.owner == CallOwner::Core)
        .ok_or_else(worker_pin_missing)?;
    let selection = check(pins.worker_role.as_ref().ok_or_else(worker_pin_missing)?)?;
    if selection.reselected {
        pins.worker_role = Some(selection.choice.clone());
        pins.pins.clear();
        crate::persona::role::forget_served_dispatch_unit(&unit);
    }
    Ok(selection)
}

impl Drop for CallPinGuard {
    fn drop(&mut self) {
        if !self.registered {
            return;
        }
        let _ = drop_call_pin(
            CallPinAuthority::InternalCall {
                call_id: &self.call_id,
            },
            &self.call_id,
        );
    }
}

/// Reap abandoned remote calls and their served-material entries after one hour.
pub fn reap_abandoned_call_pins(now_ms: i64) -> usize {
    let expired: Vec<_> = {
        let map = prefrontal_core::held_memory::once("persona.call_pins", &CALL_PINS)
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        map.iter()
            .filter(|(_, pins)| {
                pins.owner != CallOwner::Core
                    && pins
                        .pins
                        .values()
                        .all(|pin| now_ms.saturating_sub(pin.pinned_at) > ABANDONED_CALL_MS)
            })
            .map(|(id, _)| id.clone())
            .collect()
    };
    let mut reaped = 0;
    for call_id in expired {
        let unit = format!("call:{call_id}");
        let lock = crate::persona::role::pin::store::dispatch_unit_lock(&unit);
        let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut map = prefrontal_core::held_memory::once("persona.call_pins", &CALL_PINS)
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        // A concurrent material request may have saved a newer role prompt after
        // the expiry scan. Check again while holding the same lock as dispatch.
        if map.get(&call_id).is_some_and(|pins| {
            pins.owner != CallOwner::Core
                && pins
                    .pins
                    .values()
                    .all(|pin| now_ms.saturating_sub(pin.pinned_at) > ABANDONED_CALL_MS)
        }) {
            map.remove(&call_id);
            crate::persona::role::forget_served_dispatch_unit(&unit);
            reaped += 1;
        }
    }
    reaped
}

/// Clear call pins (for test isolation).
pub fn clear_call_pins() {
    if let Ok(mut map) = prefrontal_core::held_memory::once("persona.call_pins", &CALL_PINS).lock()
    {
        map.clear();
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Lane Spawn Pins (Caller-Held under bg_* task id)
// ─────────────────────────────────────────────────────────────────────────────

static LANE_PINS: OnceLock<Mutex<HashMap<(String, String), PinnedRoleMaterial>>> = OnceLock::new();

/// Clear lane pins in memory (for test isolation).
pub fn clear_lane_pins() {
    if let Ok(mut map) = prefrontal_core::held_memory::once("persona.lane_pins", &LANE_PINS).lock()
    {
        map.clear();
    }
}

/// Retrieve caller-held lane pin keyed strictly on background task id (`bg_*`).
pub fn get_lane_pin(bg_task_id: &str, role_id: &str) -> Option<PinnedRoleMaterial> {
    prefrontal_core::held_memory::once("persona.lane_pins", &LANE_PINS)
        .lock()
        .ok()?
        .get(&(bg_task_id.to_string(), role_id.to_string()))
        .cloned()
}

/// Record caller-held lane pin keyed strictly on background task id (`bg_*`).
pub fn set_lane_pin(bg_task_id: &str, role_id: &str, material: PinnedRoleMaterial) {
    if let Ok(mut map) = prefrontal_core::held_memory::once("persona.lane_pins", &LANE_PINS).lock()
    {
        map.insert((bg_task_id.to_string(), role_id.to_string()), material);
    }
}

/// Remove lane pin when task frame completes.
pub fn drop_lane_pin(bg_task_id: &str) {
    let lock = crate::persona::role::pin::store::dispatch_unit_lock(&format!("lane:{bg_task_id}"));
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    if let Ok(mut map) = prefrontal_core::held_memory::once("persona.lane_pins", &LANE_PINS).lock()
    {
        map.retain(|(task_id, _), _| task_id != bg_task_id);
    }
    crate::persona::role::forget_served_dispatch_unit(&format!("lane:{bg_task_id}"));
}

/// Scope guard that releases a caller-held lane pin on every return path.
pub struct LanePinGuard {
    background_task_id: String,
}

impl LanePinGuard {
    pub fn new(background_task_id: impl Into<String>) -> Self {
        Self {
            background_task_id: background_task_id.into(),
        }
    }
}

impl Drop for LanePinGuard {
    fn drop(&mut self) {
        drop_lane_pin(&self.background_task_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pin(at: i64) -> PinnedRoleMaterial {
        PinnedRoleMaterial::new(
            "sidekick.explore",
            "source",
            "test",
            "context",
            "contract",
            "digest",
            "bytes",
            at,
        )
    }

    fn seed_remote(id: &str, material: PinnedRoleMaterial) {
        set_call_pin(
            CallPinAuthority::ExternalSession {
                session_id: "owner",
            },
            id,
            "sidekick.explore",
            material,
        )
        .unwrap();
    }

    #[test]
    fn sidekick_live_call_guard_releases_material_on_success_and_failure() {
        for fail in [false, true] {
            let id = if fail {
                "call_guard_failure"
            } else {
                "call_guard_success"
            };
            let authority = CallPinAuthority::InternalCall { call_id: id };
            let run = || -> Result<(), ()> {
                let _guard = CallPinGuard::new(id);
                set_call_pin(authority, id, "sidekick.explore", pin(100)).unwrap();
                crate::persona::role::record_served_dispatch_material(
                    &format!("call:{id}"),
                    "sidekick.explore",
                    serde_json::json!({"bytes_utf8":"cached"}),
                );
                assert!(get_authorized_call_pin(authority, id, "sidekick.explore").is_some());
                assert!(crate::persona::role::get_served_dispatch_material(
                    &format!("call:{id}"),
                    "sidekick.explore"
                )
                .is_some());
                if fail {
                    return Err(());
                }
                Ok(())
            };
            assert_eq!(run().is_err(), fail);
            assert!(get_authorized_call_pin(authority, id, "sidekick.explore").is_none());
            assert!(crate::persona::role::get_served_dispatch_material(
                &format!("call:{id}"),
                "sidekick.explore"
            )
            .is_none());
        }
    }

    #[test]
    fn sidekick_worker_call_freezes_roles_across_lanes_and_rebinds_before_rendering() {
        use crate::catalog_generation::{CatalogPin, PackageKind};
        use crate::persona::role::contract::workers::worker_contract;
        use crate::persona::role::launch::{select, CatalogRoleLaunch, WorkerRoleSource};

        let contract = worker_contract("prefrontal/reader@1").unwrap();
        let (computer, delegate) = ("@example/computer", "@example/delegate");
        let make_pin = |name: &str| CatalogPin {
            incarnation: None,
            name: name.into(),
            version: "1.0.0".into(),
            kind: PackageKind::Role,
            manifest_sha256: name.into(),
            archive_sha256: String::new(),
            github: None,
            publisher_fingerprint: String::new(),
            publisher: None,
            root: false,
        };
        let a = make_pin(computer);
        let b = make_pin(delegate);
        let persona = Some(("agent-alfonso", &b));
        let id = "call_worker_catalog_freeze";
        let guard = CallPinGuard::new(id);
        let initial = select(contract, None, Some(&a), None, None);
        guard.admit_worker_role(initial.choice.clone()).unwrap();

        for role in &contract.builtin_roles[..2] {
            let selected = check_call_worker_role(id, |frozen| {
                Ok(select(contract, persona, Some(&a), Some(frozen), persona))
            })
            .unwrap();
            assert_eq!(selected.choice, initial.choice);
            let rendered = CatalogRoleLaunch::new(
                &selected,
                a.clone(),
                vec!["code.read/v1".into()],
                "A {{ lane }}".into(),
            )
            .render(
                role.id,
                role.result_channels[0],
                &serde_json::json!({}),
                None,
                |_| vec![("read".into(), ())],
                |_| (),
            )
            .unwrap();
            assert!(rendered
                .material
                .fixed_prefix()
                .starts_with(&format!("A {}\n\n", role.lane.unwrap())));
        }

        let unit = format!("call:{id}");
        let authority = CallPinAuthority::InternalCall { call_id: id };
        set_call_pin(authority, id, "sidekick.explore", pin(100)).unwrap();
        crate::persona::role::record_served_dispatch_material(
            &unit,
            "sidekick.explore",
            serde_json::json!({"bytes_utf8":"old"}),
        );
        let selected = check_call_worker_role(id, |frozen| {
            Ok(select(contract, persona, None, Some(frozen), persona))
        })
        .unwrap();
        assert!(selected.reselected);
        assert_eq!(selected.choice.source, WorkerRoleSource::Persona);
        assert!(get_authorized_call_pin(authority, id, "sidekick.explore").is_none());
        assert!(
            crate::persona::role::get_served_dispatch_material(&unit, "sidekick.explore").is_none()
        );
        // The next task must read the choice that replaced the removed pin,
        // even if the original computer-wide role is installed again.
        let later = check_call_worker_role(id, |frozen| {
            assert_eq!(frozen, &selected.choice);
            Ok(select(contract, persona, Some(&a), Some(frozen), persona))
        })
        .unwrap();
        assert_eq!(later.choice, selected.choice);
        assert!(!later.reselected);
        drop(guard);
        assert!(check_call_worker_role(id, |_| panic!("ended calls cannot reselect")).is_err());
    }

    #[test]
    fn sidekick_worker_call_keeps_one_builtin_choice_for_mixed_lanes() {
        use crate::persona::role::contract::workers::worker_contract;
        use crate::persona::role::launch::select;

        let contract = worker_contract("prefrontal/reader@1").unwrap();
        let builtin = select(contract, None, None, None, None);
        assert_eq!(builtin.choice.id, "builtin:sidekick");
        let installed = crate::catalog_generation::CatalogPin {
            incarnation: None,
            name: "@example/later".into(),
            version: "1.0.0".into(),
            kind: crate::catalog_generation::PackageKind::Role,
            manifest_sha256: "later".into(),
            archive_sha256: String::new(),
            github: None,
            publisher_fingerprint: String::new(),
            publisher: None,
            root: false,
        };
        let id = "call_worker_builtin_freeze";
        let guard = CallPinGuard::new(id);
        guard.admit_worker_role(builtin.choice.clone()).unwrap();
        for role in ["sidekick.map", "sidekick.explore", "sidekick.reader"] {
            let selected = check_call_worker_role(id, |frozen| {
                Ok(select(contract, None, Some(&installed), Some(frozen), None))
            })
            .unwrap();
            assert_eq!(selected.choice, builtin.choice, "{role}");
            assert!(selected.pin.is_none(), "{role}");
            let authority = CallPinAuthority::InternalCall { call_id: id };
            assert!(get_authorized_call_pin(authority, id, role).is_none());
            set_call_pin(authority, id, role, pin(100)).unwrap();
        }
    }

    #[test]
    fn sidekick_call_authority_is_scoped_to_exact_unit_and_owner() {
        let id = "call_core_authority";
        let core = CallPinAuthority::InternalCall { call_id: id };
        let _guard = CallPinGuard::new(id);
        set_call_pin(core, id, "sidekick.explore", pin(100)).unwrap();
        assert!(authorize_call_pin(core, id).is_ok());
        assert_eq!(
            authorize_call_pin(core, "another_call").unwrap_err().code,
            crate::persona::wire::codes::PERSONA_ROLE_PIN_FORBIDDEN
        );
        assert_eq!(
            authorize_call_pin(
                CallPinAuthority::ExternalSession {
                    session_id: "role-dispatch"
                },
                id
            )
            .unwrap_err()
            .code,
            crate::persona::wire::codes::PERSONA_ROLE_PIN_FORBIDDEN
        );
        assert!(get_call_pin("role-dispatch", id, "sidekick.explore").is_none());
        assert!(release_call_pin("role-dispatch", id).is_err());
        assert!(get_authorized_call_pin(core, id, "sidekick.explore").is_some());
    }

    #[test]
    fn sidekick_ended_internal_call_cannot_recreate_pins() {
        let id = "call_ended_core";
        let authority = CallPinAuthority::InternalCall { call_id: id };
        let guard = CallPinGuard::new(id);
        assert!(authorize_call_pin(authority, id).is_ok());
        drop(guard);
        // Aborted reader tasks may finish a synchronous dispatch after cancellation.
        // They must not recreate a request's material once its owner has released it.
        assert_eq!(
            authorize_call_pin(authority, id).unwrap_err().code,
            crate::persona::wire::codes::PERSONA_ROLE_PIN_FORBIDDEN
        );
        assert_eq!(
            set_call_pin(authority, id, "sidekick.explore", pin(100))
                .unwrap_err()
                .code,
            crate::persona::wire::codes::PERSONA_ROLE_PIN_FORBIDDEN
        );
        assert!(get_authorized_call_pin(authority, id, "sidekick.explore").is_none());
    }

    #[test]
    fn sidekick_reaper_expires_abandoned_calls_but_keeps_one_hour_boundary() {
        let now = 10_000_000;
        seed_remote("expired", pin(now - ABANDONED_CALL_MS - 1));
        seed_remote("boundary", pin(now - ABANDONED_CALL_MS));
        seed_remote("fresh", pin(now));
        let _core_guard = CallPinGuard::new("active_core");
        let core = CallPinAuthority::InternalCall {
            call_id: "active_core",
        };
        set_call_pin(
            core,
            "active_core",
            "sidekick.explore",
            pin(now - ABANDONED_CALL_MS - 1),
        )
        .unwrap();
        crate::persona::role::record_served_dispatch_material(
            "call:expired",
            "sidekick.explore",
            serde_json::json!({"bytes_utf8": "cached"}),
        );
        reap_abandoned_call_pins(now);
        assert!(get_call_pin("owner", "expired", "sidekick.explore").is_none());
        assert!(crate::persona::role::get_served_dispatch_material(
            "call:expired",
            "sidekick.explore"
        )
        .is_none());
        assert!(get_call_pin("owner", "boundary", "sidekick.explore").is_some());
        assert!(get_call_pin("owner", "fresh", "sidekick.explore").is_some());
        assert!(get_authorized_call_pin(core, "active_core", "sidekick.explore").is_some());
        release_call_pin("owner", "boundary").unwrap();
        release_call_pin("owner", "fresh").unwrap();
    }
}
