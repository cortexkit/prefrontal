//! Pin core's handling of routing's captured concurrency-cap refusals and panel
//! shortfalls (`test-vectors/route-concurrency-full-v1`, routing tags v1.2/v1.3).

use super::*;
#[cfg(test)]
use sha2::{Digest, Sha256};
#[cfg(test)]
use std::collections::BTreeSet;

pub const NOW: i64 = 1_800_000_048_000;
pub const RESET: i64 = 1_800_000_060_000;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/route-concurrency-full-v1")
}

pub fn refusal(name: &str) -> Refusal {
    serde_json::from_slice(&std::fs::read(root().join(format!("{name}.reply.json"))).unwrap())
        .unwrap()
}

pub fn selection_error() -> String {
    v1_select_refusal_error(&refusal("select"))
}

pub fn module_error(name: &str) -> RoutingCallError {
    let refusal = refusal(name);
    RoutingCallError::Module {
        code: refusal.code.to_string(),
        message: refusal.message,
        detail: Some(serde_json::to_value(refusal.detail).unwrap()),
    }
}

// Routing records an account Error frame, not a runner event. Keep any wrapper
// explicit so these tests do not claim to pin Broca's not-yet-captured bytes.
pub fn account_detail() -> Value {
    serde_json::to_value(refusal("account-for").detail).unwrap()
}

#[cfg(test)]
#[test]
fn concurrency_full_manifest_and_members_are_upstream_bytes() {
    let manifest = std::fs::read(root().join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "6f4acd2be8d217df828c28d94f9a68b8328c1907d8bf02e3aa2d49bf2568c68b"
    );
    let mut expected = BTreeSet::new();
    for line in std::str::from_utf8(&manifest).unwrap().lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        assert_eq!(
            format!(
                "{:x}",
                Sha256::digest(std::fs::read(root().join(name)).unwrap())
            ),
            digest,
            "{name}"
        );
        assert!(expected.insert(name.to_owned()));
    }
    assert_eq!(expected.len(), 13);
    let actual: BTreeSet<_> = std::fs::read_dir(root())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name != "SHA256SUMS" && name != "README.core.md")
        .collect();
    assert_eq!(actual, expected);
}

#[cfg(test)]
#[test]
fn concurrency_full_real_requests_and_refusals_decode_without_envelopes() {
    for (name, method) in [
        ("select", "route.select"),
        ("account-for", "route.account_for"),
    ] {
        let request: Value = serde_json::from_slice(
            &std::fs::read(root().join(format!("{name}.request.json"))).unwrap(),
        )
        .unwrap();
        assert_eq!(request["method"], method);
        assert!(request["params"].is_object());
        let refusal = refusal(name);
        assert_eq!(refusal.code, RefusalCode::NoRoute);
        assert_eq!(refusal.detail["reason"], "concurrency_full");
        assert_eq!(refusal.detail["reset_at_ms"], RESET);
        assert_eq!(refusal.wait_until_ms(), Some(RESET as u64));
        let body = serde_json::to_value(&refusal).unwrap();
        assert!(body.get("result").is_none());
        assert!(body.get("error").is_none());
        assert!(body.get("is_wait").is_none());
    }
    let request: Value =
        serde_json::from_slice(&std::fs::read(root().join("select.request.json")).unwrap())
            .unwrap();
    cortexkit_role_routing::select::parse_select_request_serving(
        &request["params"],
        cortexkit_role_routing::capabilities::KNOWN,
    )
    .unwrap();
    assert_eq!(request["params"]["consumer"], "mason");
    assert_eq!(
        refusal("account-for").message,
        "no account admitted: concurrency_full"
    );
    assert_eq!(
        v1_select_refusal(&selection_error()).unwrap(),
        refusal("select")
    );
    for name in ["panel-all-full", "panel-partial"] {
        let request: Value = serde_json::from_slice(
            &std::fs::read(root().join(format!("{name}.request.json"))).unwrap(),
        )
        .unwrap();
        assert_eq!(request["method"], "route.select_panel");
        assert_eq!(
            request["params"]["consumer"],
            format!("{}.athena", prefrontal_core::LEGACY_MODULE_ID)
        );
        let shortfall = panel_reply_shortfall(name);
        assert_eq!(shortfall["code"], "size_reduced");
        for cause in shortfall["detail"]["causes"].as_array().unwrap() {
            assert_eq!(cause["reason"], "no_route");
            assert_eq!(cause["reset_at_ms"], RESET);
            assert_eq!(cause["detail"]["detail"]["reason"], "concurrency_full");
        }
    }
    assert_eq!(
        panel_reply("panel-all-full")["result"]["seats"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        panel_reply("panel-partial")["result"]["seats"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[cfg(test)]
#[test]
fn concurrency_full_captured_replacement_is_an_unseated_panel_reply() {
    use cortexkit_role_routing::panel::{PanelReplacement, ReplacementCause};
    let request: Value = serde_json::from_slice(
        &std::fs::read(root().join("replace-all-full.request.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(request["method"], "route.select_panel");
    let request =
        cortexkit_role_routing::panel::parse_panel_replacement_request(&request["params"]).unwrap();
    let bytes = std::fs::read(root().join("replace-all-full.reply.json")).unwrap();
    let reply = cortexkit_role_routing::wire::read_reply::<PanelReplacement>(&bytes).unwrap();
    assert_eq!(reply.panel_id, request.replace.panel_id);
    assert_eq!(reply.slot, request.replace.slot);
    assert!(reply.seat.is_none());
    assert_eq!(reply.cause, Some(ReplacementCause::NoCandidate));
    let detail = reply.detail.unwrap();
    let causes = detail["causes"].as_array().unwrap();
    assert_eq!(causes.len(), 4);
    let resets: Vec<_> = causes
        .iter()
        .filter(|cause| cause["detail"]["detail"]["reason"] == "concurrency_full")
        .map(|cause| cause["reset_at_ms"].as_i64().unwrap())
        .collect();
    assert_eq!(resets, [RESET]);
}

#[cfg(test)]
#[test]
fn concurrency_full_waits_are_recorded_as_capacity_waits_until_the_reset() {
    use crate::routing_wait::*;
    let error = selection_error();
    assert_eq!(concurrency_full_error_reset(&error), Some(RESET));
    let wait = RoutingWait::select(&error, NOW, NOW + MAX_ROUTING_WAIT_MS).unwrap();
    assert_eq!(wait.reason, "concurrency_full");
    assert_eq!(wait.retry_at, RESET);
    let expired: Value = serde_json::from_str(&wait.expired_json()).unwrap();
    assert!(wait_cap_error(expired["message"].as_str().unwrap()));
    // A mason launch holds with no deadline of its own until routing's reset.
    let held = mason_selection_wait(&error, NOW, 0).unwrap();
    assert_eq!(held.reason, "concurrency_full");
    assert_eq!(held.retry_at, RESET);
    assert_eq!(held.deadline, i64::MAX);
    // Once the reset has passed, rechecks start fifteen seconds out.
    let elapsed = mason_selection_wait(&error, RESET + 1, 0).unwrap();
    assert_eq!(elapsed.retry_at, RESET + 1 + 15_000);
    // A runner's own capacity code is not classified on this path.
    assert!(mason_account_wait("concurrency_full", Some(&account_detail()), NOW, 0).is_none());
}

/// While routing uses a provider's saved reset, it answers a selection like one
/// that finds no free place (`test-vectors/route-saved-reset-wait-v1`). The
/// member that names the cause is new, so the wait must not depend on it.
#[cfg(test)]
#[test]
fn a_selection_waits_the_few_seconds_that_a_saved_reset_takes() {
    use crate::routing_wait::*;
    let folder =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/route-saved-reset-wait-v1");
    let bytes = std::fs::read(folder.join("select.reply.json")).unwrap();
    let refusal: Refusal = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(refusal.detail["waiting_for"], "saved_reset");
    let again = 1_798_000_005_000;
    let now = again - 5_000;
    let error = v1_select_refusal_error(&refusal);
    assert_eq!(concurrency_full_error_reset(&error), Some(again));
    assert_eq!(
        RoutingWait::select(&error, now, now + MAX_ROUTING_WAIT_MS)
            .unwrap()
            .retry_at,
        again
    );
    assert_eq!(
        mason_selection_wait(&error, now, 0).unwrap().retry_at,
        again
    );
}

#[derive(Default)]
pub struct RefusingLink {
    pub calls: std::sync::Mutex<Vec<Value>>,
    /// The refusal every selection gets; the captured select refusal when unset.
    pub refusal: std::sync::Mutex<Option<Refusal>>,
}

impl RoutingLink for RefusingLink {
    fn call(&self, bytes: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        let method = body["method"].as_str().unwrap();
        self.calls.lock().unwrap().push(body.clone());
        let reply = match method {
            "role.describe" => {
                let mut description = RoleDescribe::new(
                    vec![cortexkit_role_routing::describe::ConsumerEntry::new(
                        prefrontal_core::module_name!(".mason"),
                        false,
                    )],
                    true,
                );
                for group in cortexkit_role_routing::capabilities::KNOWN {
                    description = description.with_capability(*group);
                }
                description.ops.extend(
                    cortexkit_role_routing::capabilities::OP_GROUPS
                        .iter()
                        .map(|(op, _)| (*op).to_owned()),
                );
                cortexkit_role_routing::wire::reply_body(&description)
                    .map_err(|e| RoutingCallError::Transport(e.to_string()))
            }
            "route.select" | "route.select_panel" => Err(match &*self.refusal.lock().unwrap() {
                Some(refusal) => RoutingCallError::Module {
                    code: refusal.code.to_string(),
                    message: refusal.message.clone(),
                    detail: Some(serde_json::to_value(&refusal.detail).unwrap()),
                },
                None => module_error("select"),
            }),
            other => panic!("unexpected concurrency fixture call {other}"),
        };
        Box::pin(async move { reply })
    }

    fn catalog_list(&self) -> BoxFuture<'_, Result<RouteModuleCatalog, RoutingCallError>> {
        Box::pin(async { Err(RoutingCallError::Transport("unused fixture catalog".into())) })
    }
}

struct Dialer(Arc<RefusingLink>);
impl RoutingDialer for Dialer {
    fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn RoutingLink>, String>> {
        let link: Arc<dyn RoutingLink> = self.0.clone();
        Box::pin(async move { Ok(link) })
    }
}

pub fn recorder() -> (Arc<LazyRoutingCooldownRecorder>, Arc<RefusingLink>) {
    recorder_refusing(None)
}

/// A routing link whose every selection is refused with `refusal`, or with the
/// captured select refusal when `None`.
pub fn recorder_refusing(
    refusal: Option<Refusal>,
) -> (Arc<LazyRoutingCooldownRecorder>, Arc<RefusingLink>) {
    let link = Arc::new(RefusingLink {
        refusal: std::sync::Mutex::new(refusal),
        ..Default::default()
    });
    (
        Arc::new(LazyRoutingCooldownRecorder::with_dialer(Arc::new(Dialer(
            link.clone(),
        )))),
        link,
    )
}

/// A captured `route.select_panel` reply (`panel-all-full` or `panel-partial`).
pub fn panel_reply(name: &str) -> Value {
    serde_json::from_slice(&std::fs::read(root().join(format!("{name}.reply.json"))).unwrap())
        .unwrap()
}

/// The shortfall of a captured panel reply, exactly as routing sent it.
pub fn panel_reply_shortfall(name: &str) -> Value {
    panel_reply(name)["result"]["shortfall"].clone()
}

/// The captured all-full panel's shortfall: every seat refused on concurrency.
pub fn panel_shortfall() -> Value {
    panel_reply_shortfall("panel-all-full")
}

/// The captured select refusal with only `detail.reset_at_ms` moved to
/// `reset_at_ms`, so a test can place the reset relative to its own clock.
pub fn select_refusal_resetting_at(reset_at_ms: i64) -> Refusal {
    let mut refusal = refusal("select");
    refusal
        .detail
        .insert("reset_at_ms".into(), json!(reset_at_ms));
    refusal
}

/// A captured panel shortfall with only its resets moved to `reset_at_ms`:
/// each cause's `reset_at_ms` and its nested refusal's `detail.reset_at_ms`.
pub fn panel_reply_shortfall_resetting_at(name: &str, reset_at_ms: i64) -> Value {
    let mut shortfall = panel_reply_shortfall(name);
    for cause in shortfall["detail"]["causes"].as_array_mut().unwrap() {
        cause["reset_at_ms"] = json!(reset_at_ms);
        cause["detail"]["detail"]["reset_at_ms"] = json!(reset_at_ms);
    }
    shortfall
}

/// The captured select refusal with its reset moved to `reset_at_ms`, for a wait
/// that must end within a test's real-time budget. Every other byte is routing's.
pub fn selection_error_resetting_at(reset_at_ms: i64) -> String {
    v1_select_refusal_error(&select_refusal_resetting_at(reset_at_ms))
}

#[cfg(test)]
#[tokio::test]
async fn concurrency_full_bounded_account_readers_wait_for_the_captured_reset() {
    use crate::routing_wait::account_wait_with_routing;
    let detail = account_detail();
    assert!(account_wait_with_routing(
        None,
        "synthetic",
        "no_route",
        Some(&detail),
        NOW,
        NOW + 60_000,
        0
    )
    .await
    .is_none());
    let wait = account_wait_with_routing(
        None,
        "synthetic",
        "account_selection_refused",
        Some(&detail),
        NOW,
        NOW + 60_000,
        0,
    )
    .await
    .unwrap();
    assert_eq!(wait.reason, "account_selection_refused");
    assert_eq!(wait.retry_at, RESET);
    assert_eq!(wait.provider_resets_at_ms, Some(RESET));
}
