//! Entorhinal owns the user profile. Turn-time readers only consult this cache;
//! the core maintenance loop refreshes each request context independently.

use crate::{bus::entorhinal_changes::Refresh, entorhinal_sessions::SessionService};
use rand_core::{OsRng, RngCore};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
pub struct User {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub address_as: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pronouns: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub computer_savviness: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verbosity: Option<Verbosity>,
    /// The person's home time zone, an IANA name such as `Europe/Madrid`, kept
    /// exactly as set. It's the same on every computer, so it isn't checked
    /// against this computer's tz database here.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_zone: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Verbosity {
    Concise,
    Balanced,
    Verbose,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(tag = "kind", content = "id", rename_all = "lowercase")]
pub enum Scope {
    Workspace(String),
    Project(String),
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct EffectiveExpertise {
    pub text: String,
    pub from: Scope,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
struct Expertise {
    scope: Scope,
    text: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Reply {
    token: String,
    unchanged: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    user: Option<User>,
    #[serde(skip_serializing_if = "Option::is_none")]
    expertise: Option<Vec<Expertise>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    effective_expertise: Option<EffectiveExpertise>,
}

fn decode(bytes: &[u8]) -> Option<Reply> {
    #[derive(Deserialize)]
    struct Envelope {
        result: Reply,
    }
    let reply = serde_json::from_slice::<Envelope>(bytes).ok()?.result;
    if !reply.unchanged && (reply.user.is_none() || reply.expertise.is_none()) {
        return None;
    }
    if reply.user.as_ref().is_some_and(|user| {
        user.computer_savviness
            .is_some_and(|n| !(1..=3).contains(&n))
    }) {
        return None;
    }
    Some(reply)
}

/// The zone this computer tells about the person: `TZ` if it names one, otherwise the
/// system's. Servers are set to UTC wherever their owner lives, and a zone that was
/// written once is never replaced, so UTC counts as unknown.
fn resolve_time_zone(tz: Option<&str>, system: impl FnOnce() -> Option<String>) -> Option<String> {
    let person_zone = |name: &String| {
        let base = name.strip_prefix("Etc/").unwrap_or(name);
        !matches!(
            base,
            "UTC" | "UCT" | "Universal" | "Zulu" | "GMT" | "Greenwich"
        ) && name.parse::<chrono_tz::Tz>().is_ok()
    };
    tz.map(|name| name.trim().to_owned())
        .filter(person_zone)
        .or_else(|| system().filter(person_zone))
}

/// Shared store-backed cache; last-good replies serve project persona contexts and rooms.
pub struct UserProfile {
    store: std::sync::Arc<prefrontal_core_store::AlfonsoCoreStore>,
}

impl UserProfile {
    pub fn new(store: std::sync::Arc<prefrontal_core_store::AlfonsoCoreStore>) -> Self {
        Self { store }
    }

    pub fn persona_user(&self, project_id: Option<&str>) -> Value {
        self.store
            .user_profile_context(project_id)
            .unwrap_or_else(|_| json!({}))
    }

    /// A failed read leaves both the last good value and its context token intact.
    async fn refresh(&self, service: &dyn SessionService) -> Option<User> {
        let contexts = self.store.user_profile_contexts().ok()?;
        let mut global = None;
        for (context, cached) in contexts {
            let mut params = json!({});
            if !context.is_empty() {
                params["project_id"] = json!(context);
            }
            if let Some(token) = cached.as_ref().and_then(|r| r.get("token")) {
                params["token"] = token.clone();
            }
            let Ok(bytes) = service.call("user.get", params).await else {
                continue;
            };
            let Some(reply) = decode(&bytes) else {
                continue;
            };
            if reply.unchanged {
                if context.is_empty()
                    && cached.as_ref().and_then(|r| r["token"].as_str())
                        == Some(reply.token.as_str())
                {
                    global = cached
                        .and_then(|reply| reply.get("user").cloned())
                        .and_then(|user| serde_json::from_value(user).ok());
                }
                continue;
            }
            let result = serde_json::to_value(&reply).unwrap();
            if self.store.cache_user_profile(&context, &result).is_ok() && context.is_empty() {
                global = reply.user;
            }
        }
        global
    }

    pub async fn seed(&self, service: &dyn SessionService) {
        let Ok(Some(request)) = self.store.prepare_user_profile_seed() else {
            return;
        };
        let expected_name = request["value"].as_str().map(str::to_owned);
        let Ok(bytes) = service.call("user.set", request).await else {
            return;
        };
        let Some(reply) = decode(&bytes) else { return };
        if reply.unchanged
            || reply.user.as_ref().and_then(|user| user.name.clone()) != expected_name
        {
            return;
        }
        // A request-key replay can acknowledge an old write after a later edit.
        // Only user.get refreshes the cache; never publish a replayed set snapshot.
        let _ = self.store.complete_user_profile_seed();
    }

    async fn seed_time_zone(&self, service: &dyn SessionService, user: &User, zone: &str) {
        if user.time_zone.is_some() || !service.user_time_zone_advertised().await {
            return;
        }
        // user.set has no only-if-unset precondition. A concurrent edit
        // between the startup user.get and this write can race the seed.
        let params = json!({
            "field": "time_zone",
            "value": zone,
            "request_key": format!("time-zone-{:016x}", OsRng.next_u64()),
        });
        if let Err(error) = service.call("user.set", params).await {
            tracing::warn!(field = "time_zone", code = %error.code, "user.time_zone_seed_refused: Entorhinal refused setting the person's time zone from this computer's zone; the head prompt has no time zone until someone sets it. Prefrontal tries again at its next start.");
        }
    }

    async fn maintain(&self, service: &dyn SessionService, refresh: &Refresh, zone: Option<&str>) {
        let mut startup_zone = zone;
        loop {
            if let Some(user) = self.refresh(service).await {
                if let Some(zone) = startup_zone.take() {
                    self.seed_time_zone(service, &user, zone).await;
                }
                self.seed(service).await;
            }
            refresh.wait().await;
        }
    }
}

pub fn spawn_refresh(
    store: std::sync::Arc<prefrontal_core_store::AlfonsoCoreStore>,
    connection_file: std::path::PathBuf,
    catalog_consumer: crate::catalog_follower::CatalogSlot,
    refresh: std::sync::Arc<Refresh>,
    closed: impl std::future::Future<Output = ()> + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let service = crate::entorhinal_sessions::SubcSessionService {
            catalog_consumer,
            project_root: connection_file
                .parent()
                .unwrap_or_else(|| std::path::Path::new("."))
                .to_path_buf(),
            connection_file,
        };
        let cache = UserProfile::new(store);
        let zone = resolve_time_zone(std::env::var("TZ").ok().as_deref(), || {
            iana_time_zone::get_timezone().ok()
        });
        let maintenance = cache.maintain(&service, &refresh, zone.as_deref());
        tokio::select! { _ = closed => {}, _ = maintenance => {} }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use subc_protocol::ErrorBody;

    const VECTORS: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/entorhinal-user-profile-v1"
    );

    fn sample(name: &str) -> Value {
        serde_json::from_slice(&std::fs::read(format!("{VECTORS}/{name}.json")).unwrap()).unwrap()
    }

    fn bytes(name: &str) -> Vec<u8> {
        sample(name)["reply"]["reply_bytes"]
            .as_str()
            .unwrap()
            .as_bytes()
            .to_vec()
    }

    #[test]
    fn entorhinal_user_profile_exact_published_bytes_decode() {
        let sums = std::fs::read(format!("{VECTORS}/SHA256SUMS")).unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(&sums)),
            "6fead37157cdf802fe239563c4a06ee96a97fbf053b6389156082134aafb028c"
        );
        assert_eq!(
            format!(
                "{:x}",
                Sha256::digest(std::fs::read(format!("{VECTORS}/README.md")).unwrap())
            ),
            "0c0ea8194ec6d46e8271665f0c0115df9713492bb1007d012fadc725282bcc6f"
        );
        let mut count = 0;
        for line in std::str::from_utf8(&sums).unwrap().lines() {
            let (hash, file) = line.split_once("  ").unwrap();
            let raw = std::fs::read(format!("{VECTORS}/{file}")).unwrap();
            assert_eq!(format!("{:x}", Sha256::digest(&raw)), hash, "{file}");
            let sample: Value = serde_json::from_slice(&raw).unwrap();
            let principal = &sample["principal"];
            assert_eq!(principal["kind"], "reserved");
            assert!(principal["moduleId"]
                .as_str()
                .is_some_and(prefrontal_core::identity::is_self));
            if let Some(raw) = sample["reply"]["reply_bytes"].as_str() {
                let decoded = decode(raw.as_bytes()).unwrap();
                let result: Value = serde_json::from_str::<Value>(raw).unwrap()["result"].clone();
                assert_eq!(decoded.token, result["token"]);
                assert_eq!(decoded.unchanged, result["unchanged"]);
                if !decoded.unchanged {
                    assert_eq!(
                        serde_json::to_value(decoded.user.unwrap()).unwrap(),
                        result["user"]
                    );
                    assert_eq!(
                        serde_json::to_value(decoded.expertise.unwrap()).unwrap(),
                        result["expertise"]
                    );
                    assert_eq!(
                        serde_json::to_value(decoded.effective_expertise).unwrap(),
                        result["effective_expertise"]
                    );
                }
            } else {
                assert!(sample["reply"]["refusal"]["code"].is_string(), "{file}");
            }
            count += 1;
        }
        assert_eq!(count, 22);
        let zoned = decode(&bytes("get-time-zone")).unwrap();
        assert_eq!(zoned.user.unwrap().time_zone.as_deref(), Some("US/Pacific"));
        let project = decode(&bytes("get-project-override")).unwrap();
        assert_eq!(project.user.unwrap().address_as.as_deref(), Some("Mira"));
        assert_eq!(
            project.effective_expertise.unwrap().from,
            Scope::Project("pj-example-one".into())
        );
        let fallback = decode(&bytes("get-workspace-fallback")).unwrap();
        assert_eq!(
            fallback.effective_expertise.unwrap().from,
            Scope::Workspace("example-studio".into())
        );
        assert!(decode(&bytes("clear-name"))
            .unwrap()
            .user
            .unwrap()
            .name
            .is_none());
    }

    struct Service {
        replies: Mutex<VecDeque<Result<Vec<u8>, ErrorBody>>>,
        calls: Mutex<Vec<(String, Value)>>,
        modules: Vec<Value>,
    }

    impl Service {
        fn new(replies: Vec<Result<Vec<u8>, ErrorBody>>) -> Self {
            Self {
                replies: Mutex::new(replies.into()),
                calls: Mutex::new(vec![]),
                modules: vec![],
            }
        }

        fn with_catalog_version(mut self, version: &str) -> Self {
            self.modules = vec![json!({"module_id":"entorhinal", "module_version":version})];
            self
        }
    }

    #[async_trait::async_trait]
    impl SessionService for Service {
        async fn user_time_zone_advertised(&self) -> bool {
            crate::entorhinal_sessions::catalog_advertises_user_time_zone(&self.modules)
        }

        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
            self.calls.lock().unwrap().push((method.into(), params));
            self.replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected re-read")
        }
    }

    fn cache() -> (prefrontal_core_store::ScratchDir, UserProfile) {
        use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
        let scratch = ScratchDir::new("entorhinal-user-profile");
        let store = open_migrated_for_tests(&dev_descriptor(
            "user-profile",
            scratch.path().join("core.sqlite").to_string_lossy(),
        ))
        .unwrap();
        (scratch, UserProfile::new(std::sync::Arc::new(store)))
    }

    #[test]
    fn the_persons_zone_is_tz_then_the_systems_and_never_utc() {
        let system = |name: &str| {
            let name = name.to_owned();
            move || Some(name)
        };
        let resolved = |tz, name| resolve_time_zone(tz, system(name));
        assert_eq!(
            resolve_time_zone(Some("US/Pacific"), || panic!("the system isn't asked")).as_deref(),
            Some("US/Pacific")
        );
        for tz in [Some("PST8PDT,M3.2.0,M11.1.0"), Some("UTC"), None] {
            assert_eq!(
                resolved(tz, "America/New_York").as_deref(),
                Some("America/New_York")
            );
        }
        for utc in [
            "UTC",
            "Etc/UTC",
            "Etc/UCT",
            "Zulu",
            "Etc/GMT",
            "Unknown/Zone",
        ] {
            assert_eq!(resolved(None, utc), None, "{utc}");
        }
        assert_eq!(resolve_time_zone(None, || None), None);
    }

    /// Each system keeps the zone in a place and form of its own. A small Linux
    /// installation can have none.
    #[cfg(any(windows, target_os = "macos"))]
    #[test]
    fn the_systems_zone_has_a_name_that_the_profile_accepts() {
        let zone = iana_time_zone::get_timezone().unwrap();
        assert!(zone.parse::<chrono_tz::Tz>().is_ok(), "{zone}");
    }

    async fn maintain_through_one_wake(cache: &UserProfile, service: &Service) {
        let refresh = Refresh::default();
        let mut task = std::pin::pin!(cache.maintain(service, &refresh, Some("US/Pacific")));
        assert!(futures_util::poll!(&mut task).is_pending());
        refresh.changed().notify_one();
        assert!(futures_util::poll!(&mut task).is_pending());
    }

    #[tokio::test]
    async fn startup_seeds_an_unset_time_zone_once() {
        let (_scratch, cache) = cache();
        let service = Service::new(vec![
            Ok(bytes("get-empty")),
            Ok(bytes("set-time-zone")),
            Ok(bytes("get-time-zone")),
        ])
        .with_catalog_version("0.1.75");
        maintain_through_one_wake(&cache, &service).await;

        let calls = service.calls.lock().unwrap();
        assert_eq!(
            calls.iter().map(|call| call.0.as_str()).collect::<Vec<_>>(),
            ["user.get", "user.set", "user.get"]
        );
        let mut request = calls[1].1.clone();
        let key = request.as_object_mut().unwrap().remove("request_key");
        assert!(key
            .and_then(|key| key.as_str().map(str::to_owned))
            .is_some_and(|key| !key.is_empty()));
        assert_eq!(request, json!({"field":"time_zone", "value":"US/Pacific"}));
    }

    #[tokio::test]
    async fn startup_does_not_write_an_existing_or_unsupported_time_zone() {
        for (reply, version) in [
            ("get-time-zone", "0.1.75"),
            ("get-empty", "0.1.74"),
            ("get-empty", "0.1.75-rc.1"),
            ("get-empty", "unknown"),
        ] {
            let (_scratch, cache) = cache();
            let service = Service::new(vec![Ok(bytes(reply)), Ok(bytes("get-empty"))])
                .with_catalog_version(version);
            maintain_through_one_wake(&cache, &service).await;
            let calls = service.calls.lock().unwrap();
            assert_eq!(
                calls.iter().map(|call| call.0.as_str()).collect::<Vec<_>>(),
                ["user.get", "user.get"]
            );
        }
    }

    #[tokio::test]
    async fn startup_logs_a_refused_time_zone_once_without_retrying() {
        let (_scratch, cache) = cache();
        let log = crate::log_capture::LogCapture::default();
        let _subscriber = tracing::subscriber::set_default(log.clone());
        let service = Service::new(vec![
            Ok(bytes("get-empty")),
            Err(ErrorBody::new("invalid_value", "fixture refusal")),
            Ok(bytes("get-empty")),
        ])
        .with_catalog_version("0.1.75");
        maintain_through_one_wake(&cache, &service).await;

        let calls = service.calls.lock().unwrap();
        assert_eq!(
            calls.iter().map(|call| call.0.as_str()).collect::<Vec<_>>(),
            ["user.get", "user.set", "user.get"]
        );
        let warnings: Vec<_> = log
            .entries()
            .into_iter()
            .filter(|(level, fields)| {
                *level == tracing::Level::WARN && fields.contains("field=\"time_zone\"")
            })
            .collect();
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].1.contains("code=invalid_value"));
    }

    #[tokio::test]
    async fn entorhinal_user_profile_unchanged_checks_do_not_reread_or_mix_contexts() {
        let (_scratch, cache) = cache();
        cache.persona_user(Some("pj-example-two"));
        let service = Service::new(vec![
            Ok(bytes("get-empty")),
            Ok(bytes("get-workspace-fallback")),
            Ok(bytes("get-empty")),
            Ok(bytes("get-unchanged")),
        ]);
        cache.refresh(&service).await;
        let before = cache.persona_user(Some("pj-example-two"));
        cache.refresh(&service).await;
        assert_eq!(cache.persona_user(Some("pj-example-two")), before);
        let calls = service.calls.lock().unwrap();
        assert_eq!(calls.len(), 4);
        assert_eq!(calls[0].1, json!({}));
        assert_eq!(calls[1].1, json!({"project_id":"pj-example-two"}));
        assert_eq!(
            calls[2].1["token"],
            sample("get-empty")["reply"]["reply_bytes"]
                .as_str()
                .map(|s| serde_json::from_str::<Value>(s).unwrap()["result"]["token"].clone())
                .unwrap()
        );
        assert_eq!(calls[3].1, sample("get-unchanged")["request"]);
    }

    #[tokio::test]
    async fn entorhinal_user_profile_unreachable_retains_last_good_value_without_defaults() {
        let (_scratch, cache) = cache();
        assert_eq!(cache.persona_user(None), json!({}));
        assert_eq!(cache.store.room_person_display_name().unwrap(), "User");
        let service = Service::new(vec![
            Ok(bytes("get-project-override")),
            Err(ErrorBody::new("unreachable", "offline")),
            Ok(b"invalid json".to_vec()),
        ]);
        cache.refresh(&service).await;
        let before = cache.persona_user(None);
        assert_eq!(cache.store.room_person_display_name().unwrap(), "Mira");
        assert_eq!(
            cache.store.user_profile_mention_names().unwrap(),
            vec!["Mira", "Mira Example"]
        );
        cache.refresh(&service).await;
        assert_eq!(cache.persona_user(None), before);
        cache.refresh(&service).await;
        assert_eq!(cache.persona_user(None), before);
        let calls = service.calls.lock().unwrap();
        assert_eq!(calls[1].1, calls[2].1);
    }
}

#[cfg(test)]
mod seed_tests {
    use super::*;
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
    use std::sync::{Arc, Mutex};
    use subc_protocol::ErrorBody;

    struct SeedService(Mutex<Vec<Value>>);
    #[async_trait::async_trait]
    impl SessionService for SeedService {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
            assert_eq!(method, "user.set");
            let mut calls = self.0.lock().unwrap();
            calls.push(params);
            if calls.len() == 1 {
                return Err(ErrorBody::new("transport_failure", "reply lost"));
            }
            Ok(br#"{"result":{"token":"seeded","unchanged":false,"user":{"name":"Onboarding Name"},"expertise":[]}}"#.to_vec())
        }
    }

    #[tokio::test]
    async fn entorhinal_user_profile_seed_runs_once_even_after_restart_and_clear() {
        let scratch = ScratchDir::new("entorhinal-user-seed");
        let descriptor = dev_descriptor(
            "user-seed",
            scratch.path().join("core.sqlite").to_string_lossy(),
        );
        let store = Arc::new(open_migrated_for_tests(&descriptor).unwrap());
        store
            .seed_legacy_onboarding_name("Onboarding Name")
            .unwrap();
        let cache = UserProfile::new(store);
        let service = SeedService(Mutex::new(vec![]));
        cache.seed(&service).await;
        assert!(
            service.0.lock().unwrap().is_empty(),
            "unknown is not an empty profile"
        );
        cache
            .store
            .cache_user_profile(
                "",
                &json!({"token":"empty", "user":{}, "expertise":[], "unchanged":false}),
            )
            .unwrap();
        cache.seed(&service).await;
        drop(cache);
        let cache = UserProfile::new(Arc::new(open_migrated_for_tests(&descriptor).unwrap()));
        cache.seed(&service).await;
        let calls = service.0.lock().unwrap().clone();
        assert_eq!(calls.len(), 2);
        assert_eq!(
            calls[0], calls[1],
            "an ambiguous retry must use the enrolled body and key"
        );
        assert_eq!(calls[0]["value"], "Onboarding Name");
        assert_eq!(calls[0]["actor"], "core: onboarding record");
        assert!(calls[0]["request_key"].is_string());
        assert_eq!(
            cache.persona_user(None),
            json!({}),
            "only a fresh get may publish the seeded name"
        );
        cache
            .store
            .cache_user_profile(
                "",
                &json!({"token":"cleared", "user":{}, "expertise":[], "unchanged":false}),
            )
            .unwrap();
        drop(cache);
        let cache = UserProfile::new(Arc::new(open_migrated_for_tests(&descriptor).unwrap()));
        cache.seed(&service).await;
        assert_eq!(
            service.0.lock().unwrap().len(),
            2,
            "a deliberately cleared name must stay cleared"
        );
    }

    #[tokio::test]
    async fn entorhinal_user_profile_existing_name_prevents_future_seed() {
        let scratch = ScratchDir::new("entorhinal-user-no-seed");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "user-no-seed",
                scratch.path().join("core.sqlite").to_string_lossy(),
            ))
            .unwrap(),
        );
        store.seed_legacy_onboarding_name("Old Name").unwrap();
        store
            .cache_user_profile(
                "",
                &json!({"token":"known", "user":{"name":"Entorhinal Name"}}),
            )
            .unwrap();
        let cache = UserProfile::new(store);
        let service = SeedService(Mutex::new(vec![]));
        cache.seed(&service).await;
        cache
            .store
            .cache_user_profile("", &json!({"token":"cleared", "user":{}}))
            .unwrap();
        cache.seed(&service).await;
        assert!(service.0.lock().unwrap().is_empty());
    }
}
