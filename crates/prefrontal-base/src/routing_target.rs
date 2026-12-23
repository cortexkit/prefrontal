//! Resolve routing from the daemon's live registrations, not its configuration.

use std::{future::Future, sync::Mutex, time::Duration};
use subc_client_rs::{CallError, CallOptions, ScopeSelector};
use subc_control::CatalogEntry;
use subc_protocol::{BindIdentity, RouteTarget};

use crate::catalog_follower::CatalogConsumer;

// Must match the routing module's id for scope carriers and selectors. Calls do
// not depend on this id: they find routing by its routing/v1 capability.
pub const ROUTING_MODULE_ID: &str = "striatum";
static ROUTING_TARGET: RoutingTargetCache = RoutingTargetCache(Mutex::new(None));

#[derive(Default)]
struct RoutingTargetCache(Mutex<Option<String>>);

impl RoutingTargetCache {
    fn get(&self) -> Option<String> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn set(&self, module_id: Option<String>) {
        *self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = module_id;
    }

    fn invalidate(&self, module_id: &str) {
        let mut cached = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if cached.as_deref() == Some(module_id) {
            *cached = None;
        }
    }
}

struct AttemptFailure {
    error: CallError,
    stale_target: bool,
}

impl AttemptFailure {
    fn from_open(error: CallError) -> Self {
        let code = crate::route_open::refusal_body(&error)
            .map(|body| body.code.as_str())
            .or_else(|| error.code());
        let stale_target = matches!(code, Some("unknown_module" | "target_unavailable"));
        Self {
            error,
            stale_target,
        }
    }

    fn from_call(error: CallError) -> Self {
        // A handler may use the same code after receiving the request. Only a
        // refused route.open proves that retrying cannot repeat a request.
        let stale_target = crate::route_open::refusal_body(&error).is_some_and(|body| {
            matches!(body.code.as_str(), "unknown_module" | "target_unavailable")
        });
        Self {
            error,
            stale_target,
        }
    }
}

fn registered(entries: Vec<CatalogEntry>) -> Result<Option<String>, CallError> {
    let mut providers: Vec<_> = entries
        .into_iter()
        .filter(|entry| {
            entry.capabilities.as_ref().is_some_and(|capabilities| {
                capabilities
                    .provides
                    .iter()
                    .any(|capability| capability == "routing/v1")
            })
        })
        .map(|entry| entry.module_id)
        .collect();
    match providers.len() {
        0 => Ok(None),
        1 => Ok(providers.pop()),
        _ => {
            providers.sort();
            Err(CallError::NotSent(
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "Nothing was sent to routing: more than one running module provides routing/v1 ({}), and core will not guess which one routes. Stop or disable all but one of them.",
                        providers.join(", ")
                    ),
                )
                .into(),
            ))
        }
    }
}

pub async fn call(
    consumer: &CatalogConsumer,
    identity: BindIdentity,
    scope: Option<ScopeSelector>,
    body: Vec<u8>,
    options: CallOptions,
) -> Result<Vec<u8>, CallError> {
    resolve(
        &ROUTING_TARGET,
        options,
        || async {
            let catalog = consumer.catalog_for("", "routing/v1").await?;
            Ok(catalog.modules.clone())
        },
        |module_id, mut options| {
            let identity = identity.clone();
            let scope = scope.clone();
            let body = body.clone();
            async move {
                let target = RouteTarget::ManagementSurface {
                    module_id: module_id.clone(),
                };
                match scope {
                    Some(scope) => {
                        let deadline = tokio::time::Instant::now() + options.timeout;
                        let route = crate::outbound_scope::open_core_route_scoped_raw(
                            consumer,
                            target,
                            &module_id,
                            identity,
                            scope,
                            &subc_protocol::scope::ScopeAttributes::default(),
                            options.clone(),
                        )
                        .await
                        .map_err(AttemptFailure::from_open)?;
                        // The SDK caches scoped routes by identity and selector.
                        // Leave the shared handle open for other calls to reuse.
                        options.timeout =
                            deadline.saturating_duration_since(tokio::time::Instant::now());
                        consumer
                            .request(&route, body, options)
                            .await
                            .map_err(AttemptFailure::from_call)
                    }
                    None => crate::route_open::call(consumer, target, identity, body, options)
                        .await
                        .map_err(AttemptFailure::from_call),
                }
            }
        },
    )
    .await
}

async fn resolve<T, C, CF, O, OF>(
    cache: &RoutingTargetCache,
    options: CallOptions,
    mut catalog: C,
    mut open: O,
) -> Result<T, CallError>
where
    C: FnMut() -> CF,
    CF: Future<Output = Result<Vec<CatalogEntry>, CallError>>,
    O: FnMut(String, CallOptions) -> OF,
    OF: Future<Output = Result<T, AttemptFailure>>,
{
    // subc-client-rs 0.31.0 consumer.rs:3634,3673-3675 passes ZERO as an
    // already-expired open deadline, not a one-attempt switch. Resolve the live
    // id first and retain managed opens' normal restart patience instead.
    let deadline = tokio::time::Instant::now() + options.timeout.min(options.route_retry_deadline);
    let mut delay = Duration::from_millis(250);
    let mut refreshed = false;
    let mut last = CallError::NotSent(
        std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "routing module is not registered",
        )
        .into(),
    );
    loop {
        if tokio::time::Instant::now() >= deadline {
            return Err(last);
        }
        let mut module_id = cache.get();
        if module_id.is_none() {
            let entries = match tokio::time::timeout_at(deadline, catalog()).await {
                Ok(result) => result?,
                Err(_) => return Err(last),
            };
            module_id = registered(entries)?;
            cache.set(module_id.clone());
        }
        if let Some(module_id) = module_id {
            let mut attempt = options.clone();
            attempt.timeout = deadline.saturating_duration_since(tokio::time::Instant::now());
            if attempt.timeout.is_zero() {
                return Err(last);
            }
            match open(module_id.clone(), attempt).await {
                Ok(route) => return Ok(route),
                Err(failure) => {
                    if !failure.stale_target {
                        return Err(failure.error);
                    }
                    cache.invalidate(&module_id);
                    if refreshed {
                        return Err(failure.error);
                    }
                    last = failure.error;
                    refreshed = true;
                    continue;
                }
            }
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(last);
        }
        tokio::time::sleep(delay.min(remaining)).await;
        delay = (delay * 2).min(Duration::from_secs(2));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use subc_protocol::ErrorBody;

    async fn resolve_open<T, C, CF, O, OF>(
        options: CallOptions,
        catalog: C,
        mut open: O,
    ) -> Result<T, CallError>
    where
        C: FnMut() -> CF,
        CF: Future<Output = Result<Vec<CatalogEntry>, CallError>>,
        O: FnMut(String, CallOptions) -> OF,
        OF: Future<Output = Result<T, CallError>>,
    {
        resolve(
            &RoutingTargetCache::default(),
            options,
            catalog,
            |id, options| {
                let attempt = open(id, options);
                async move { attempt.await.map_err(AttemptFailure::from_open) }
            },
        )
        .await
    }

    #[tokio::test]
    async fn cached_id_serves_two_calls_without_catalog_reads() {
        let cache = RoutingTargetCache::default();
        cache.set(Some("routing-provider".into()));
        let mut reads = 0;
        let mut calls = Vec::new();
        for _ in 0..2 {
            resolve(
                &cache,
                options(),
                || {
                    reads += 1;
                    std::future::ready(Ok(vec![]))
                },
                |id, _| {
                    calls.push(id);
                    std::future::ready(Ok(()))
                },
            )
            .await
            .unwrap();
        }
        assert_eq!(reads, 0);
        assert_eq!(calls, vec!["routing-provider", "routing-provider"]);
    }

    #[tokio::test]
    async fn stale_cached_id_reads_catalog_once_and_caches_the_replacement() {
        for code in ["unknown_module", "target_unavailable"] {
            let cache = RoutingTargetCache::default();
            cache.set(Some("stale-provider".into()));
            let mut reads = 0;
            let mut calls = Vec::new();
            for _ in 0..2 {
                resolve(
                    &cache,
                    options(),
                    || {
                        reads += 1;
                        std::future::ready(Ok(vec![provider("replacement-provider")]))
                    },
                    |id, _| {
                        calls.push(id.clone());
                        std::future::ready(if id == "stale-provider" {
                            Err(AttemptFailure::from_open(refusal(code)))
                        } else {
                            Ok(())
                        })
                    },
                )
                .await
                .unwrap();
            }
            assert_eq!(reads, 1);
            assert_eq!(
                calls,
                vec![
                    "stale-provider",
                    "replacement-provider",
                    "replacement-provider"
                ]
            );
            assert_eq!(cache.get().as_deref(), Some("replacement-provider"));
        }
    }

    #[tokio::test]
    async fn handler_refusals_never_refresh_or_repeat_a_sent_call() {
        for code in ["unknown_module", "target_unavailable"] {
            let cache = RoutingTargetCache::default();
            cache.set(Some("routing-provider".into()));
            let mut reads = 0;
            let mut calls = 0;
            let result: Result<(), _> = resolve(
                &cache,
                options(),
                || {
                    reads += 1;
                    std::future::ready(Ok(vec![]))
                },
                |_, _| {
                    calls += 1;
                    std::future::ready(Err(AttemptFailure::from_call(refusal(code))))
                },
            )
            .await;
            let CallError::Module(body) = result.unwrap_err() else {
                panic!("lost handler refusal")
            };
            assert_eq!(body.code, code);
            assert_eq!(reads, 0);
            assert_eq!(calls, 1);
            assert_eq!(cache.get().as_deref(), Some("routing-provider"));
        }
    }

    fn options() -> CallOptions {
        CallOptions {
            timeout: Duration::from_secs(1),
            ..CallOptions::default()
        }
    }

    fn provider(module_id: &str) -> CatalogEntry {
        let mut entry = CatalogEntry::new(module_id, vec![], vec![]);
        entry.capabilities = Some(subc_protocol::manifest::CapabilityDeclarations {
            provides: vec!["unrelated/v1".into(), "routing/v1".into()],
            requires: vec![],
            must_never_reach: vec![],
        });
        entry
    }

    fn refusal(code: &str) -> CallError {
        CallError::Module(ErrorBody {
            code: code.into(),
            message: "unchanged refusal".into(),
            detail: Some(serde_json::json!({"preserve": true})),
        })
    }

    #[tokio::test]
    async fn live_catalog_selects_the_routing_capability_provider() {
        let result = resolve_open(
            options(),
            || std::future::ready(Ok(vec![provider("routing-provider")])),
            |id, opts| async move {
                assert!(!opts.route_retry_deadline.is_zero());
                Ok(id)
            },
        )
        .await
        .unwrap();
        assert_eq!(result, "routing-provider");
    }

    #[tokio::test]
    async fn non_providers_are_ignored_regardless_of_module_id() {
        // Keep the former module id only as a negative fixture: its name must
        // not qualify a module that does not provide routing/v1.
        let mut legacy = provider("prefrontal-routing");
        legacy.capabilities.as_mut().unwrap().provides = vec!["other/v1".into()];
        let mut undeclared = provider("undeclared-module");
        undeclared.capabilities = None;
        let result = resolve_open(
            options(),
            || {
                std::future::ready(Ok(vec![
                    legacy.clone(),
                    undeclared.clone(),
                    provider("routing-provider"),
                ]))
            },
            |id, _| std::future::ready(Ok(id)),
        )
        .await
        .unwrap();
        assert_eq!(result, "routing-provider");
    }

    #[tokio::test]
    async fn multiple_routing_providers_are_refused_without_sending() {
        let cache = RoutingTargetCache::default();
        let mut reads = 0;
        let mut calls = 0;
        let result: Result<(), _> = resolve(
            &cache,
            options(),
            || {
                reads += 1;
                std::future::ready(Ok(vec![
                    provider("second-provider"),
                    provider("first-provider"),
                ]))
            },
            |_, _| {
                calls += 1;
                std::future::ready(Ok(()))
            },
        )
        .await;
        let CallError::NotSent(error) = result.unwrap_err() else {
            panic!("ambiguous routing providers must be a not-sent error")
        };
        assert_eq!(
            error.to_string(),
            "Nothing was sent to routing: more than one running module provides routing/v1 (first-provider, second-provider), and core will not guess which one routes. Stop or disable all but one of them."
        );
        assert_eq!(reads, 1);
        assert_eq!(calls, 0);
        assert!(cache.get().is_none());
    }

    #[tokio::test]
    async fn stale_catalog_refreshes_once_before_opening_new_id() {
        for code in ["unknown_module", "target_unavailable"] {
            let reads = Arc::new(Mutex::new(0));
            let calls = Arc::new(Mutex::new(Vec::new()));
            let result = resolve_open(
                options(),
                || {
                    let mut reads = reads.lock().unwrap();
                    let id = if *reads == 0 {
                        "stale-provider"
                    } else {
                        "replacement-provider"
                    };
                    *reads += 1;
                    std::future::ready(Ok(vec![provider(id)]))
                },
                |id, _| {
                    calls.lock().unwrap().push(id.clone());
                    std::future::ready(if id == "stale-provider" {
                        Err(refusal(code))
                    } else {
                        Ok(id)
                    })
                },
            )
            .await
            .unwrap();
            assert_eq!(result, "replacement-provider");
            assert_eq!(
                *calls.lock().unwrap(),
                vec!["stale-provider", "replacement-provider"]
            );
            assert_eq!(*reads.lock().unwrap(), 2);
        }
    }

    #[tokio::test]
    async fn other_refusals_are_unchanged_and_stale_refresh_is_bounded() {
        for (code, expected_calls) in [
            ("forbidden", 1),
            ("module_warming", 1),
            ("unknown_module", 2),
        ] {
            let mut calls = 0;
            let result: Result<(), _> = resolve_open(
                options(),
                || std::future::ready(Ok(vec![provider("routing-provider")])),
                |_, _| {
                    calls += 1;
                    std::future::ready(Err(refusal(code)))
                },
            )
            .await;
            let CallError::Module(body) = result.unwrap_err() else {
                panic!("lost refusal")
            };
            assert_eq!(body.code, code);
            assert_eq!(body.message, "unchanged refusal");
            assert_eq!(body.detail, Some(serde_json::json!({"preserve":true})));
            assert_eq!(calls, expected_calls);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn absence_refreshes_with_backoff_until_registration_or_deadline() {
        let mut reads = 0;
        let start = tokio::time::Instant::now();
        let id = resolve_open(
            options(),
            || {
                reads += 1;
                std::future::ready(Ok(if reads < 3 {
                    vec![]
                } else {
                    vec![provider("routing-provider")]
                }))
            },
            |id, _| std::future::ready(Ok(id)),
        )
        .await
        .unwrap();
        assert_eq!(id, "routing-provider");
        assert_eq!(reads, 3);
        assert!(start.elapsed() >= Duration::from_millis(750));

        for (timeout, retry_deadline) in [(1, 3), (3, 1)] {
            let mut opts = options();
            opts.timeout = Duration::from_secs(timeout);
            opts.route_retry_deadline = Duration::from_secs(retry_deadline);
            let mut reads = 0;
            let mut calls = 0;
            let start = tokio::time::Instant::now();
            let result = resolve_open(
                opts,
                || {
                    reads += 1;
                    std::future::ready(Ok(vec![]))
                },
                |_, _| {
                    calls += 1;
                    std::future::ready(Ok(()))
                },
            )
            .await;
            assert!(matches!(result, Err(CallError::NotSent(_))));
            assert_eq!(reads, 3);
            assert_eq!(calls, 0);
            assert_eq!(start.elapsed(), Duration::from_secs(1));
        }
    }
}
