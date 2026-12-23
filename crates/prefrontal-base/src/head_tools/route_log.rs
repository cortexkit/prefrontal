//! One INFO line when the head relay opens a provider route and one when it
//! stops using one, never one per call.
//!
//! A provider attaches state to the route a head reaches it on (Cerebellum
//! ties a claimed browser tab to it), so a route that closes and opens again
//! silently loses that state. These lines say which route went away, when,
//! and why.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::relay_record::RelayContext;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};
use subc_client_rs::RouteHandle;

use crate::catalog_follower::CatalogConsumer;

/// Why the head relay stopped using a route.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CloseReason {
    /// The shared connection carrying the route failed: a call on the route
    /// lost the connection, or the client reconnected, which ends every route.
    TransportFailure,
    /// The client reported that subc, the provider or the client itself
    /// closed the route, not that the connection failed.
    ExplicitClose,
    /// Core removed the shared consumer the route was on from its slot after
    /// a failure on another route. The route closes once that consumer is
    /// released; the relay never uses it again either way.
    ConsumerDropped,
}

impl CloseReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::TransportFailure => "transport_failure",
            Self::ExplicitClose => "explicit_close",
            Self::ConsumerDropped => "consumer_dropped",
        }
    }
}

/// The identity the subc client caches one route under: the head's bind
/// identity and scope, the provider, and whether the route asks for content
/// parts (which changes the client's route cache key).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct RouteKey {
    session: String,
    harness: String,
    project_root: String,
    scope_ref: Option<String>,
    scope_epoch: Option<u64>,
    module: String,
    projected: bool,
}

impl RouteKey {
    pub(super) fn new(context: &RelayContext, module: &str, projected: bool) -> Self {
        let scope = context.scope.as_ref();
        Self {
            session: context.session.clone(),
            harness: context.harness.clone(),
            project_root: context.project_root.clone(),
            scope_ref: scope
                .and_then(|scope| scope["ref"].as_str())
                .map(str::to_owned),
            scope_epoch: scope.and_then(|scope| scope["scope_epoch"].as_u64()),
            module: module.to_owned(),
            projected,
        }
    }
}

struct Entry {
    consumer: Weak<CatalogConsumer>,
    /// The consumer's connection number when the route opened. The client
    /// counts up on every reconnect, and a reconnect ends every route.
    connection: u64,
    handle: RouteHandle,
}

/// The routes the head relay currently uses, by the client's cache identity.
#[derive(Default)]
pub struct RouteLog {
    routes: Mutex<BTreeMap<RouteKey, Entry>>,
    #[cfg(any(test, feature = "test-support"))]
    pub lines: Mutex<Vec<String>>,
}

impl RouteLog {
    /// Record the route a head call or route ensure got back. A route the
    /// relay already uses logs nothing. A different route under the same
    /// identity replaces the one the relay used before, so the earlier one is
    /// logged closed first.
    pub(super) fn opened(
        &self,
        key: RouteKey,
        consumer: &Arc<CatalogConsumer>,
        handle: RouteHandle,
    ) {
        let connection = consumer.current_epoch();
        let mut lines = Vec::new();
        {
            let mut routes = self.routes.lock().unwrap();
            if let Some(previous) = routes.get(&key) {
                let same_consumer = previous
                    .consumer
                    .upgrade()
                    .is_some_and(|current| Arc::ptr_eq(&current, consumer));
                if same_consumer && previous.handle == handle {
                    return;
                }
                let reason = if !same_consumer {
                    CloseReason::ConsumerDropped
                } else if previous.connection != connection {
                    CloseReason::TransportFailure
                } else {
                    CloseReason::ExplicitClose
                };
                lines.push(closed_line(&key, previous.handle, reason, None));
            }
            lines.push(format!(
                "[{PREFRONTAL_MODULE_ID}] INFO: head relay route opened session={} provider={} channel={}",
                super::log_field(&key.session),
                super::log_field(&key.module),
                handle.channel,
            ));
            routes.insert(
                key,
                Entry {
                    consumer: Arc::downgrade(consumer),
                    connection,
                    handle,
                },
            );
        }
        self.emit(lines);
    }

    /// Core removed the shared consumer `dead` from its slot after `failed`'s
    /// call or route open failed. That route, if the relay used it, ended for
    /// `reason`; every other route on `dead` is logged as consumer_dropped.
    pub(super) fn dropped(
        &self,
        dead: &Arc<CatalogConsumer>,
        failed: &RouteKey,
        reason: CloseReason,
    ) {
        let mut lines = Vec::new();
        {
            let mut routes = self.routes.lock().unwrap();
            routes.retain(|key, entry| {
                let on_dead = entry
                    .consumer
                    .upgrade()
                    .is_none_or(|consumer| Arc::ptr_eq(&consumer, dead));
                if !on_dead {
                    return true;
                }
                lines.push(if key == failed {
                    closed_line(key, entry.handle, reason, None)
                } else {
                    closed_line(
                        key,
                        entry.handle,
                        CloseReason::ConsumerDropped,
                        Some(failed),
                    )
                });
                false
            });
        }
        self.emit(lines);
    }

    fn emit(&self, lines: Vec<String>) {
        for line in lines {
            eprintln!("{line}");
            #[cfg(any(test, feature = "test-support"))]
            self.lines.lock().unwrap().push(line);
        }
    }
}

fn closed_line(
    key: &RouteKey,
    handle: RouteHandle,
    reason: CloseReason,
    trigger: Option<&RouteKey>,
) -> String {
    let mut line = format!(
        "[{PREFRONTAL_MODULE_ID}] INFO: head relay route closed session={} provider={} channel={} reason={}",
        super::log_field(&key.session),
        super::log_field(&key.module),
        handle.channel,
        reason.as_str(),
    );
    if let Some(trigger) = trigger {
        line.push_str(&format!(
            " trigger_session={} trigger_provider={}",
            super::log_field(&trigger.session),
            super::log_field(&trigger.module),
        ));
    }
    line
}
