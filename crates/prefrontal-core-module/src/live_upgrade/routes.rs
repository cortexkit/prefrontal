use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use prefrontal_core::held_memory::HeldBytes;

use subc_client_rs::{BindDecision, RouteHandle};

use crate::{CoreHandler, CoreHandlerInner, CoreState, RouteContext};

#[derive(Default)]
pub(crate) struct RouteBindings {
    // All records and the active handle belong to this connection. A handle
    // value may be reissued on another connection; the bind counter is local.
    pub(crate) connection: u64,
    pub(crate) records: HashMap<RouteHandle, RouteContext>,
    pub(crate) module_sidekick_roots: HashMap<crate::sidekick_route::ModuleScopeKey, PathBuf>,
    pub(crate) last_successful_classify: HashMap<PathBuf, i64>,
    pub(crate) next_identity_generation: u64,
    pub(crate) published_success_generation: Option<u64>,
    pub(crate) active_handle: Option<RouteHandle>,
}

/// List the open routes in every memory report while `bindings` is in use.
pub(crate) fn report_memory(bindings: &Arc<Mutex<RouteBindings>>) {
    let bindings = Arc::downgrade(bindings);
    prefrontal_core::held_memory::register(move |report| {
        let Some(bindings) = bindings.upgrade() else {
            return;
        };
        report.measured("routes.open", &bindings, |bindings, meter| {
            // Beside its own fields a route names its session, harness, folder and
            // scope, about this many bytes.
            const NAMES: usize = 512;
            let routes = bindings.records.len();
            let each = std::mem::size_of::<(RouteHandle, RouteContext)>() + NAMES;
            (
                routes,
                routes * each + bindings.last_successful_classify.held_bytes(meter),
            )
        });
    });
}

impl RouteBindings {
    pub(crate) fn get(&self, connection: u64, handle: &RouteHandle) -> Option<&RouteContext> {
        (self.connection == connection)
            .then(|| self.records.get(handle))
            .flatten()
    }
}

impl CoreState {
    pub(crate) fn dispatch_route(&self, handle: &RouteHandle) -> (u64, Option<RouteContext>) {
        let bindings = self.route_contexts.lock().expect("route bindings poisoned");
        (bindings.connection, bindings.records.get(handle).cloned())
    }

    pub(crate) fn route_on(
        &self,
        connection: u64,
        handle: &RouteHandle,
    ) -> Option<Option<RouteContext>> {
        let bindings = self.route_contexts.lock().expect("route bindings poisoned");
        (bindings.connection == connection).then(|| bindings.records.get(handle).cloned())
    }
}

impl CoreHandlerInner {
    pub(super) fn retire_routes(&self, retiring: u64, replacement: u64) {
        if let Some(core) = self.state.get() {
            let mut bindings = core.route_contexts.lock().expect("route bindings poisoned");
            if bindings.connection == retiring {
                bindings.connection = replacement;
                bindings.records.clear();
                bindings.active_handle = None;
                self.phone_watches.retire(retiring, replacement);
            }
        }
    }
}

impl CoreHandler {
    pub(crate) fn route_connection(&self) -> u64 {
        self.state().map_or(0, |core| {
            core.route_contexts
                .lock()
                .expect("route bindings poisoned")
                .connection
        })
    }

    pub(crate) fn sdk_route_gone(&self, handle: &RouteHandle) {
        // The SDK awaits this callback on the current connection's frame reader.
        // That reader stops before a replacement can be installed. The upgrade
        // cut clears the old route table without waiting for per-route callbacks.
        self.route_gone(self.route_connection(), handle);
    }

    pub(crate) fn route_gone(&self, connection: u64, handle: &RouteHandle) {
        if let Some(core) = self.state() {
            let mut bindings = core.route_contexts.lock().expect("route bindings poisoned");
            if bindings.connection != connection {
                return;
            }
            self.inner.phone_watches.end_route(connection, handle);
            bindings.records.remove(handle);
            if bindings.active_handle.as_ref() == Some(handle) {
                bindings.active_handle = None;
            }
        }
    }
}

pub(crate) fn retired_bind() -> BindDecision {
    BindDecision::reject(
        subc_protocol::error_codes::BIND_BUSY,
        "route connection ended",
    )
}

#[cfg(test)]
#[path = "../runtime_tests/live_upgrade/reopen_routes.rs"]
mod tests;
