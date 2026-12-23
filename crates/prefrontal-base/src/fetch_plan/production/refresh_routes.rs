use std::{collections::HashMap, future::Future, path::Path, sync::Mutex};

use super::{route_key, Arc, SubcPreflightPort};
use crate::flow_relay::HeadScope;
use subc_client_rs::{CloseRouteOptions, RouteHandle};

tokio::task_local! {
    static PASS: Arc<Pass>;
}

pub(in crate::fetch_plan) fn head_refresh_routes_active() -> bool {
    PASS.try_with(|_| ()).is_ok()
}

pub(super) struct Pass {
    pub(super) port: SubcPreflightPort,
    handles: Mutex<HashMap<(u16, u32), RouteHandle>>,
}

impl Pass {
    pub(super) fn remember(&self, handle: RouteHandle) {
        self.handles
            .lock()
            .unwrap()
            .insert(route_key(&handle), handle);
    }

    pub(super) fn forget(&self, key: (u16, u32)) {
        self.handles.lock().unwrap().remove(&key);
    }

    async fn close(&self) {
        let handles = std::mem::take(&mut *self.handles.lock().unwrap());
        if let Some(consumer) = self.port.consumer.lock().await.as_ref() {
            for handle in handles.into_values() {
                let _ = consumer
                    .close_handle(&handle, CloseRouteOptions::default())
                    .await;
            }
        }
    }
}

pub(super) fn current(path: &Path, scope: Option<&HeadScope>) -> Option<Arc<Pass>> {
    let scope = scope?;
    PASS.try_with(|pass| {
        (pass.port.connection_file == path && pass.port.head_scope.as_ref() == Some(scope))
            .then(|| Arc::clone(pass))
    })
    .ok()
    .flatten()
}

/// Composition and plan notes open their own preflight ports. Sharing the
/// connection here lets the client reuse a provider route until both finish.
/// Dropping a cancelled pass drops its dedicated connection and routes.
pub async fn with_head_refresh_routes<F: Future>(
    connection_file: &Path,
    scope: &HeadScope,
    refresh: F,
) -> F::Output {
    let pass = Arc::new(Pass {
        port: SubcPreflightPort::new(connection_file).with_head_scope(scope.clone()),
        handles: Mutex::default(),
    });
    let result = PASS.scope(Arc::clone(&pass), refresh).await;
    pass.close().await;
    result
}
