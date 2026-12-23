use async_trait::async_trait;
use prefrontal_core_module::call_keepalive::{Keepalive, RequestEnded, INTERVAL};
use std::sync::{Arc, Mutex};
use subc_client_rs::{RequestCtx, SubcModuleError};
use tokio::time::Instant;

struct WireKeepalive {
    request: RequestCtx,
    next: Mutex<Instant>,
}

pub(super) fn sender(ctx: &RequestCtx, route: &super::RouteContext) -> Option<Arc<dyn Keepalive>> {
    route.call_keepalive_v1.then(|| {
        Arc::new(WireKeepalive {
            request: ctx.clone(),
            next: Mutex::new(Instant::now() + INTERVAL),
        }) as Arc<dyn Keepalive>
    })
}

#[async_trait]
impl Keepalive for WireKeepalive {
    async fn push(&self, body: &[u8]) -> Result<(), RequestEnded> {
        let now = Instant::now();
        let due = {
            let mut next = self.next.lock().expect("keepalive schedule poisoned");
            if now < *next {
                false
            } else {
                *next = now + INTERVAL;
                true
            }
        };
        if !due {
            return Ok(());
        }
        match self.request.push(body.to_vec()).await {
            Ok(()) => Ok(()),
            Err(SubcModuleError::RequestEnded) => Err(RequestEnded),
            Err(_) => Err(RequestEnded),
        }
    }

    fn next_due(&self) -> Option<Instant> {
        Some(*self.next.lock().expect("keepalive schedule poisoned"))
    }
}

#[cfg(test)]
#[test]
fn manifest_declares_call_keepalive_as_provider_only() {
    use super::*;
    let manifest = serde_json::to_value(super::manifest(
        DEFAULT_MODULE_ID,
        &ProjectsRegistryConfig::default(),
    ))
    .unwrap();
    let capabilities = &manifest["capabilities"];
    assert!(capabilities["provides"]
        .as_array()
        .unwrap()
        .iter()
        .any(|value| value == "call-keepalive/v1"));
    assert!(!capabilities["requires"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|value| value["capability"] == "call-keepalive/v1"));
}
