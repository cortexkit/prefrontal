use super::{
    catalog_decode_error, read_daemon_catalog_answers_for, read_daemon_catalog_for,
    shared_daemon_catalog_consumer, CatalogRead, CatalogSlot,
};
use crate::op_error::ManagerOpError;
use cortexkit_role_tool_display::{
    DisplayLimits, DESCRIBE_GROUP, TOOL_DISPLAY_CAPABILITY, WAKE_RECORD_DISPLAY_CAPABILITY,
};
use serde_json::{json, Value};
use std::{path::Path, sync::Arc, time::Duration};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};

pub async fn tool_display_server(
    path: &Path,
    slot: &CatalogSlot,
) -> Result<Option<DisplayServer>, ManagerOpError> {
    match read_daemon_catalog_for(path, slot, "", TOOL_DISPLAY_CAPABILITY).await? {
        CatalogRead::Typed(snapshot) => {
            snapshot.answers.as_ref().map_err(catalog_decode_error)?;
            Ok(snapshot.tool_display.clone())
        }
        CatalogRead::Raw(modules) => {
            Ok(display_server(&modules).map(|module| DisplayServer::new(module.to_owned())))
        }
    }
}

pub async fn wake_display_server(
    path: &Path,
    slot: &CatalogSlot,
) -> Result<Option<String>, ManagerOpError> {
    Ok(
        read_daemon_catalog_answers_for(path, slot, WAKE_RECORD_DISPLAY_CAPABILITY)
            .await?
            .wake_display_server,
    )
}

pub async fn call_display(
    path: &Path,
    slot: &CatalogSlot,
    module: &str,
    surface: &str,
    request: Value,
    timeout: Duration,
) -> Result<Value, CallError> {
    let consumer = shared_daemon_catalog_consumer(path, slot)
        .await
        .map_err(|error| CallError::NotSent(error.message.into()))?;
    let reply = crate::route_open::call(
        &consumer,
        RouteTarget::ToolProvider {
            module_id: module.into(),
        },
        BindIdentity::new(prefrontal_core::MODULE_ID, surface),
        serde_json::to_vec(&request).expect("JSON value"),
        CallOptions {
            timeout,
            ..CallOptions::default()
        },
    )
    .await?;
    serde_json::from_slice(&reply)
        .map_err(|error| CallError::Module(ErrorBody::new("display_transport", error.to_string())))
}

#[async_trait::async_trait]
pub trait DisplayPort: Send + Sync {
    async fn server(&self) -> Option<DisplayServer>;
    async fn request(
        &self,
        module: &str,
        request: Value,
    ) -> Result<Value, subc_client_rs::CallError>;
}

/// A tool display provider and its limits for one catalog snapshot.
#[derive(Clone)]
pub struct DisplayServer {
    pub module: String,
    pub limits: Arc<tokio::sync::Mutex<Option<Arc<DisplayLimits>>>>,
}

impl DisplayServer {
    pub fn new(module: String) -> Self {
        Self {
            module,
            limits: Default::default(),
        }
    }

    pub async fn limits(&self, port: &dyn DisplayPort) -> Option<Arc<DisplayLimits>> {
        // Hold the lock through a cache miss so concurrent writes share one describe.
        let mut cached = self.limits.lock().await;
        if let Some(limits) = cached.as_ref() {
            return Some(limits.clone());
        }
        let describe = port
            .request(&self.module, json!({"name":"role.describe","arguments":{}}))
            .await
            .ok()?;
        let limits = Arc::new(
            serde_json::from_value::<DisplayLimits>(describe.get(DESCRIBE_GROUP)?.clone()).ok()?,
        );
        *cached = Some(limits.clone());
        Some(limits)
    }
}

pub fn display_server(modules: &[Value]) -> Option<&str> {
    let mut servers = modules.iter().filter(|module| {
        module
            .pointer("/capabilities/provides")
            .and_then(Value::as_array)
            .is_some_and(|capabilities| {
                capabilities
                    .iter()
                    .any(|value| value == cortexkit_role_tool_display::TOOL_DISPLAY_CAPABILITY)
            })
    });
    let module = servers.next()?;
    if servers.next().is_some() {
        return None;
    }
    module["module_id"].as_str()
}
