use super::{
    catalog_decode_error, read_daemon_catalog_answers_for, read_daemon_catalog_for,
    shared_daemon_catalog_consumer, CatalogRead, CatalogSlot,
};
use crate::{forwarding_provider::tool_display::DisplayServer, op_error::ManagerOpError};
use cortexkit_role_tool_display::{TOOL_DISPLAY_CAPABILITY, WAKE_RECORD_DISPLAY_CAPABILITY};
use serde_json::Value;
use std::{path::Path, time::Duration};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};

pub(crate) async fn tool_display_server(
    path: &Path,
    slot: &CatalogSlot,
) -> Result<Option<DisplayServer>, ManagerOpError> {
    match read_daemon_catalog_for(path, slot, "", TOOL_DISPLAY_CAPABILITY).await? {
        CatalogRead::Typed(snapshot) => {
            snapshot.answers.as_ref().map_err(catalog_decode_error)?;
            Ok(snapshot.tool_display.clone())
        }
        CatalogRead::Raw(modules) => Ok(crate::forwarding_provider::tool_display::display_server(
            &modules,
        )
        .map(|module| DisplayServer::new(module.to_owned()))),
    }
}

pub(crate) async fn wake_display_server(
    path: &Path,
    slot: &CatalogSlot,
) -> Result<Option<String>, ManagerOpError> {
    Ok(
        read_daemon_catalog_answers_for(path, slot, WAKE_RECORD_DISPLAY_CAPABILITY)
            .await?
            .wake_display_server,
    )
}

pub(crate) async fn call_display(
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
