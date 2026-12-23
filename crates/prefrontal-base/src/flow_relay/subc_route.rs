//! Unscoped Basal management transport for core's package client.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use subc_client_rs::{CallError, CallOptions, CloseRouteOptions, ConsumerOptions, RouteHandle};
use subc_protocol::error_codes::{MODULE_RELOADING, MODULE_REMOVED};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::sync::Mutex as AsyncMutex;

use super::{FlowCallFailure, FlowRoute, BASAL_MODULE_ID};
use crate::basal_core_client::BasalCoreDialer;
use crate::catalog_follower::CatalogConsumer;
use crate::peer_presence::PEER_CATALOG_TIMEOUT;
use crate::route_open::RouteOpenFailure;
use crate::route_open::{describe_call_error, route_open_failure};
use crate::scope_owner::upgrade_readiness;
use crate::BoxFuture;

/// Core's module id. Core owns every head's session scope, so it is both the
/// owner named in the scope selector and the identity the route is opened
/// as (the daemon admits a scoped open from the scope's owner).
const CORE_MODULE_ID: &str = prefrontal_core::MODULE_ID;
const ROUTE_OPEN_TIMEOUT: Duration = Duration::from_secs(20);
/// Longest wait for one basal answer. A dry run replays the flow's runs
/// against a scratch store, the slowest of the five operations.
const CALL_TIMEOUT: Duration = Duration::from_secs(50);

/// Budget for the management call, including one retry after a lost route.
pub const BASAL_MANAGEMENT_BOUND: Duration = Duration::from_secs(
    2 * (ROUTE_OPEN_TIMEOUT.as_secs() + CALL_TIMEOUT.as_secs()) + PEER_CATALOG_TIMEOUT.as_secs(),
);

/// Opens core-owned routes over one lazily connected consumer.
pub struct SubcFlowDialer {
    connection_file: PathBuf,
    consumer: Arc<AsyncMutex<Option<Arc<CatalogConsumer>>>>,
}

impl SubcFlowDialer {
    pub fn new(connection_file: PathBuf) -> Self {
        Self {
            consumer: Arc::new(AsyncMutex::new(None)),
            connection_file,
        }
    }

    async fn consumer(&self) -> Result<Arc<CatalogConsumer>, String> {
        let mut consumer = self.consumer.lock().await;
        if let Some(consumer) = consumer.as_ref() {
            return Ok(Arc::clone(consumer));
        }
        let connected = CatalogConsumer::connect(&self.connection_file, ConsumerOptions::default())
            .await
            .map_err(|error| format!("could not connect to the subc daemon: {error}"))?;
        let connected = Arc::new(connected);
        *consumer = Some(Arc::clone(&connected));
        Ok(connected)
    }
}

fn core_route_options() -> CallOptions {
    CallOptions {
        timeout: ROUTE_OPEN_TIMEOUT,
        ..CallOptions::default()
    }
}

impl BasalCoreDialer for SubcFlowDialer {
    fn open_core(&self) -> BoxFuture<'_, Result<Arc<dyn FlowRoute>, RouteOpenFailure>> {
        Box::pin(async move {
            let options = core_route_options();
            let consumer = self
                .consumer()
                .await
                .map_err(|message| RouteOpenFailure::ConnectionLost { message })?;
            // Package reconciliation is core's authority, not a head's. Do not
            // attach a scope selector or borrow a head's session identity.
            let handle = crate::route_open::open_route(
                &consumer,
                RouteTarget::ManagementSurface {
                    module_id: BASAL_MODULE_ID.to_string(),
                },
                BindIdentity::new(CORE_MODULE_ID, "basal-core-client"),
                options,
            )
            .await
            .map_err(route_open_failure)?;
            Ok(Arc::new(SubcFlowRoute { consumer, handle }) as Arc<dyn FlowRoute>)
        })
    }
}

/// Keep the transport's send status so the client can choose a safe retry.
/// `NotSent` and a stale local route handle mean no request reached Basal; a
/// route-loss Error or a missing reply does not prove the request was unsent.
pub fn call_failure(error: CallError) -> FlowCallFailure {
    if let Some(body) = crate::route_open::refusal_body(&error) {
        return FlowCallFailure::Refused(body.clone());
    }
    match error {
        CallError::RouteDead(body) if upgrade_readiness::is_upgrade_refusal(&body) => {
            FlowCallFailure::Refused(*body)
        }
        CallError::RouteDead(body) => {
            FlowCallFailure::RouteLost(format!("{}: {}", body.code, body.message))
        }
        // A Basal outage can leave us without knowing whether the operation
        // ran, even when the transport did not declare the route dead.
        CallError::Module(body)
            if matches!(body.code.as_str(), MODULE_RELOADING | MODULE_REMOVED)
                && !upgrade_readiness::is_upgrade_refusal(&body) =>
        {
            FlowCallFailure::RouteLost(format!("{}: {}", body.code, body.message))
        }
        CallError::Module(body) => FlowCallFailure::Refused(body),
        error @ (CallError::NotSent(_) | CallError::StaleRouteHandle(_)) => {
            FlowCallFailure::NotSent(describe_call_error(&error))
        }
        other => FlowCallFailure::RouteLost(describe_call_error(&other)),
    }
}

struct SubcFlowRoute {
    consumer: Arc<CatalogConsumer>,
    handle: RouteHandle,
}

impl FlowRoute for SubcFlowRoute {
    fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, FlowCallFailure>> {
        Box::pin(async move {
            let options = CallOptions {
                timeout: CALL_TIMEOUT,
                ..CallOptions::default()
            };
            self.consumer
                .request(&self.handle, body, options)
                .await
                .map_err(call_failure)
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if let Err(error) = self
                .consumer
                .close_handle(&self.handle, CloseRouteOptions::default())
                .await
            {
                eprintln!("[basal-core-client] route close failed: {error}");
            }
        })
    }
}

#[cfg(test)]
mod readiness_tests {
    use super::*;

    #[tokio::test]
    async fn production_basal_transport_passes_typed_upgrade_refusal_without_caching_it() {
        use crate::basal_core_client::{BasalCoreClient, BasalCoreError, PackageRegisterParams};
        use crate::flow_relay::test_support::read_frame;
        use serde_json::{json, Value};
        use subc_protocol::{Flags, Frame, FrameType, Priority};
        use subc_transport::{authenticate_server, write_frame};

        let scratch = prefrontal_core_store::ScratchDir::new("basal-fence-refusal");
        let file = scratch.path().join("subc.json");
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let key = [7; 32];
        let daemon_id = [9; 16];
        std::fs::write(
            &file,
            json!({
                "schema":1, "key":key, "daemon_id":daemon_id, "pid":std::process::id(),
                "daemon_ver":"0.46.0",
                "endpoints":[{"host":"127.0.0.1","port":listener.local_addr().unwrap().port()}]
            })
            .to_string(),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let refusal = upgrade_readiness::tests::upgrade_refusal();
        let wire_refusal = serde_json::to_value(&refusal).unwrap();
        let daemon = tokio::spawn(async move {
            let (mut wire, _) = listener.accept().await.unwrap();
            authenticate_server(&mut wire, &key, &daemon_id, "test", Duration::from_secs(5))
                .await
                .unwrap();
            let mut sends = 0;
            while let Some(frame) = read_frame(&mut wire).await.unwrap() {
                if frame.header.ty != FrameType::Request {
                    continue;
                }
                let request: Value = serde_json::from_slice(&frame.body).unwrap();
                let (ty, body) = if frame.header.channel == 0 {
                    assert_eq!(request["op"], "route.open");
                    (
                        FrameType::Response,
                        json!({"op":"route.open","route_channel":7,"route_epoch":3}),
                    )
                } else {
                    assert_eq!(request["method"], "package.register");
                    sends += 1;
                    if sends == 1 {
                        (FrameType::Error, wire_refusal.clone())
                    } else {
                        (
                            FrameType::Response,
                            json!({"result":{"package":"p","version":1,"code_hash":"h","new":true}}),
                        )
                    }
                };
                let response = Frame::build(
                    ty,
                    Flags::new(false, Priority::Passive, false),
                    frame.header.channel,
                    frame.header.epoch,
                    frame.header.corr,
                    serde_json::to_vec(&body).unwrap(),
                )
                .unwrap();
                write_frame(&mut wire, &response).await.unwrap();
                if sends == 2 {
                    return sends;
                }
            }
            sends
        });
        let core = BasalCoreClient::new(Arc::new(SubcFlowDialer::new(file)));
        let params = PackageRegisterParams {
            script: "return 1".into(),
            manifest: "{}".into(),
        };
        assert_eq!(
            core.package_register(&params).await,
            Err(BasalCoreError::Refused(refusal))
        );
        assert!(core.package_register(&params).await.unwrap().new);
        assert_eq!(daemon.await.unwrap(), 2);
    }
}
