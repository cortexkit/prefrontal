//! Process-wide management transports, separated by the caller's bind identity.

use crate::catalog_follower::CatalogConsumer;
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock},
};
use subc_client_rs::{CallError, CallOptions, ConsumerOptions, RouteHandle};
use subc_protocol::ErrorBody;
use subc_protocol::{BindIdentity, RouteTarget};

type RouteKey = (PathBuf, String);
type RouteEntries = Vec<(RouteKey, Arc<ManagementRoute>)>;

struct Connection {
    consumer: Arc<CatalogConsumer>,
    route: Option<RouteHandle>,
}

pub struct ManagementRoute {
    connection_file: PathBuf,
    identity: BindIdentity,
    connection: tokio::sync::Mutex<Option<Connection>>,
}

#[derive(Debug)]
pub enum RouteError {
    Connect(String),
    Open(CallError),
    Request(CallError),
}

impl std::fmt::Display for RouteError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Connect(error) => formatter.write_str(error),
            Self::Open(error) | Self::Request(error) => error.fmt(formatter),
        }
    }
}

#[derive(Clone, Copy)]
pub enum Retry {
    Transport,
    // A relay mutation may have committed when its reply was lost.
    BeforeRequest,
}

/// Whether the request surely never reached Entorhinal, so that sending it
/// again can't do its work twice. After Entorhinal restarts, the first call on
/// the old route ends this way.
fn never_sent(error: &CallError) -> bool {
    matches!(error, CallError::StaleRouteHandle(_)) || error.never_forwarded() == Some(true)
}

impl ManagementRoute {
    pub fn shared(connection_file: &Path, identity: BindIdentity) -> Arc<Self> {
        static ENTRIES: OnceLock<Mutex<RouteEntries>> = OnceLock::new();
        let key = (
            connection_file.to_path_buf(),
            serde_json::to_string(&identity).expect("bind identity serializes"),
        );
        let mut entries = ENTRIES.get_or_init(Default::default).lock().unwrap();
        if let Some((_, route)) = entries.iter().find(|(candidate, _)| *candidate == key) {
            return Arc::clone(route);
        }
        let route = Arc::new(Self::new(connection_file, identity));
        entries.push((key, Arc::clone(&route)));
        route
    }

    fn new(connection_file: &Path, identity: BindIdentity) -> Self {
        Self {
            connection_file: connection_file.to_path_buf(),
            identity,
            connection: tokio::sync::Mutex::new(None),
        }
    }

    async fn connect(&self, cached: &mut Option<Connection>) -> Result<(), RouteError> {
        if cached.is_none() {
            let consumer =
                CatalogConsumer::connect(&self.connection_file, ConsumerOptions::default())
                    .await
                    .map_err(|error| RouteError::Connect(error.to_string()))?;
            *cached = Some(Connection {
                consumer: Arc::new(consumer),
                route: None,
            });
        }
        Ok(())
    }

    pub async fn consumer(&self) -> Result<Arc<CatalogConsumer>, RouteError> {
        let mut cached = self.connection.lock().await;
        self.connect(&mut cached).await?;
        Ok(Arc::clone(&cached.as_ref().unwrap().consumer))
    }

    pub async fn call(
        &self,
        body: Vec<u8>,
        open_options: CallOptions,
        request_options: CallOptions,
        retry: Retry,
    ) -> Result<Vec<u8>, RouteError> {
        // Like paged history imports, calls serialize through one slot so a
        // failed generation cannot evict a replacement opened by another call.
        let mut cached = self.connection.lock().await;
        for attempt in 0..2 {
            let result = async {
                self.connect(&mut cached).await?;
                let connection = cached.as_mut().unwrap();
                if connection.route.is_none() {
                    connection.route = Some(
                        crate::route_open::open_route(
                            &connection.consumer,
                            RouteTarget::ManagementSurface {
                                module_id: "entorhinal".into(),
                            },
                            self.identity.clone(),
                            open_options.clone(),
                        )
                        .await
                        .map_err(RouteError::Open)?,
                    );
                }
                connection
                    .consumer
                    .request(
                        connection.route.as_ref().unwrap(),
                        body.clone(),
                        request_options.clone(),
                    )
                    .await
                    .map_err(RouteError::Request)
            }
            .await;
            match result {
                Ok(bytes) => return Ok(bytes),
                Err(error) => {
                    // A module refusal says nothing about the transport's
                    // health. Keep the route, even for transient module codes.
                    if matches!(
                        &error,
                        RouteError::Open(CallError::Module(_))
                            | RouteError::Request(CallError::Module(_))
                    ) {
                        return Err(error);
                    }
                    *cached = None;
                    if attempt == 0
                        && (matches!(retry, Retry::Transport)
                            || !matches!(&error, RouteError::Request(sent) if !never_sent(sent)))
                    {
                        continue;
                    }
                    return Err(error);
                }
            }
        }
        unreachable!("the second attempt always returns")
    }
}

#[derive(Debug)]
pub enum RelayFailure {
    Refused(ErrorBody),
    /// Refusal on core's fixed Entorhinal route; requires `entorhinal` to be
    /// configured with `reserved:true` in the daemon (see responder verification).
    VerifiedEntorhinalRefusal(ErrorBody),
    NotSent(String),
    OutcomeUnknown(String),
}

pub fn classify_call_error(error: CallError) -> RelayFailure {
    match error {
        CallError::Module(body) => RelayFailure::Refused(body),
        e @ (CallError::NotSent(_) | CallError::StaleRouteHandle(_)) => {
            RelayFailure::NotSent(e.to_string())
        }
        e => RelayFailure::OutcomeUnknown(e.to_string()),
    }
}

#[cfg(test)]
mod tests;
