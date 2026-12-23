//! One lazily connected daemon consumer for searches and withdrawals. Route
//! admission and request delivery are separate so failures retain send proof.

use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use prefrontal_core_store::relay_record::RelayContext;
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions, ConsumerOptions, ScopeSelector, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::sync::Mutex;

use super::{BoxFuture, PlexusCallFailure, PlexusNotSent, PlexusToolCall};
use crate::outbound_scope::ScopedOpen;
use crate::scope_owner::upgrade_readiness::current_readiness_owner;
use crate::scope_owner::{upgrade_readiness as readiness, RunScopeOwner};

const CALL_TIMEOUT: Duration = Duration::from_secs(25);

trait PlexusConnection: Send + Sync {
    fn call<'a>(
        &'a self,
        frame: Vec<u8>,
        context: Option<&'a RelayContext>,
        may_have_sent: &'a AtomicBool,
        scope: Option<(ScopeSelector, readiness::Turn<'a>)>,
    ) -> BoxFuture<'a, Result<Value, PlexusCallFailure>>;
}

trait PlexusConnector: Send + Sync {
    fn connect(&self) -> BoxFuture<'_, Result<Arc<dyn PlexusConnection>, PlexusCallFailure>>;
}

/// Connecting is serialized once; calls never hold the connection-cache lock
/// across route open or execution. The SDK owns reconnects and caches routes
/// by their bind identity and full scope selector, including the epoch.
pub struct LazyPlexusToolCall {
    connector: Arc<dyn PlexusConnector>,
    connection: Mutex<Option<Arc<dyn PlexusConnection>>>,
}

impl LazyPlexusToolCall {
    pub fn new(connection_file: PathBuf, project_root: PathBuf) -> Self {
        Self::with_connector(Arc::new(SubcPlexusConnector {
            connection_file,
            project_root,
        }))
    }

    fn with_connector(connector: Arc<dyn PlexusConnector>) -> Self {
        Self {
            connector,
            connection: Mutex::new(None),
        }
    }

    async fn send(
        &self,
        frame: Vec<u8>,
        context: Option<&RelayContext>,
        may_have_sent: &AtomicBool,
    ) -> Result<Value, PlexusCallFailure> {
        if let Some(context) = context {
            crate::outbound_scope::check_relay_context(context, "plexus")
                .map_err(PlexusCallFailure::not_sent_refusal)?;
        }
        let selector = context
            .map(|context| crate::relay_custody::selector(context, "plexus"))
            .transpose()
            .map_err(PlexusCallFailure::not_sent_refusal)?
            .flatten();
        let owner = current_readiness_owner();
        let scope = if let Some(selector) = selector {
            let (target, identity) = plexus_route(context);
            let turn = readiness::Turn::acquire(
                owner.as_deref().and_then(RunScopeOwner::upgrade_readiness),
                readiness::outgoing_key(&target, &identity, &selector),
                Some(readiness::deadline(CALL_TIMEOUT)),
            )
            .await
            .map_err(CallError::from)
            .map_err(open_failure)?;
            turn.ready(Some(&selector))
                .await
                .map_err(CallError::from)
                .map_err(open_failure)?;
            Some((selector, turn))
        } else {
            None
        };
        let connection = {
            let mut cached = self.connection.lock().await;
            if cached.is_none() {
                *cached = Some(self.connector.connect().await?);
            }
            Arc::clone(cached.as_ref().expect("connected above"))
        };
        connection.call(frame, context, may_have_sent, scope).await
    }
}

impl PlexusToolCall for LazyPlexusToolCall {
    fn call(&self, frame: Vec<u8>) -> BoxFuture<'_, Result<Value, PlexusCallFailure>> {
        Box::pin(async move { self.send(frame, None, &AtomicBool::new(false)).await })
    }

    fn call_scoped<'a>(
        &'a self,
        frame: Vec<u8>,
        context: &'a RelayContext,
    ) -> BoxFuture<'a, Result<Value, PlexusCallFailure>> {
        Box::pin(async move {
            self.send(frame, Some(context), &AtomicBool::new(false))
                .await
        })
    }

    fn call_scoped_with_progress<'a>(
        &'a self,
        frame: Vec<u8>,
        context: &'a RelayContext,
        may_have_sent: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, PlexusCallFailure>> {
        Box::pin(self.send(frame, Some(context), may_have_sent))
    }
}

struct SubcPlexusConnector {
    connection_file: PathBuf,
    project_root: PathBuf,
}

impl PlexusConnector for SubcPlexusConnector {
    fn connect(&self) -> BoxFuture<'_, Result<Arc<dyn PlexusConnection>, PlexusCallFailure>> {
        Box::pin(async move {
            let consumer = SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
                .await
                .map_err(|e| PlexusCallFailure::NotSent(e.to_string().into()))?;
            Ok(Arc::new(SubcPlexusConnection {
                consumer: Arc::new(consumer),
                project_root: self.project_root.clone(),
            }) as Arc<dyn PlexusConnection>)
        })
    }
}

struct SubcPlexusConnection {
    consumer: Arc<SubcConsumer>,
    project_root: PathBuf,
}

impl SubcPlexusConnection {}

fn plexus_route(context: Option<&RelayContext>) -> (RouteTarget, BindIdentity) {
    let target = RouteTarget::ToolProvider {
        module_id: "plexus".into(),
    };
    let identity = match context {
        Some(context) => BindIdentity::new(
            crate::llm_runner_consumer::tool_route_harness(&context.harness),
            &context.session,
        ),
        None => BindIdentity::new(prefrontal_core::MODULE_ID, "plexus-web-search"),
    };
    (target, identity)
}

fn open_failure(error: CallError) -> PlexusCallFailure {
    route_failure(crate::route_open::route_open_failure(error))
}

fn route_failure(failure: crate::route_open::RouteOpenFailure) -> PlexusCallFailure {
    let cause = failure.cause();
    // Even a lost route.open reply cannot have delivered the tool request:
    // request() is called only after the handle is returned successfully.
    let message = format!("{}: {}", cause.code, cause.message);
    let refusal = match failure {
        crate::route_open::RouteOpenFailure::ConnectionLost { .. }
        | crate::route_open::RouteOpenFailure::RefusedUncoded { .. } => None,
        _ => Some(subc_protocol::ErrorBody::new(cause.code, cause.message)),
    };
    PlexusCallFailure::NotSent(PlexusNotSent { message, refusal })
}

fn request_result(reply: Result<Vec<u8>, CallError>) -> Result<Value, PlexusCallFailure> {
    match reply {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map_err(|e| PlexusCallFailure::OutcomeUnknown(format!("unreadable reply: {e}"))),
        Err(CallError::Module(error)) => Ok(json!({"error": error})),
        Err(error @ (CallError::NotSent(_) | CallError::StaleRouteHandle(_))) => {
            Err(PlexusCallFailure::NotSent(error.to_string().into()))
        }
        Err(error) => Err(PlexusCallFailure::OutcomeUnknown(error.to_string())),
    }
}

impl PlexusConnection for SubcPlexusConnection {
    fn call<'a>(
        &'a self,
        frame: Vec<u8>,
        context: Option<&'a RelayContext>,
        may_have_sent: &'a AtomicBool,
        scope: Option<(ScopeSelector, readiness::Turn<'a>)>,
    ) -> BoxFuture<'a, Result<Value, PlexusCallFailure>> {
        Box::pin(async move {
            let attributes = match context {
                Some(context) => crate::outbound_scope::check_relay_context(context, "plexus")
                    .map_err(PlexusCallFailure::not_sent_refusal)?,
                None => subc_protocol::scope::ScopeAttributes::default(),
            };

            let (target, identity) = plexus_route(context);
            crate::project_root_guard::check_project_root(
                context.map_or(self.project_root.as_path(), |context| {
                    Path::new(&context.project_root)
                }),
                "web_search_relay::call",
            )
            .map_err(|error| open_failure(CallError::Module(error.into())))?;
            let options = crate::tool_provider_route::v1(CallOptions {
                timeout: CALL_TIMEOUT,
                ..CallOptions::default()
            });
            let options = options
                .with_consumer_capability(cortexkit_role_tool_provider::TOOL_RESULT_V1_CAPABILITY)
                .and_then(|options| {
                    options.with_consumer_capability(cortexkit_role_tool_provider::HELD_REPLY_V1)
                })
                .and_then(|options| {
                    options.with_consumer_capability(cortexkit_role_tool_provider::CALL_YIELD_V1)
                })
                .expect("constant consumer capabilities");
            let send_options = CallOptions {
                timeout: CALL_TIMEOUT + Duration::from_secs(2),
                ..CallOptions::default()
            };
            if let Some((selector, mut turn)) = scope {
                let open =
                    ScopedOpen::new(target, "plexus", identity, selector, &attributes, options)
                        .map_err(open_failure)?;
                loop {
                    let bound = open
                        .bind(&self.consumer, &mut turn, None)
                        .await
                        .map_err(open_failure)?;
                    let request = self.request(
                        bound.handle,
                        frame.clone(),
                        may_have_sent,
                        turn.options(send_options.clone()),
                    );
                    if let Some(result) = turn.start(bound.generation, true, request).await {
                        return result;
                    }
                }
            }
            let handle = crate::route_open::open_route(&self.consumer, target, identity, options)
                .await
                .map_err(open_failure)?;
            self.request(handle, frame, may_have_sent, send_options)
                .await
        })
    }
}

impl SubcPlexusConnection {
    async fn request(
        &self,
        handle: subc_client_rs::RouteHandle,
        frame: Vec<u8>,
        may_have_sent: &AtomicBool,
        options: CallOptions,
    ) -> Result<Value, PlexusCallFailure> {
        may_have_sent.store(true, Ordering::SeqCst);
        let consumer = self.consumer.clone();
        let (caller, mut dropped) = tokio::sync::watch::channel(());
        let started = readiness::start_background(async move {
            let (cancel, reply) = consumer.request_cancellable(&handle, frame, options);
            tokio::pin!(reply);
            tokio::select! {
                biased;
                _ = dropped.changed() => {},
                result = &mut reply => return request_result(result),
                () = tokio::time::sleep(CALL_TIMEOUT) => {},
            }
            let _ = cancel.cancel().await;
            Err(PlexusCallFailure::OutcomeUnknown(
                "The search was cancelled or reached its reply limit, so no results came back."
                    .into(),
            ))
        })
        .await;
        let result = match started {
            Ok(result) => result,
            Err(task) => task
                .await
                .map_err(|error| PlexusCallFailure::OutcomeUnknown(error.to_string()))?,
        };
        drop(caller);
        // Do not close a cached route per call: concurrent calls under the
        // same scope can share it. Scope revocation closes scoped routes.
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn tool_result_v1_fixture_bytes_survive_transport_decoding() {
        for (name, bytes) in crate::web_search_relay::fixtures::REPLIES {
            assert_eq!(
                request_result(Ok(bytes.as_bytes().to_vec())).unwrap(),
                serde_json::from_str::<Value>(bytes).unwrap(),
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn plexus_tool_provider_routes_declare_v1_for_scoped_and_unscoped_ops() {
        plexus_routes("opencode", "opencode").await;
    }

    #[tokio::test]
    async fn broca_runner_head_search_and_withdrawal_use_runner_tool_routes() {
        plexus_routes("broca", "runner").await;
    }

    async fn plexus_routes(harness: &str, provider_harness: &str) {
        use crate::flow_relay::test_support::read_frame;
        use subc_protocol::{Flags, Frame, FrameType, Priority};
        use subc_transport::{authenticate_server, write_frame};

        let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let path = scratch.path().join("subc.json");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let key = [7_u8; 32];
        let daemon_id = [0_u8; 16];
        std::fs::write(&path, serde_json::to_vec(&json!({
            "schema":1,"endpoints":[{"host":"127.0.0.1","port":listener.local_addr().unwrap().port()}],
            "key":key,"daemon_id":daemon_id,"pid":std::process::id(),"daemon_ver":"0.46.0"
        })).unwrap()).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            authenticate_server(
                &mut stream,
                &key,
                &daemon_id,
                "test",
                Duration::from_secs(5),
            )
            .await
            .unwrap();
            let mut opens = Vec::new();
            let mut calls = Vec::new();
            while calls.len() < 4 {
                let frame = read_frame(&mut stream).await.unwrap().unwrap();
                if frame.header.ty != FrameType::Request {
                    continue;
                }
                let body: Value = serde_json::from_slice(&frame.body).unwrap();
                let reply = if frame.header.channel == 0 {
                    assert_eq!(body["op"], "route.open");
                    opens.push(body);
                    json!({"op":"route.open","route_channel":6 + opens.len(),"route_epoch":3})
                } else {
                    calls.push(body);
                    json!({"result":{}})
                };
                write_frame(
                    &mut stream,
                    &Frame::build(
                        FrameType::Response,
                        Flags::new(false, Priority::Passive, false),
                        frame.header.channel,
                        frame.header.epoch,
                        frame.header.corr,
                        serde_json::to_vec(&reply).unwrap(),
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
            }
            (opens, calls)
        });
        let connection = LazyPlexusToolCall::new(
            path,
            prefrontal_test_support::test_absolute_path!("/tmp/project").into(),
        );
        let mut context = context(1);
        context.harness = harness.into();
        for (name, context) in [
            ("web_search", None),
            ("web_search", Some(&context)),
            ("code_search", Some(&context)),
            ("tool.withdraw", Some(&context)),
        ] {
            connection
                .send(frame(name), context, &AtomicBool::new(false))
                .await
                .unwrap();
        }
        let (opens, calls) = server.await.unwrap();
        assert_eq!(calls.len(), 4);
        assert_eq!(calls[2]["name"], "code_search");
        assert_eq!(
            opens.len(),
            2,
            "the withdrawal reuses the scoped call route"
        );
        assert!(opens[0].get("scope").is_none());
        assert!(opens[1].get("scope").is_some());
        assert_eq!(opens[1]["identity"]["harness"], provider_harness);
        assert_eq!(opens[1]["identity"]["session"], context.session);
        assert_eq!(
            opens[1]["scope"],
            json!({"owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},"ref":"scope-ref","scope_epoch":1})
        );
        assert_eq!(context.harness, harness);
        for open in opens {
            assert!(open.get("consumer_identity").is_none());
            assert_eq!(
                open["target"],
                json!({"kind":"tool_provider","module_id":"plexus"})
            );
            assert_eq!(open["role_versions"], json!({"tool-provider":"v1"}));
        }
    }

    struct StubConnection {
        calls: std::sync::Mutex<Vec<(Value, Option<RelayContext>)>>,
        replies: std::sync::Mutex<Vec<Result<Value, PlexusCallFailure>>>,
    }
    impl PlexusConnection for StubConnection {
        fn call<'a>(
            &'a self,
            frame: Vec<u8>,
            context: Option<&'a RelayContext>,
            may_have_sent: &'a AtomicBool,
            _scope: Option<(ScopeSelector, readiness::Turn<'a>)>,
        ) -> BoxFuture<'a, Result<Value, PlexusCallFailure>> {
            Box::pin(async move {
                let reply = self.replies.lock().unwrap().remove(0);
                if !matches!(reply, Err(PlexusCallFailure::NotSent(_))) {
                    may_have_sent.store(true, Ordering::SeqCst);
                    self.calls
                        .lock()
                        .unwrap()
                        .push((serde_json::from_slice(&frame).unwrap(), context.cloned()));
                }
                reply
            })
        }
    }
    struct StubConnector {
        connects: AtomicUsize,
        connection: Arc<StubConnection>,
    }
    impl PlexusConnector for StubConnector {
        fn connect(&self) -> BoxFuture<'_, Result<Arc<dyn PlexusConnection>, PlexusCallFailure>> {
            Box::pin(async move {
                self.connects.fetch_add(1, Ordering::SeqCst);
                tokio::task::yield_now().await;
                Ok(self.connection.clone() as Arc<dyn PlexusConnection>)
            })
        }
    }
    fn stub(
        replies: Vec<Result<Value, PlexusCallFailure>>,
    ) -> (LazyPlexusToolCall, Arc<StubConnector>) {
        let connector = Arc::new(StubConnector {
            connects: AtomicUsize::new(0),
            connection: Arc::new(StubConnection {
                calls: std::sync::Mutex::new(Vec::new()),
                replies: std::sync::Mutex::new(replies),
            }),
        });
        (
            LazyPlexusToolCall::with_connector(connector.clone()),
            connector,
        )
    }
    fn context(epoch: u64) -> RelayContext {
        RelayContext {
            session: "head".into(),
            harness: "opencode".into(),
            project_root: prefrontal_test_support::test_absolute_path!("/tmp/project").into(),
            project_id: None,
            facts: Value::Null,
            origin: None,
            scope: Some(
                json!({"owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},"ref":"scope-ref","scope_epoch":epoch,"kind":"head"}),
            ),
        }
    }
    fn frame(name: &str) -> Vec<u8> {
        serde_json::to_vec(&json!({"name":name,"arguments":{}})).unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn warm_plexus_holds_before_send_proof_and_never_sends_withdrawn_work() {
        use readiness::{
            tests::{Owner, Registered},
            Publication, Readiness,
        };
        let owner = Arc::new(Owner::new(Readiness::Ready(0)));
        let _registered = Registered::install(owner.clone());
        let (port, connector) = stub(vec![Ok(json!({})); 2]);
        let context = context(1);
        port.call_scoped(frame("warm"), &context).await.unwrap();
        owner.set(Readiness::Waiting, Publication::Current);
        let dropped = AtomicBool::new(false);
        let mut withdrawn =
            Box::pin(port.call_scoped_with_progress(frame("withdrawn"), &context, &dropped));
        assert!(futures_util::poll!(&mut withdrawn).is_pending());
        drop(withdrawn);
        let sent = AtomicBool::new(false);
        let mut held = Box::pin(crate::outbound_scope::core_plexus_call_scoped(
            &port,
            frame("held"),
            &context,
            Some(&sent),
        ));
        assert!(futures_util::poll!(&mut held).is_pending());
        owner.set(Readiness::Ready(1), Publication::Pending);
        assert!(futures_util::poll!(&mut held).is_pending());
        assert!(!sent.load(Ordering::SeqCst));
        assert!(!dropped.load(Ordering::SeqCst));
        owner.set(Readiness::Ready(1), Publication::Current);
        held.await.unwrap();
        assert!(sent.load(Ordering::SeqCst));
        assert_eq!(
            connector
                .connection
                .calls
                .lock()
                .unwrap()
                .iter()
                .map(|(body, _)| body["name"].clone())
                .collect::<Vec<_>>(),
            ["warm", "held"]
        );
        assert_eq!(connector.connects.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn scoped_plexus_guard_refuses_flows_before_connect_or_cached_reuse_and_preserves_not_sent(
    ) {
        let (port, connector) = stub(vec![Ok(json!({"result":{}})); 2]);
        let mut flow = context(1);
        flow.scope.as_mut().unwrap()["attributes"] = json!({"flow_id":"flow-plexus"});
        let head = context(1);
        for (context, refused) in [(&flow, true), (&head, false), (&flow, true), (&head, false)] {
            let progress = AtomicBool::new(false);
            let before = connector.connection.calls.lock().unwrap().len();
            let result = crate::outbound_scope::core_plexus_call_scoped(
                &port,
                frame("web_search"),
                context,
                Some(&progress),
            )
            .await;
            if refused {
                let error = result.unwrap_err();
                assert!(matches!(error, PlexusCallFailure::NotSent(_)));
                let error = error.into_withdrawal_error();
                assert_eq!(
                    error.code,
                    crate::outbound_scope::FLOW_SCOPE_NOT_CARRIED_BY_CORE
                );
                assert_eq!(error.detail.as_ref().unwrap()["flow_id"], "flow-plexus");
                assert_eq!(error.detail.as_ref().unwrap()["target_module"], "plexus");
                assert!(!progress.load(Ordering::SeqCst));
                assert_eq!(connector.connection.calls.lock().unwrap().len(), before);
                assert_eq!(
                    connector.connects.load(Ordering::SeqCst),
                    usize::from(before > 0)
                );
            } else {
                result.unwrap();
                assert!(progress.load(Ordering::SeqCst));
                assert_eq!(connector.connection.calls.lock().unwrap().len(), before + 1);
            }
        }
        // Direct users of the production lazy adapter cannot bypass the wrapper.
        let unavailable =
            LazyPlexusToolCall::new("/nonexistent/subc.json".into(), "/tmp/project".into());
        let error = unavailable
            .call_scoped(frame("tool.withdraw"), &flow)
            .await
            .unwrap_err();
        assert_eq!(
            error.into_withdrawal_error().code,
            crate::outbound_scope::FLOW_SCOPE_NOT_CARRIED_BY_CORE
        );
    }

    #[tokio::test]
    async fn scoped_searches_and_withdrawals_share_one_lazy_connection_even_concurrently() {
        let (port, connector) = stub(vec![Ok(json!({})); 3]);
        let (first, second) = (context(1), context(2));
        let results = tokio::join!(
            port.call_scoped(frame("web_search"), &first),
            port.call_scoped(frame("web_search"), &second),
            port.call_scoped(frame("tool.withdraw"), &first)
        );
        assert!(results.0.is_ok() && results.1.is_ok() && results.2.is_ok());
        assert_eq!(connector.connects.load(Ordering::SeqCst), 1);
        let calls = connector.connection.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(
            calls
                .iter()
                .filter(|(frame, _)| frame["name"] == "web_search")
                .count(),
            2
        );
        assert_eq!(
            calls
                .iter()
                .filter(|(frame, _)| frame["name"] == "tool.withdraw")
                .count(),
            1
        );
        assert!(calls
            .iter()
            .all(|(_, context)| context.as_ref().unwrap().scope.is_some()));
        assert!(calls.iter().any(
            |(_, context)| context.as_ref().unwrap().scope.as_ref().unwrap()["scope_epoch"] == 2
        ));
    }

    #[tokio::test]
    async fn failed_route_open_is_not_sent_and_keeps_the_shared_connection_for_retry() {
        let (port, connector) = stub(vec![
            Err(PlexusCallFailure::NotSent(
                "plexus is not registered on this daemon".into(),
            )),
            Ok(json!({"result":{}})),
        ]);
        let context = context(1);
        let progress = AtomicBool::new(false);
        assert!(matches!(
            port.call_scoped_with_progress(frame("web_search"), &context, &progress)
                .await,
            Err(PlexusCallFailure::NotSent(_))
        ));
        assert!(!progress.load(Ordering::SeqCst));
        assert!(port
            .call_scoped(frame("web_search"), &context)
            .await
            .is_ok());
        assert_eq!(connector.connects.load(Ordering::SeqCst), 1);
        assert_eq!(connector.connection.calls.lock().unwrap().len(), 1);
    }

    #[test]
    fn route_open_and_request_errors_keep_their_transport_proof() {
        let ended = open_failure(CallError::Module(subc_protocol::ErrorBody::new(
            "scope_ended",
            "scope ended",
        )));
        assert!(matches!(&ended, PlexusCallFailure::NotSent(_)));
        assert_eq!(
            ended.into_withdrawal_error().code,
            "scope_ended",
            "a terminal scope refusal must not become a transient withdrawal retry"
        );
        assert!(matches!(
            open_failure(CallError::Module(subc_protocol::ErrorBody::new(
                "unknown_module",
                "plexus is not registered"
            ))),
            PlexusCallFailure::NotSent(_)
        ));
        assert!(matches!(
            open_failure(CallError::OutcomeUnknown(Box::new(std::io::Error::other(
                "route.open reply lost"
            )))),
            PlexusCallFailure::NotSent(_)
        ));
        assert!(matches!(
            request_result(Err(CallError::NotSent(Box::new(std::io::Error::other(
                "no bytes left transport"
            ))))),
            Err(PlexusCallFailure::NotSent(_))
        ));
        assert!(matches!(
            request_result(Err(CallError::OutcomeUnknown(Box::new(
                std::io::Error::other("request reply lost")
            )))),
            Err(PlexusCallFailure::OutcomeUnknown(_))
        ));
    }
}
