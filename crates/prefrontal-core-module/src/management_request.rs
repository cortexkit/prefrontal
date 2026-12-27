//! The management-surface half of `CoreHandler::handle_request_inner`.
use super::*;
use operations::{Op, Through};

pub(crate) mod manager;
mod module_services;
mod people;
pub(super) mod refusal_causes;
pub(super) mod refusal_facts;
mod runner_heads;
mod runtime;
mod serve;
mod store;

#[path = "sidekick_module_stop/route.rs"]
mod sidekick_module_stop_route;

// Match the feature set used for the management wire tests and fixture.
#[cfg(all(test, feature = "test-support", not(feature = "heap-profile")))]
mod recording;

/// Entorhinal calls the catalog consumer over an internal service of its own,
/// whose operations aren't in the manifest.
fn catalog_consumer_request(route: Option<&RouteContext>, method: &str) -> bool {
    method.starts_with("catalog_consumer.")
        || route.is_some_and(|route| route.surface == RouteSurface::CatalogConsumer)
}

pub(super) struct Request<'a> {
    pub(super) handler: &'a CoreHandler,
    pub(super) ctx: RequestCtx,
    pub(super) envelope: MethodEnvelope,
    pub(super) state: Arc<CoreState>,
    pub(super) route_context: Option<RouteContext>,
    pub(super) connection: u64,
    chat_request_hash: Option<[u8; 32]>,
    work_actor: Option<authority::WorkActor>,
    confirmed: bool,
}

impl CoreHandler {
    /// Serve one management-surface request. Imports, push confirmations,
    /// own-caller services, scoped awaited work and worker escapes can already
    /// have answered in `handle_request_inner`. Agent data and the catalog
    /// consumer use internal services, not the published management surface.
    ///
    /// The caller boxes this future, and the match boxes each arm separately:
    /// unoptimized builds reserve a stack slot for every future they await.
    /// Keeping management inline overflowed the worker stack even for tools.
    pub(super) async fn handle_management_request(
        &self,
        ctx: RequestCtx,
        envelope: serde_json::Result<MethodEnvelope>,
        state: Arc<CoreState>,
        route_context: Option<RouteContext>,
        connection: u64,
        chat_request_hash: Option<[u8; 32]>,
    ) -> HandlerOutcome {
        let envelope = match envelope {
            Ok(e) => e,
            Err(e) => {
                return error_outcome(
                    "invalid_request",
                    format!("route request body has no decodable method: {e}"),
                )
            }
        };

        if let Some(outcome) = prefrontal_base::heap_future::heap_future(|| {
            entorhinal_routes::agent_data(
                &state,
                route_context.as_ref(),
                &envelope,
                &self.inner.connection_file_path,
            )
        })
        .await
        {
            return outcome;
        }

        // The Fonso's own tools can call additional names; the management
        // surface reaches only published rows.
        let op = Op::from_name(&envelope.method).filter(|op| op.row().published);
        let catalog = catalog_consumer_request(route_context.as_ref(), &envelope.method);
        let mut request = Request {
            handler: self,
            ctx,
            envelope,
            state,
            route_context,
            connection,
            chat_request_hash,
            work_actor: None,
            confirmed: false,
        };

        // The catalog receiver takes even unlisted names, but early app and
        // module operations still win on a catalog bind. Refresh can defer to
        // the catalog receiver after trying its module route.
        if catalog && op.is_none_or(|op| op.row().through > Through::Breaker) {
            return request.catalog_consumer(Through::Nothing).await;
        }
        let Some(op) = op else {
            return request.unknown().await;
        };
        if let Err(refusal) = request.check(Through::Nothing, op.row().through).await {
            return refusal;
        }
        serve::serve(op, request).await
    }
}

impl Request<'_> {
    async fn unknown(self) -> HandlerOutcome {
        // The end-to-end harness has no other way to the tools' calls.
        #[cfg(any(test, feature = "test-support"))]
        if let Some(route) = self
            .route_context
            .as_ref()
            .filter(|_| prefrontal_campaign::campaign::scaffolding::diagnostics_enabled())
        {
            let method = &self.envelope.method;
            let result = if let Some(op) = Op::from_name(method) {
                prefrontal_base::heap_future::heap_future(|| {
                    core_op(&self.state, route, op, self.envelope.params)
                })
                .await
            } else {
                // Older end-to-end fixtures still call store operations that
                // have no management row. The shipped surface does not admit them.
                let result = prefrontal_base::heap_future::heap_future(|| {
                    codemode_head_runtime::op(&self.state, route, method, self.envelope.params)
                })
                .await;
                if method.starts_with("work.") {
                    if let Ok(value) = &result {
                        prefrontal_core_module::forwarding_provider::tool_display::note_work(value);
                    }
                }
                result
            };
            return match result {
                Ok(result) => result_outcome(result),
                Err(error) => error_body_outcome(error),
            };
        }
        let unknown = op_error::ManagerOpError::unknown(&self.envelope.method);
        error_outcome(unknown.code, unknown.message)
    }

    async fn catalog_consumer(mut self, checked: Through) -> HandlerOutcome {
        if let Err(refusal) = self.check(checked, Through::PlainWrites).await {
            return refusal;
        }
        if !self
            .route_context
            .as_ref()
            .is_some_and(|route| route.surface == RouteSurface::CatalogConsumer)
        {
            return error_outcome("catalog_entorhinal_required", "catalog consumer calls require verified reserved:entorhinal on the catalog-consumer internal service");
        }
        let Some(catalog) = &self.state.catalog else {
            return error_outcome("catalog_unavailable", "catalog consumer is unavailable");
        };
        match catalog
            .internal(
                self.route_context
                    .as_ref()
                    .and_then(|route| route.carrier.as_ref()),
                &self.envelope.method,
                self.envelope.params,
            )
            .await
        {
            Ok(value) => result_outcome(value),
            Err(refusal) => catalog_refusal_outcome(refusal),
        }
    }

    /// Run only the common checks after `checked`, up to and including `through`.
    async fn check(&mut self, checked: Through, through: Through) -> Result<(), HandlerOutcome> {
        let needs = |step| checked < step && step <= through;
        let route = self.route_context.as_ref();
        if needs(Through::Breaker) {
            if let Some(refusal) =
                breaker_method_gate(self.state.breaker.as_ref(), &self.envelope.method)
            {
                return Err(refusal);
            }
        }
        if needs(Through::Settings) && self.state.breaker.is_none() {
            if let Some(refusal) =
                project_config_refusal(&self.state.manager, route, Some(&self.envelope.method))
                    .await
            {
                return Err(error_outcome(refusal.token(), refusal.message()));
            }
        }
        if needs(Through::PlainWrites) {
            if let Some(refusal) =
                operator_confirmation::plain_write_refusal(route, &self.envelope.method)
            {
                return Err(refusal);
            }
        }
        if needs(Through::Admission) {
            self.work_actor = admit_read_request(
                &self.state,
                &self.handler.inner.module_id,
                route,
                &mut self.envelope,
                SessionStateStamp::Run,
            )?;
        }
        if needs(Through::All) {
            // A confirmation belongs to this request, not to the bound route.
            let card = operator_confirmation::card(
                route,
                &self.state,
                &self.envelope.method,
                &self.envelope.params,
            )?;
            if let Some(summary) = card {
                operator_confirmation::confirm_request(
                    self.handler.inner.confirm_handle.get(),
                    &self.ctx,
                    &summary,
                    operator_confirmation::named_operation(&self.envelope.method),
                )
                .await?;
                self.confirmed = true;
            }
        }
        Ok(())
    }
}
