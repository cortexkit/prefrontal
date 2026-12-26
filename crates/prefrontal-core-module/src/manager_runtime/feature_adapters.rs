use std::collections::{BTreeSet, HashSet};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use prefrontal_core::consult::types::{ConsultSnapshot, ResolvedRequest};
use prefrontal_core_store::session_scope::{SessionScopeKind, SessionScopeRow};
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use crate::aft_direct::{call_aft_tool, AftDirectError};
use crate::callosum_consumer::remote_providers::Inventory;
use crate::consult::follow_up::AftFollowUpClient;
use crate::forwarding_provider::system_text::{ResolvedText, SystemTextSource, TextSubject};
use crate::rich_ui_carrier::{
    head_plan_providers, recorded_plan_providers, shared_recorded_tools, shared_sent_plan_tools,
    SessionTool, SessionToolsPort,
};
use crate::scope_owner::FlowCatalogPort;

#[async_trait]
impl FlowCatalogPort for crate::manager_runtime::ManagerRuntime {
    async fn flow_catalog(&self) -> Result<Vec<Value>, String> {
        self.daemon_catalog_modules().await.map_err(|e| e.message)
    }
    async fn rich_ui_carrier(&self) -> Result<crate::rich_ui_carrier::CarrierChoice, String> {
        crate::catalog_follower::read_daemon_catalog_answers(
            &self.core_ctx.connection_file,
            &self.core_ctx.catalog_consumer,
        )
        .await
        .map(|answers| answers.rich_ui_carrier)
        .map_err(|e| e.message)
    }
    async fn run_catalog(
        &self,
        root: Option<&std::path::Path>,
        scope: &crate::flow_relay::HeadScope,
    ) -> Result<Vec<Value>, String> {
        let root = root.ok_or_else(|| "run catalog needs a project root".to_owned())?;
        self.core_ctx.head_tools.run_catalog(root, scope).await
    }
    async fn worker_run_catalog(
        &self,
        root: Option<&Path>,
        scope: &crate::flow_relay::HeadScope,
        plan: &Value,
    ) -> Result<crate::head_tools::ObservedRunCatalog, String> {
        let root = root.ok_or_else(|| "run catalog needs a project root".to_owned())?;
        self.core_ctx
            .head_tools
            .observed_worker_run_catalog(root, scope, plan)
            .await
    }
    async fn configured_run_catalog(
        &self,
        root: Option<&Path>,
        scope: &crate::flow_relay::HeadScope,
        selection: &crate::fetch_plan::head_selection::HeadSelection,
    ) -> Result<Vec<Value>, String> {
        let root = root.ok_or_else(|| "run catalog needs a project root".to_owned())?;
        self.core_ctx
            .head_tools
            .configured_run_catalog(root, scope, selection)
            .await
    }
    async fn observed_head_run_catalog(
        &self,
        root: Option<&std::path::Path>,
        scope: &crate::flow_relay::HeadScope,
        selection: Option<&crate::fetch_plan::head_selection::HeadSelection>,
    ) -> Result<crate::head_tools::ObservedRunCatalog, String> {
        let root = root.ok_or_else(|| "run catalog needs a project root".to_owned())?;
        self.core_ctx
            .head_tools
            .observed_run_catalog(root, scope, selection)
            .await
    }
    async fn run_remote_providers(&self) -> Option<Arc<Inventory>> {
        match self.remote_providers.routing_inventory().await {
            Ok(inventory) => Some(inventory),
            Err(error) => {
                tracing::debug!(%error, "Could not read Callosum remote providers for codemode run");
                None
            }
        }
    }
    async fn sidekick_run_catalog(
        &self,
        session: &str,
    ) -> Option<Vec<crate::codemode_scope::sidekick_run::FrozenTool>> {
        self.frozen_sidekick_program_tools(session)
    }
    async fn hold_run_parent_routes(&self, hold: crate::head_tools::RunParentRoutes) {
        self.core_ctx.head_tools.hold_run_parent_routes(hold).await
    }
    fn release_run_parent_routes(&self, run_id: &str) {
        self.core_ctx.head_tools.release_run_parent_routes(run_id)
    }
}

impl SessionToolsPort for crate::manager_runtime::ManagerRuntime {
    fn session_tools(&self, row: &SessionScopeRow) -> Vec<SessionTool> {
        (*self.shared_session_tools(row)).clone()
    }

    fn shared_session_tools(&self, row: &SessionScopeRow) -> Arc<Vec<SessionTool>> {
        match row.kind {
            // Only the snapshot this head session itself calls with: other
            // heads registered at the same project root may hold other grants.
            SessionScopeKind::Head => row
                .bound_session
                .as_deref()
                .map(|bound| self.core_ctx.head_tools.head_session_carrier_tools(bound))
                .unwrap_or_default(),
            SessionScopeKind::Worker => shared_sent_plan_tools(&row.scope_ref)
                .or_else(|| shared_recorded_tools(&self.store, row))
                .unwrap_or_default(),
        }
    }

    fn try_session_plan_providers(
        &self,
        row: &SessionScopeRow,
    ) -> Result<BTreeSet<String>, String> {
        if row.kind == SessionScopeKind::Worker {
            // An accepted in-place refresh updates the recorded plan, not the
            // cache of the original session.send.
            return recorded_plan_providers(&self.store, row);
        }
        if let Some(providers) = head_plan_providers(&self.store, row)? {
            return Ok(providers);
        }
        Ok(self
            .shared_session_tools(row)
            .iter()
            .map(|tool| &tool.provider)
            .filter(|id| !id.is_empty())
            .cloned()
            .collect())
    }

    fn retain_live(&self, live: &[SessionScopeRow]) {
        self.core_ctx.head_tools.retain_head_snapshots(
            &live
                .iter()
                .filter(|row| row.kind == SessionScopeKind::Head)
                .filter_map(|row| row.bound_session.as_deref())
                .collect::<HashSet<&str>>(),
        );
        self.core_ctx.head_tools.retain_live_discovery(
            &live
                .iter()
                .map(|row| {
                    (
                        row.scope_ref.as_str(),
                        u64::try_from(row.scope_epoch).unwrap_or_default(),
                    )
                })
                .collect(),
        );
    }
}

impl SystemTextSource for crate::manager_runtime::ManagerRuntime {
    fn resolve(
        &self,
        subject: &TextSubject,
        composed_tools: &[String],
    ) -> Result<ResolvedText, ErrorBody> {
        match subject {
            TextSubject::Head {
                agent_id,
                row,
                model,
                selection,
                options,
                revision,
            } => {
                let changing = crate::runner_head_runtime::option_delivery::reserved_persona(
                    &self.store,
                    agent_id,
                    row,
                    revision.as_deref(),
                    options.as_ref(),
                )?;
                if let Some((persona, options)) = changing {
                    return crate::runner_head_refresh::rendering_candidate_persona(
                        agent_id,
                        persona,
                        || {
                            self.head_persona_system_text_from_plan(
                                agent_id,
                                row,
                                model,
                                composed_tools,
                                selection.as_ref(),
                                options.as_ref(),
                            )
                        },
                    )
                    .map(|(text, source)| ResolvedText { text, source })
                    .map_err(|error| ErrorBody::new(error.code, error.message));
                }
                let reserved =
                    crate::runner_head_runtime::option_delivery::reserved_render_options(
                        &self.store,
                        agent_id,
                        row,
                        options.as_ref(),
                    )?;
                self.head_persona_system_text_from_plan(
                    agent_id,
                    row,
                    model,
                    composed_tools,
                    selection.as_ref(),
                    reserved.as_ref(),
                )
                .map(|(text, source)| ResolvedText { text, source })
                .map_err(|error| ErrorBody::new(error.code, error.message))
            }
            TextSubject::Worker {
                task_id,
                role,
                catalog_mason,
                ..
            } => self
                .work
                .task_role_system_text_with_catalog(
                    self.work_context().ports,
                    task_id,
                    role,
                    catalog_mason.as_ref(),
                    composed_tools,
                )
                .map(|material| ResolvedText {
                    text: material.fixed_prefix().to_string(),
                    source: json!({
                        "source_revision_hash": material.source_revision_hash(),
                        "context_hash": material.context_hash(),
                    }),
                })
                .map_err(|error| {
                    ErrorBody::new(error.code, error.message).with_detail(error.details)
                }),
        }
    }
}

struct DirectAftFollowUpClient<'a> {
    manager: &'a crate::manager_runtime::ManagerRuntime,
    consult_id: &'a str,
}

impl AftFollowUpClient for DirectAftFollowUpClient<'_> {
    fn call<'a>(
        &'a self,
        root: &'a Path,
        session: &'a str,
        tool: &'a str,
        arguments: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, AftDirectError>> + Send + 'a>> {
        Box::pin(async move {
            let scope = self
                .manager
                .campaign
                .consult_follow_up_scope_ready(self.manager.campaign_ports(), self.consult_id, root)
                .await?;
            call_aft_tool(
                self.manager.connection_file(),
                root,
                scope,
                session,
                tool,
                arguments,
            )
            .await
        })
    }
}

impl crate::manager_runtime::ManagerRuntime {
    pub async fn execute_deterministic_request(
        &self,
        snapshot: &ConsultSnapshot,
        request: &ResolvedRequest,
        root: &Path,
    ) -> Result<Vec<prefrontal_core::consult::EvidenceDraft>, AftDirectError> {
        self.campaign
            .execute_deterministic_request_with_client(
                self.campaign_ports(),
                snapshot,
                request,
                root,
                &DirectAftFollowUpClient {
                    manager: self,
                    consult_id: &snapshot.consult.consult_id,
                },
            )
            .await
    }
}

/// How long a review's reply push waits for more replies. An agent often
/// answers several notes in a row, and pushes sent back to back for one review
/// can reach the phone out of order. The phone refuses the older one and shows a
/// generic banner in its place, so a burst becomes one push with the final count.
const REPLY_PUSH_SETTLE: std::time::Duration = std::time::Duration::from_secs(3);

/// Push the agent's replies on `review_id` once no further reply has come for
/// [`REPLY_PUSH_SETTLE`]. A later reply on the same review replaces the waiting
/// push. A restart inside the wait drops the push; the replies still show in the
/// apps.
pub fn schedule_reply_push(
    manager: std::sync::Arc<crate::manager_runtime::ManagerRuntime>,
    review_id: String,
) {
    let generation = manager.push_sender.begin_review_reply_push(&review_id);
    tokio::spawn(async move {
        tokio::time::sleep(REPLY_PUSH_SETTLE).await;
        if manager
            .push_sender
            .finish_review_reply_push(&review_id, generation)
        {
            manager
                .push_review_replies(&review_id, crate::clock::now_ms())
                .await;
        }
    });
}

use super::ManagerRuntime;
#[cfg(any(test, feature = "test-support"))]
use crate::board_notices::board_notice_text;

#[cfg(any(test, feature = "test-support"))]
impl ManagerRuntime {
    pub fn board_notice(&self, session: &str, references: &[String], text: String) -> String {
        board_notice_text(&self.store, session, references, text)
    }
}

use crate::bus::event_readers::{EventReader, ReadFailure};

#[async_trait]
impl EventReader for crate::manager_runtime::ManagerRuntime {
    async fn late_result_ready(&self, provider: &str) -> Result<(), ReadFailure> {
        self.event_cadence.late_results.note(provider);
        Ok(())
    }

    async fn catalog_changed(&self) -> Result<(), ReadFailure> {
        // First, so that held work doesn't wait for the refresh below.
        if let Some(policy) = &self.catalog_policy {
            policy.hint_changed();
        }
        self.routing_recorder()
            .refresh_catalog_event()
            .await
            .map_err(ReadFailure::Retry)
    }

    async fn flow_owner_notice(&self, params: Value) -> Result<(), ReadFailure> {
        let store = Arc::clone(&self.store);
        tokio::task::spawn_blocking(move || {
            crate::flow_owner_notice::dispatch(
                &store,
                Some("reserved:basal"),
                params,
                crate::clock::now_ms(),
                "bus",
            )
        })
        .await
        .map_err(|error| ReadFailure::Retry(error.to_string()))?
        .map(|_| ())
        .map_err(|error| {
            if matches!(
                error.code,
                "flow_owner_notice_invalid"
                    | "flow_owner_notice_principal_refused"
                    | "flow_not_installed"
                    | "flow_version_not_approved"
                    | "flow_version_revoked"
                    | "owner_unknown"
                    | "owner_changed"
            ) {
                ReadFailure::Permanent
            } else {
                ReadFailure::Retry(error.message)
            }
        })
    }

    async fn flow_owner_cards(&self, params: Value) -> Result<(), ReadFailure> {
        let store = Arc::clone(&self.store);
        // The bus grants publishing on the Basal event subject only to Basal.
        tokio::task::spawn_blocking(move || {
            crate::flow_owner_cards::dispatch(
                &store,
                Some(crate::flow_relay::BASAL_PRINCIPAL),
                params,
                crate::clock::now_ms(),
            )
        })
        .await
        .map_err(|error| ReadFailure::Retry(error.to_string()))?
    }

    async fn card_settled(&self) -> Result<(), ReadFailure> {
        self.event_cadence.settled_cards.note("consent");
        Ok(())
    }

    async fn flow_version_changed(
        &self,
        message: &cortexkit_bus_trait::Message,
        payload: Option<&[u8]>,
    ) -> Result<(), ReadFailure> {
        self.flows.flow_version_changed(message, payload).await?;
        Ok(())
    }

    async fn flow_copy_changed(
        &self,
        event: prefrontal_core_store::catalog_flow::CopyChanged,
    ) -> Result<(), ReadFailure> {
        let store = Arc::clone(&self.store);
        tokio::task::spawn_blocking(move || store.record_catalog_flow_copy(&event))
            .await
            .map_err(|error| ReadFailure::Retry(error.to_string()))?
            .map_err(|error| ReadFailure::Retry(error.to_string()))?;
        Ok(())
    }

    async fn plugin_access_changed(
        &self,
        event: crate::bus::event_readers::PluginAccessChange,
    ) -> Result<(), ReadFailure> {
        self.notify_plugin_access_changed(event).await
    }

    async fn plugin_skills_changed(&self, payload: &[u8]) -> Result<(), ReadFailure> {
        let agent = crate::plugin_skills::invalidate(payload)?;
        self.core_ctx.head_tools.forget_run_catalogs(&agent);
        Ok(())
    }
}

use crate::ask_head::{AskHeadScopeReader, PARENT_LOOKUP_LIMIT, PARENT_LOOKUP_TIMEOUT};
use crate::head_directory::HeadDirectory;
use subc_protocol::{
    scope::{ParentState, ScopeKind, ScopeStamp},
    Principal,
};

impl ManagerRuntime {
    pub fn set_ask_head_scope_reader(&self, reader: Arc<dyn AskHeadScopeReader>) {
        *self.ask_head_scope_reader.write().unwrap() = Some(reader);
    }

    /// Plain asks carry no approval authority; missing verified chains omit placement.
    pub async fn plain_ask_head_agent(&self, initial: &ScopeStamp) -> Option<String> {
        let mut stamp = initial.clone();
        let reader = self.ask_head_scope_reader.read().unwrap().clone();
        let mut visited = std::collections::HashSet::new();
        for _ in 0..PARENT_LOOKUP_LIMIT {
            if !visited.insert(
                serde_json::to_string(&(&stamp.owner, &stamp.scope_ref, stamp.scope_epoch)).ok()?,
            ) {
                break;
            }
            if stamp.kind == ScopeKind::Head
                && crate::scope_owner::same_principal(
                    &stamp.owner,
                    &(Principal::Reserved {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    }),
                )
                && stamp.owner_authorized
                && stamp.attributes.flow_id.is_none()
            {
                let row = self.store.session_scope_for_ref(&stamp.scope_ref).ok()??;
                if row.removed_at.is_none()
                    && row.scope_epoch == stamp.scope_epoch
                    && row.agent_id == stamp.attributes.agent_id
                {
                    let agent = row.agent_id?;
                    self.store.agent_name(&agent)?;
                    row.bound_session?;
                    return Some(agent);
                }
                break;
            }
            if stamp.parent_state != Some(ParentState::Linked) {
                break;
            }
            let parent = stamp.parent.clone()?;
            stamp = tokio::time::timeout(PARENT_LOOKUP_TIMEOUT, reader.as_ref()?.parent(&parent))
                .await
                .ok()?
                .ok()?;
            if !crate::scope_owner::same_principal(&stamp.owner, &parent.owner)
                || stamp.scope_ref != parent.scope_ref
                || stamp.scope_epoch != parent.scope_epoch
            {
                break;
            }
        }
        None
    }
}

use crate::broca_ask::WaitOutcome;
use crate::clock::now_ms;
use prefrontal_core::{
    ask::store::AskStore, effects::store::EffectStore, manager::ManagerTaskStore,
};
use std::time::Duration;
use tokio::sync::Notify;

impl ManagerRuntime {
    /// The caller holds the delivery gate. A durable message intent predating
    /// this call retains ownership, including after a process restart.
    pub async fn wait_for_broca_ask(
        &self,
        request_id: &str,
        limit: Duration,
    ) -> Result<WaitOutcome, String> {
        self.wait_for_broca_ask_with_keepalive(request_id, limit, None)
            .await
    }

    pub async fn wait_for_broca_ask_with_keepalive(
        &self,
        request_id: &str,
        limit: Duration,
        keepalive: Option<&dyn crate::call_keepalive::Keepalive>,
    ) -> Result<WaitOutcome, String> {
        // Subscribe before reading so a commit between the snapshot and the wait
        // leaves a notification permit instead of a lost wake.
        let changes = self.store.subscribe_ask_changes();
        let changed = Arc::new(Notify::new());
        changes.set_waker(Arc::new({
            let changed = Arc::clone(&changed);
            move || changed.notify_one()
        }));
        if self
            .store
            .get_intent(&format!("ask-answer-{request_id}"))
            .map_err(|e| e.to_string())?
            .is_some()
        {
            return Ok(WaitOutcome::MessageDelivery);
        }
        let deadline = tokio::time::Instant::now() + limit;
        let mut pulse = crate::call_keepalive::Checkpoints::new(keepalive);
        loop {
            let ask = AskStore::get(self.store.as_ref(), request_id)
                .map_err(|e| e.to_string())?
                .ok_or_else(|| format!("ask {request_id} disappeared while waiting"))?;
            let Some((ask, form)) = self
                .ask_delivery_snapshot(&ask)
                .map_err(|e| e.to_string())?
            else {
                continue;
            };
            let revision = form.as_ref().map(|form| form.revision);
            if ask.canceled_at.is_some() {
                return Ok(WaitOutcome::Cancelled);
            }
            if let Some(task_id) = ask.task_id.as_deref() {
                if self.work.worker_is_paused(task_id) {
                    return Ok(WaitOutcome::StillWaiting);
                }
                let task = self.store.get_task(task_id).map_err(|e| e.to_string())?;
                if !task.is_some_and(|task| {
                    task.task_state.as_deref().unwrap_or(&task.status_snapshot) == "running"
                }) {
                    return Ok(WaitOutcome::Cancelled);
                }
            }
            if ask.consumed_at.is_some() {
                return Ok(WaitOutcome::MessageDelivery);
            }
            if ask.answered_at.is_some() || ask.auto_proceeded_at.is_some() {
                let now = now_ms();
                return Ok(
                    match self
                        .store
                        .inbox_take_ask_tool_answer(request_id, revision, now)
                        .map_err(|e| e.to_string())?
                    {
                        Some(answer) => WaitOutcome::Answer(answer),
                        None => WaitOutcome::MessageDelivery,
                    },
                );
            }
            if tokio::time::Instant::now() >= deadline {
                return Ok(WaitOutcome::StillWaiting);
            }
            if pulse.checked().await.is_err() {
                return Ok(WaitOutcome::Cancelled);
            }
            // Commits wake local waiters immediately. Keep a slower backstop for
            // other store connections and task-only changes outside the ask feed.
            tokio::select! {
                _ = changed.notified() => {},
                _ = tokio::time::sleep_until(
                    pulse.wake_by(deadline.min(tokio::time::Instant::now() + Duration::from_secs(1))),
                ) => {},
            }
        }
    }
}
