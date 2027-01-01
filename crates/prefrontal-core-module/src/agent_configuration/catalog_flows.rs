use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{future::BoxFuture, stream, StreamExt};
use prefrontal_base::basal_core_client::{
    BasalCoreClient, BasalCoreError, InstanceRemoveParams, TemplateChoices,
};
use prefrontal_base::catalog_consumer::CatalogConsumer;
use prefrontal_base::catalog_install::InstalledPackages;
use prefrontal_base::persona::catalog::loader::{head_persona_package, legacy_swe_head_package};
use prefrontal_core_store::agent_configuration::{ConfigurationItemKind, ConfigurationOutcome};
use prefrontal_core_store::catalog_flow::{
    mapped_id, says_not_now, Answer, Claim, FlowSelection, FlowTemplates, ListedFlow, Need, Send,
    TurnOnOutcome, INPUT_TABLES,
};
use prefrontal_core_store::CoreStoreError;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;
use tokio::sync::{watch, Notify};
use tokio::time::Instant;

use super::swe_head_rollout::template_flows;
use super::{refusal, store_refusal, ManagerRuntime, RequestedChange};

#[cfg(test)]
mod tests;

const RETRY_INITIAL: Duration = Duration::from_secs(1);
const CALL_TIMEOUT: Duration = Duration::from_secs(10);
const TEMPLATES_TIMEOUT: Duration = Duration::from_secs(5);
// Give the follower time to claim the intent and complete one Basal call.
const SETTLEMENT_WAIT: Duration = CALL_TIMEOUT.saturating_add(Duration::from_secs(2));

pub(super) fn is_catalog_turn_on(change: &RequestedChange) -> bool {
    change.kind == ConfigurationItemKind::Flow
        && change.checked == Some(true)
        && mapped_id(&change.id).is_some()
}

pub(super) fn validate_turn_on(change: &RequestedChange) -> Result<(), ErrorBody> {
    if change.delivery.is_some() {
        return Err(refusal("delivery_not_allowed"));
    }
    if change.served_by.is_some() || change.unticked_tools.is_some() || change.settings.is_some() {
        return Err(refusal("invalid_params"));
    }
    Ok(())
}

pub(super) fn turn_on_result(outcome: TurnOnOutcome) -> Result<ConfigurationOutcome, ErrorBody> {
    match outcome {
        TurnOnOutcome::Pending | TurnOnOutcome::Superseded => {
            Err(refusal("flow_change_unconfirmed").with_detail(json!({"retryable": true})))
        }
        TurnOnOutcome::Applied(outcome) => Ok(outcome),
        TurnOnOutcome::NotInstalled => Err(refusal("flow_not_installed")),
        TurnOnOutcome::Refused { code, causes } => {
            let mut detail = json!({"code": code});
            if let Some(causes) = causes {
                detail["causes"] = causes;
            }
            Err(refusal("flow_change_refused").with_detail(detail))
        }
    }
}

pub(crate) fn listed_catalog_flows(
    installed: &InstalledPackages,
    persona: &str,
) -> Vec<ListedFlow> {
    installed
        .persona(persona)
        .map_or_else(Vec::new, |material| material.listed_flows())
}

pub(crate) fn listed_private_flows(
    package: &prefrontal_core_store::local_persona::LocalPersona,
) -> Result<Vec<ListedFlow>, ErrorBody> {
    let revision = prefrontal_base::persona::private::revision(package)?;
    Ok(super::persona::from_revision(&revision.payload)?.catalog_flows)
}

struct Retry {
    generation: i64,
    due: Instant,
    delay: Duration,
}

type Retries = BTreeMap<String, Retry>;

/// One finished `flow.templates` read.
struct TemplatesRead {
    /// The catalog projection when the read began. After a newer install is
    /// published, this answer may describe a replaced flow version.
    projection: u64,
    /// `None` when Basal gave no answer.
    choices: Option<TemplateChoices>,
}

async fn read_templates(basal: &BasalCoreClient, projection: u64) -> TemplatesRead {
    let choices = match tokio::time::timeout(TEMPLATES_TIMEOUT, basal.templates()).await {
        Ok(Ok(choices)) => Some(choices),
        Ok(Err(error)) => {
            tracing::warn!(%error, "could not read flow.templates; sending every catalog flow ensure that is due");
            None
        }
        Err(_) => {
            tracing::warn!(
                "flow.templates timed out; sending every catalog flow ensure that is due"
            );
            None
        }
    };
    TemplatesRead {
        projection,
        choices,
    }
}

#[derive(Default)]
struct Sweep {
    failed: bool,
    /// Some resident's remaining ensures wait for a `flow.templates` answer.
    needs_templates: bool,
}

impl ManagerRuntime {
    pub(super) async fn wait_for_catalog_turn_on(
        &self,
        agent: &str,
        key: &str,
    ) -> Result<ConfigurationOutcome, ErrorBody> {
        let feed = self
            .store
            .change_feed()
            .subscribe(Some(&["agent_catalog_flow_outcome"]));
        let notify = Arc::new(Notify::new());
        let waker = Arc::clone(&notify);
        feed.set_waker(Arc::new(move || waker.notify_one()));
        // Subscribe before reading so a settlement concurrent with the first
        // read is either already visible or wakes the waiter after commit.
        let deadline = Instant::now() + SETTLEMENT_WAIT;
        loop {
            let outcome = self
                .store
                .catalog_flow_outcome(agent, key)
                .map_err(store_refusal)?
                .unwrap_or(TurnOnOutcome::Pending);
            if outcome != TurnOnOutcome::Pending || Instant::now() >= deadline {
                return turn_on_result(outcome);
            }
            let _ = tokio::time::timeout_at(deadline, notify.notified()).await;
        }
    }

    pub async fn follow_catalog_flows(&self, catalog: &CatalogConsumer) {
        self.follow_catalog_flow_changes(
            catalog.install_selection_changes(),
            self.flows.basal_client(),
        )
        .await;
    }

    pub(super) async fn follow_catalog_flow_changes(
        &self,
        mut selections: watch::Receiver<u64>,
        basal: &BasalCoreClient,
    ) {
        if let Err(error) = self.store.reopen_unconfirmed_catalog_flow_stops() {
            eprintln!(
                "[catalog flows] removals that Automations never confirmed stay settled: {error}"
            );
        }
        let changes = self.store.change_feed().subscribe(Some(INPUT_TABLES));
        let ready = Arc::new(Notify::new());
        let waker = Arc::clone(&ready);
        changes.set_waker(Arc::new(move || waker.notify_one()));
        let mut retries = BTreeMap::<String, Retries>::new();
        // Read only when a sweep needs the answer, and outside the sweep, so
        // that removals and saved choices never wait for it.
        let mut reading: Option<BoxFuture<'_, TemplatesRead>> = None;
        let mut templates = None;
        loop {
            changes.take();
            selections.mark_unchanged();
            let started = Instant::now();
            // An answer serves one sweep; a later rebuild asks again.
            let Sweep {
                failed,
                needs_templates,
            } = self
                .sweep_catalog_flow_roster(&mut retries, basal, templates.take().as_ref())
                .await;
            if needs_templates && reading.is_none() {
                let (_, projection) = self.store.catalog_projection_version();
                reading = Some(Box::pin(read_templates(basal, projection)));
            }
            let retry = retries
                .values()
                .flat_map(|agent| agent.values().map(|retry| retry.due))
                // Deadlines already due at the start got a pass. If a move or a
                // newer intent blocked that retry, wait for a change, not the old deadline.
                .filter(|&due| due > started)
                .chain(failed.then(|| Instant::now() + RETRY_INITIAL))
                .min();
            tokio::select! {
                _ = async {
                    // A stored permit may belong to a change already covered by the pass.
                    while changes.take().is_none() {
                        ready.notified().await;
                    }
                } => {},
                result = selections.changed() => {
                    if result.is_err() {
                        break;
                    }
                }
                _ = tokio::time::sleep_until(retry.unwrap_or_else(Instant::now)), if retry.is_some() => {},
                read = async {
                    match reading.as_mut() {
                        Some(reading) => reading.await,
                        None => std::future::pending().await,
                    }
                } => {
                    reading = None;
                    templates = Some(read);
                }
            }
        }
    }

    async fn sweep_catalog_flow_roster(
        &self,
        retries: &mut BTreeMap<String, Retries>,
        basal: &BasalCoreClient,
        templates: Option<&TemplatesRead>,
    ) -> Sweep {
        let mut sweep = Sweep::default();
        if !self.store.catalog_has_applied_read() {
            return sweep;
        }
        let agents = match self.store.catalog_flow_agents() {
            Ok(agents) => agents,
            Err(error) => {
                tracing::warn!(%error, "could not read residents with catalog flows");
                sweep.failed = true;
                return sweep;
            }
        };
        let mut old = std::mem::take(retries);
        let mut work = stream::iter(agents.into_iter().map(|agent| {
            let mut retry = old.remove(&agent).unwrap_or_default();
            async move {
                let result = self
                    .advance_catalog_flows(&agent, &mut retry, basal, templates)
                    .await
                    .inspect_err(|error| {
                        tracing::warn!(agent_id = %agent, %error, "could not advance catalog flows");
                    });
                (agent, retry, result)
            }
        }))
        .buffer_unordered(8);
        while let Some((agent, retry, result)) = work.next().await {
            if !retry.is_empty() {
                retries.insert(agent, retry);
            }
            match result {
                Ok(needs_templates) => sweep.needs_templates |= needs_templates,
                Err(_) => sweep.failed = true,
            }
        }
        sweep
    }

    /// Returns whether ensures are left that wait for a `flow.templates` answer.
    async fn advance_catalog_flows(
        &self,
        agent: &str,
        retries: &mut Retries,
        basal: &BasalCoreClient,
        templates: Option<&TemplatesRead>,
    ) -> Result<bool, CoreStoreError> {
        let (_, projection) = self.store.catalog_projection_version();
        let inputs = self.store.catalog_plan_inputs(agent)?;
        let stored = self.store.agent_configuration(agent)?;
        if inputs.revision != stored.as_ref().map(|row| row.revision) {
            return Ok(false);
        }
        let stored = stored.filter(|row| !row.autonomy_only);
        if self.restored_packages_waiting(agent, stored.as_ref())? {
            return Ok(false);
        }
        let installed = self.installed_packages();
        let local = if let Some(digest) = inputs.local_digest.as_deref() {
            self.store
                .agent_local_persona(agent)?
                // An edit can repoint the pin between the two store reads.
                .filter(|pin| pin.digest == digest)
                .and_then(|pin| pin.checked_package())
        } else {
            None
        };
        let persona = stored
            .as_ref()
            .map(|row| legacy_swe_head_package(&row.persona_id).unwrap_or(&row.persona_id))
            .or_else(|| local.as_ref().map(|package| package.name.as_str()))
            .unwrap_or_else(|| head_persona_package(inputs.persona_ref.as_deref()));
        let awaiting_rollout = self.awaits_guarded_swe_head_rollout(
            &inputs,
            stored.as_ref().map(|row| row.persona_id.as_str()),
        )?;
        let listed = if awaiting_rollout {
            None
        } else if inputs.local_digest.is_some() {
            local
                .as_ref()
                .and_then(|package| listed_private_flows(package).ok())
        } else if mapped_id(persona).is_none() {
            Some(Vec::new())
        } else {
            installed
                .persona(persona)
                .map(|material| material.listed_flows())
        };
        let selection = FlowSelection {
            agent,
            inputs: &inputs,
            projection,
            listed: listed.as_deref(),
            fallback_persona: persona,
        };
        let names;
        let templates =
            match templates.filter(|read| read.projection == projection) {
                None => FlowTemplates::Unread,
                Some(TemplatesRead { choices: None, .. }) => FlowTemplates::Unavailable,
                Some(TemplatesRead {
                    choices: Some(choices),
                    ..
                }) => {
                    let mut flows = listed.clone().unwrap_or_default();
                    flows.extend(self.store.agent_ability_flows(agent)?.into_keys().map(
                        |package| ListedFlow {
                            package,
                            need: Need::Mandatory,
                        },
                    ));
                    names = template_flows(choices, &flows);
                    FlowTemplates::Read(&names)
                }
            };
        let mut skip = retries
            .iter()
            .filter(|(_, retry)| retry.due > Instant::now())
            .map(|(package, retry)| (package.clone(), retry.generation))
            .collect::<BTreeMap<_, _>>();
        for _ in 0..16 {
            let send = match self
                .store
                .claim_catalog_flow_with(&selection, &skip, templates)?
            {
                Claim::Send(send) => send,
                Claim::ReadTemplates => return Ok(true),
                Claim::Nothing => break,
            };
            if send.ensure && self.store.flow_instance_ensure_waits(agent)? {
                skip.insert(send.package, send.generation);
                continue;
            }
            let mut answer = Self::send_catalog_flow(basal, &send).await;
            if let Some(Answer::Refused { code, .. }) = &answer {
                if says_not_now(code) {
                    if !send.ensure {
                        self.store.note_unconfirmed_catalog_flow_stop(&send, code)?;
                    }
                    answer = None;
                }
            }
            if let Some(answer) = answer {
                self.store
                    .settle_catalog_flow(&send, answer, crate::clock::now_ms())?;
                retries.remove(&send.package);
            } else {
                let delay = retries
                    .get(&send.package)
                    .filter(|old| old.generation == send.generation)
                    .map_or(RETRY_INITIAL, |old| {
                        (old.delay * 2).min(Duration::from_secs(60))
                    });
                skip.insert(send.package.clone(), send.generation);
                retries.insert(
                    send.package,
                    Retry {
                        generation: send.generation,
                        due: Instant::now() + delay,
                        delay,
                    },
                );
            }
        }
        Ok(false)
    }

    /// Sends the removals a withdrawn move left behind. Ensures that wait for
    /// `flow.templates` are left to the follower.
    pub(super) async fn drain_swe_head_rollout_removals(
        &self,
        agent: &str,
        basal: &BasalCoreClient,
    ) -> Result<(), CoreStoreError> {
        self.advance_catalog_flows(agent, &mut Retries::new(), basal, None)
            .await
            .map(|_| ())
    }

    async fn send_catalog_flow(basal: &BasalCoreClient, send: &Send) -> Option<Answer> {
        let params = InstanceRemoveParams {
            agent_id: send.agent_id.clone(),
            package: mapped_id(&send.package)?,
            generation: send.generation.try_into().ok()?,
        };
        let result = tokio::time::timeout(CALL_TIMEOUT, async {
            if send.ensure {
                let require_covered = send.require_covered && super::swe_head_rollout::SWE_HEAD_ROLLOUT_ENABLED;
                let reply = if require_covered {
                    basal.catalog_instance_ensure_covered(&params).await
                } else {
                    basal.catalog_instance_ensure(&params).await
                };
                reply.map(|reply| {
                    if require_covered && !reply.covered_by_catalog_install() {
                        tracing::warn!(agent_id = %send.agent_id, package = %send.package,
                            "Automations didn't confirm that an approved catalog install covers this SWE-head flow copy");
                        return Some(Answer::refused("catalog_copy_not_covered"));
                    }
                    (reply.generation == params.generation)
                        .then(|| Answer::State(reply.state, reply.card_id, reply.seq))
                })
            } else {
                basal.instance_remove(&params).await.map(|reply| {
                    (reply.generation == params.generation).then_some(Answer::Removed(reply.seq))
                })
            }
        })
        .await;
        match result {
            Ok(Ok(answer)) => answer,
            Ok(Err(BasalCoreError::Refused(error))) if error.code == "generation_stale" => {
                let current = error
                    .detail
                    .as_ref()
                    .and_then(|detail| detail.get("current"))
                    .and_then(Value::as_i64)
                    .unwrap_or(send.generation);
                Some(Answer::Superseded { current })
            }
            // A refused removal does not prove a staged copy stopped running.
            Ok(Err(BasalCoreError::Refused(_))) if send.rollout_cleanup => None,
            Ok(Err(BasalCoreError::Refused(error))) => Some(Answer::Refused {
                code: error.code,
                causes: error
                    .detail
                    .as_ref()
                    .and_then(prefrontal_core::causes::Causes::from_detail)
                    .and_then(|causes| serde_json::to_value(causes).ok()),
            }),
            _ => None,
        }
    }
}
