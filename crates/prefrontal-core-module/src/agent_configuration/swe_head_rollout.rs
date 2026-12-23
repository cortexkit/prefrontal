use std::collections::{BTreeSet, HashMap};
use std::{path::Path, time::Duration};

use futures_util::{stream, StreamExt};
use prefrontal_base::basal_core_client::{
    BasalCoreClient, BasalCoreError, InstanceRemoveParams, TemplateChoice, TemplateChoices,
};
use prefrontal_base::catalog_consumer::CatalogConsumer;
use prefrontal_base::catalog_generation::PackageKind;
use prefrontal_base::catalog_install::InstalledPackages;
use prefrontal_base::persona::catalog::loader::{legacy_swe_head_package, resolve_catalog_layers};
use prefrontal_base::persona::catalog::CatalogRootInputs;
use prefrontal_base::persona::revision::{SourceLayerKind, SourceRevisionPayload};
use prefrontal_core_store::agent_configuration::{
    AgentConfiguration, AgentConfigurationItem, ConfigurationItemKind,
};
use prefrontal_core_store::catalog_flow::{mapped_id, ListedFlow, Need, State};
use prefrontal_core_store::catalog_reconcile::{
    RolloutEnsureRefusal, RolloutFlow, RolloutSweHead, SweHeadRolloutOutcome,
    SWE_HEAD_CATALOG_PERSONA, SWE_HEAD_CATALOG_REPLACEMENTS, SWE_HEAD_ROLLOUT_TEMPLATES_UNREAD,
};
use prefrontal_core_store::flow_instance::PACKAGE_HAS_PARAMS;
use prefrontal_core_store::CoreStoreError;
use subc_protocol::ErrorBody;

use super::{persona, ManagerRuntime, PersonaLists};
use crate::runner_head_refresh::head_lock;

// The automatic move to the catalog SWE head. Automations answers
// `require_covered` ensures without filing cards, and the follower runs at
// most one pass per `SWE_HEAD_ROLLOUT_INTERVAL`.
pub(super) const SWE_HEAD_ROLLOUT_ENABLED: bool = true;

// While set, the automatic move takes only this one Fonso, so a first run on
// a real computer can show that it files no flow approval cards before every
// built-in Fonso moves.
const SWE_HEAD_ROLLOUT_ONLY: Option<&str> = None;

/// The shortest time between two automatic move passes started by catalog
/// install reads.
pub(super) const SWE_HEAD_ROLLOUT_INTERVAL: Duration = Duration::from_secs(60);

enum Outcome {
    Moved,
    Kept,
    Waiting(String),
    Failed(String),
    /// A failure that a later pass is expected to get past on its own, such
    /// as a Basal call that timed out or a generation another ensure used.
    Retry(String),
    /// An earlier pass refused or waited for this Fonso, and neither the
    /// installed catalog nor the saved configuration has changed since.
    Held,
}

/// The catalog inputs of an automatic move. A refusal such as
/// `catalog_copy_not_covered` is answered the same way until the install
/// generation or the catalog persona changes. The install generation is used rather than the
/// catalog projection counter because the counter also moves when package
/// locks change, which the move's own use reports can cause.
#[derive(Clone, PartialEq, Eq)]
struct AttemptKey {
    generation: Option<String>,
    version: String,
    incarnation: String,
}

/// Per-Fonso inputs of the last attempt that ended without moving the Fonso
/// and without an error that a retry is expected to clear.
#[derive(Default)]
pub(super) struct RolloutAttempts(HashMap<String, (AttemptKey, Option<i64>)>);

impl ManagerRuntime {
    pub(super) fn awaits_guarded_swe_head_rollout(
        &self,
        inputs: &prefrontal_core_store::catalog_plan::Inputs,
        saved: Option<&str>,
    ) -> Result<bool, CoreStoreError> {
        if inputs.local_digest.is_some() || !may_need_guarded_rollout(saved) {
            return Ok(false);
        }
        if inputs.applied_revision.is_none() {
            return Ok(saved == Some("swe-head")
                || inputs
                    .persona_ref
                    .as_deref()
                    .and_then(legacy_swe_head_package)
                    .is_some());
        }
        Ok(inputs
            .applied_revision
            .as_ref()
            .map(|hash| self.store.persona_revision(hash))
            .transpose()
            .map_err(|error| CoreStoreError::new(error.to_string()))?
            .flatten()
            .is_some_and(|revision| is_stock_embedded_revision(&revision.payload_json)))
    }

    /// One pass that remembers no earlier attempt, so each call tries again.
    #[cfg(test)]
    pub(super) async fn rollout_swe_head_catalog(
        &self,
        catalog: &CatalogConsumer,
        basal: &BasalCoreClient,
    ) {
        self.rollout_swe_head_catalog_with(catalog, basal, &mut RolloutAttempts::default())
            .await;
    }

    pub(super) async fn rollout_swe_head_catalog_with(
        &self,
        catalog: &CatalogConsumer,
        basal: &BasalCoreClient,
        attempts: &mut RolloutAttempts,
    ) {
        let (_, projection) = self.store.catalog_projection_version();
        let installed = catalog.installed_packages();
        let result = self
            .swe_head_rollout_pass(basal, &installed, projection, attempts)
            .await;
        let (mut moved, mut kept, mut waiting, mut failed, mut held) = (0, 0, 0, 0, 0);
        let mut missing = BTreeSet::new();
        let mut failures = Vec::new();
        match result {
            Ok(outcomes) => {
                for (agent, outcome) in outcomes {
                    match outcome {
                        Outcome::Moved => moved += 1,
                        Outcome::Kept => kept += 1,
                        Outcome::Held => held += 1,
                        Outcome::Waiting(package) => {
                            waiting += 1;
                            missing.insert(package);
                        }
                        Outcome::Failed(reason) | Outcome::Retry(reason) => {
                            failed += 1;
                            failures.push((agent, reason));
                        }
                    }
                }
            }
            Err(error) => {
                failed += 1;
                failures.push((String::new(), error.to_string()));
            }
        }
        // A wait for `flow.templates` is not a missing flow package; the pass
        // already logged why it could not read it.
        for package in missing
            .into_iter()
            .filter(|package| package != SWE_HEAD_ROLLOUT_TEMPLATES_UNREAD)
        {
            tracing::info!(%package, "kept heads on the built-in SWE-head persona: no approved catalog install covers this flow here");
        }
        tracing::info!(
            moved,
            kept,
            waiting,
            failed,
            held,
            ?failures,
            "SWE-head catalog persona rollout"
        );
    }

    async fn swe_head_rollout_pass(
        &self,
        basal: &BasalCoreClient,
        installed: &InstalledPackages,
        projection: u64,
        attempts: &mut RolloutAttempts,
    ) -> Result<Vec<(String, Outcome)>, CoreStoreError> {
        for agent in self.store.staged_swe_head_rollouts()? {
            let _head = head_lock(&agent).await;
            self.store
                .abort_swe_head_rollout(&agent, crate::clock::now_ms())?;
            self.drain_swe_head_rollout_removals(&agent, basal).await?;
        }
        // A crash can leave both copies live. Finish the interrupted
        // withdrawals before starting another automatic move.
        if !self.store.staged_swe_head_rollouts()?.is_empty() {
            return Err(CoreStoreError::new("rollout_cleanup_pending".into()));
        }
        for agent in self.store.pending_swe_head_builtin_retirements()? {
            let _head = head_lock(&agent).await;
            self.retire_swe_head_builtin_copies(&agent).await?;
        }
        let agents: Vec<_> = self
            .store
            .swe_head_rollout_candidates()?
            .into_iter()
            .filter(|(agent, _)| SWE_HEAD_ROLLOUT_ONLY.is_none_or(|only| only == agent))
            .collect();
        let Some((pin, target)) = installed
            .persona_pin(SWE_HEAD_CATALOG_PERSONA)
            .zip(installed.persona(SWE_HEAD_CATALOG_PERSONA))
        else {
            return Ok(agents
                .into_iter()
                .map(|(agent, _)| (agent, Outcome::Kept))
                .collect());
        };
        // An automatic move must not pick a quick-session base even though a
        // person may explicitly select a catalog persona from either ancestry.
        let target_chain = target
            .revision()
            .payload
            .catalog_pin
            .as_ref()
            .expect("installed catalog persona has a pin");
        let quick_session_base = std::iter::once(&target_chain.head)
            .chain(target_chain.chain.iter().rev())
            .find_map(|layer| match layer.name.as_str() {
                "@cortexkit/persona-session" => Some(true),
                "@cortexkit/persona-base" => Some(false),
                _ => None,
            })
            .unwrap_or(false);
        let Some(incarnation) = pin.incarnation.as_deref().filter(|_| !quick_session_base) else {
            return Ok(agents
                .into_iter()
                .map(|(agent, _)| (agent, Outcome::Kept))
                .collect());
        };
        let flows = target.listed_flows();
        let flows = &flows;
        let lists = persona::from_revision(&target.revision().payload)
            .map_err(|error| CoreStoreError::new(error.code))?;
        let lists = &lists;
        let key = AttemptKey {
            generation: installed.generation_id().map(str::to_owned),
            version: pin.version.clone(),
            incarnation: incarnation.to_owned(),
        };
        let (held, agents): (Vec<_>, Vec<_>) = agents.into_iter().partition(|(agent, revision)| {
            attempts
                .0
                .get(agent)
                .is_some_and(|(previous, saved_revision)| {
                    *previous == key && saved_revision == revision
                })
        });
        // Which listed flows are templates comes from their settings, read
        // once per pass. Without that answer nobody moves this pass.
        let template_flows = if agents.is_empty() {
            Some(Vec::new())
        } else {
            match tokio::time::timeout(Duration::from_secs(5), basal.templates()).await {
                Ok(Ok(templates)) => Some(template_flows(&templates, flows)),
                Ok(Err(error)) => {
                    tracing::warn!(%error, "could not read flow.templates; heads stay on the built-in SWE-head persona this pass");
                    None
                }
                Err(_) => {
                    tracing::warn!("flow.templates timed out; heads stay on the built-in SWE-head persona this pass");
                    None
                }
            }
        };
        let template_flows = template_flows.as_deref();
        let outcomes: Vec<_> = stream::iter(agents.into_iter().map(|(agent, revision)| async move {
            let _head = head_lock(&agent).await;
            let outcome = self
                .try_swe_head_rollout(
                    basal,
                    RolloutTarget {
                        agent: &agent,
                        incarnation,
                        version: &pin.version,
                        flows,
                        lists,
                        installed,
                        template_flows,
                        projection,
                    },
                )
                .await
                .unwrap_or_else(|error| Outcome::Retry(error.to_string()));
            if matches!(outcome, Outcome::Moved) {
                if let Err(error) = self.retire_swe_head_builtin_copies(&agent).await {
                    tracing::warn!(agent_id = %agent, %error,
                        "could not finish retiring the built-in SWE-head flow copies; reconciliation retries");
                }
                self.request_runner_head_recompose(&agent);
            }
            (agent, revision, outcome)
        }))
        .buffer_unordered(8)
        .collect()
        .await;
        for (agent, revision, outcome) in &outcomes {
            match outcome {
                Outcome::Waiting(_) | Outcome::Failed(_) => {
                    attempts.0.insert(agent.clone(), (key.clone(), *revision));
                }
                _ => {
                    attempts.0.remove(agent);
                }
            }
        }
        Ok(outcomes
            .into_iter()
            .map(|(agent, _, outcome)| (agent, outcome))
            .chain(held.into_iter().map(|(agent, _)| (agent, Outcome::Held)))
            .collect())
    }

    async fn retire_swe_head_builtin_copies(&self, agent: &str) -> Result<(), CoreStoreError> {
        if let Some(reconciler) = self.flows.flow_reconciler() {
            reconciler
                .retire_swe_head_builtin_copies(agent, crate::clock::now_ms())
                .await
                .map_err(|error| CoreStoreError::new(error.message.to_string()))?;
        } else if self.store.swe_head_builtin_retirement_pending(agent)? {
            return Err(CoreStoreError::new("flow_reconciler_unavailable".into()));
        }
        Ok(())
    }

    async fn try_swe_head_rollout(
        &self,
        basal: &BasalCoreClient,
        target: RolloutTarget<'_>,
    ) -> Result<Outcome, CoreStoreError> {
        use SweHeadRolloutOutcome::*;

        let agent = target.agent;
        let expected = self.store.catalog_plan_inputs(agent)?;
        let saved = self
            .store
            .agent_configuration(agent)?
            .filter(|row| !row.autonomy_only);
        if expected.local_digest.is_some()
            || expected.revision != saved.as_ref().map(|row| row.revision)
            || !may_need_guarded_rollout(saved.as_ref().map(|row| row.persona_id.as_str()))
        {
            return Ok(Outcome::Kept);
        }
        let legacy_reference = saved
            .as_ref()
            .map(|row| row.persona_id.as_str())
            .or(expected.persona_ref.as_deref());
        if legacy_reference.is_some_and(|id| legacy_swe_head_package(id).is_none()) {
            return Ok(Outcome::Kept);
        }
        // A stored revision can identify a legacy head even if it had no
        // explicit reference. Never stage a move for a fresh catalog head.
        if let Some(record) = expected
            .applied_revision
            .as_deref()
            .map(|hash| self.store.persona_revision(hash))
            .transpose()
            .map_err(|error| CoreStoreError::new(error.to_string()))?
            .flatten()
        {
            if !is_stock_embedded_revision(&record.payload_json) {
                return Ok(Outcome::Kept);
            }
        } else {
            let Some(reference) = legacy_reference else {
                return Ok(Outcome::Kept);
            };
            let binding = self.store.runner_head_binding(agent)?;
            let root = binding
                .as_ref()
                .map(|binding| Path::new(&binding.project_root));
            let mut roots = CatalogRootInputs::from_environment(root);
            roots.agent_id = Some(agent.to_owned());
            if let Some(row) = self
                .store
                .get_agent_row(agent)
                .map_err(|error| CoreStoreError::new(error.to_string()))?
            {
                roots.workspace_id = self.store.agent_placement_workspace(&row)?;
            }
            if !resolve_catalog_layers(&roots, reference).is_empty()
                || !resolve_catalog_layers(&roots, "swe-head").is_empty()
            {
                return Ok(Outcome::Kept);
            }
        }
        let item_renames = match item_renames(saved.as_ref(), &target) {
            Ok(renames) => renames,
            Err(pick) => {
                tracing::warn!(agent_id = %agent, kind = ?pick.kind, pick = %pick.item_id,
                    "kept this Fonso on the built-in SWE head persona: a saved pick has no single matching item in the catalog SWE head, so moving it would drop that choice");
                return Ok(Outcome::Failed("untranslatable_pick".into()));
            }
        };
        if self.flows.flow_reconciler().is_none()
            && self.store.has_swe_head_builtin_copies(agent)?
        {
            return Ok(Outcome::Retry("flow_reconciler_unavailable".into()));
        }
        // A later catalog release must still cover both built-in copies the
        // rollout is going to retire.
        for package in SWE_HEAD_CATALOG_REPLACEMENTS {
            if !target
                .flows
                .iter()
                .any(|flow| flow.package == package && flow.need != Need::Optional)
            {
                return Ok(Outcome::Waiting(package.into()));
            }
        }
        let Some(template_flows) = target.template_flows else {
            self.store.record_swe_head_rollout_wait(
                agent,
                crate::clock::now_ms(),
                SWE_HEAD_ROLLOUT_TEMPLATES_UNREAD,
            )?;
            return Ok(Outcome::Waiting(SWE_HEAD_ROLLOUT_TEMPLATES_UNREAD.into()));
        };
        let change = RolloutSweHead {
            agent_id: agent,
            expected: &expected,
            fallback_persona: "swe-head",
            incarnation: target.incarnation,
            version: target.version,
            incoming_flows: target.flows,
            template_flows,
            item_renames: &item_renames,
            projection_version: target.projection,
            now: crate::clock::now_ms(),
        };
        let staged = match self.store.stage_swe_head_rollout(&change)? {
            Done(staged) => staged,
            Skipped => return Ok(Outcome::Kept),
            Refused(reason) => return Ok(Outcome::Retry(reason.into())),
        };

        let mut refusal = None;
        let result = async {
            let mut covered = Vec::with_capacity(staged.len());
            for flow in staged {
                if !self.store.mark_swe_head_rollout_ensure_sent(agent, &flow)? {
                    return Ok(Outcome::Retry("rollout_flows_changed".into()));
                }
                match ensure_covered(basal, agent, &flow).await {
                    Ok(seq) => covered.push((flow, seq)),
                    // A template has no per-Fonso copy to ensure; a Fonso
                    // instantiates it when it needs one. Staging already
                    // left out the templates `flow.templates` named; this
                    // catches one it did not. Withdraw its staged copy and
                    // keep moving with the other flows.
                    Err(EnsureFailure::Template(error)) => {
                        if !self
                            .store
                            .skip_swe_head_rollout_template(agent, &ensure_refusal(&flow, &error))?
                        {
                            return Ok(Outcome::Retry("rollout_flows_changed".into()));
                        }
                    }
                    Err(EnsureFailure::Refused(error)) => {
                        // Only a later pass with a new generation gets past
                        // a generation conflict.
                        let outcome = if error.code == "catalog_copy_not_covered" {
                            Outcome::Waiting(flow.package.clone())
                        } else {
                            Outcome::Retry(format!("{}: {}", flow.package, error.code))
                        };
                        refusal = Some((flow, error));
                        return Ok(outcome);
                    }
                    Err(EnsureFailure::Failed(reason)) => {
                        return Ok(Outcome::Failed(format!("{}: {reason}", flow.package)))
                    }
                    Err(EnsureFailure::Unanswered(reason)) => {
                        return Ok(Outcome::Retry(format!("{}: {reason}", flow.package)))
                    }
                    Err(EnsureFailure::NotInstalled) => return Ok(Outcome::Waiting(flow.package)),
                }
            }
            Ok(
                match self.store.rollout_swe_head_persona(&change, &covered)? {
                    Done(()) => Outcome::Moved,
                    Skipped => Outcome::Kept,
                    Refused(reason) => Outcome::Retry(reason.into()),
                },
            )
        }
        .await;
        if matches!(result, Ok(Outcome::Moved)) {
            return result;
        }
        let refusal = refusal
            .as_ref()
            .map(|(flow, error)| ensure_refusal(flow, error));
        self.store
            .abort_swe_head_rollout_with_refusal(agent, crate::clock::now_ms(), refusal)?;
        self.drain_swe_head_rollout_removals(agent, basal).await?;
        result
    }
}

struct RolloutTarget<'a> {
    agent: &'a str,
    incarnation: &'a str,
    version: &'a str,
    flows: &'a [ListedFlow],
    lists: &'a PersonaLists,
    installed: &'a InstalledPackages,
    /// Listed flows `flow.templates` shows taking a setting with no default,
    /// or `None` when this pass could not read `flow.templates`.
    template_flows: Option<&'a [String]>,
    projection: u64,
}

type ItemRename<'a> = (ConfigurationItemKind, &'a str, &'a str);

fn item_renames<'a>(
    saved: Option<&'a AgentConfiguration>,
    target: &RolloutTarget<'a>,
) -> Result<Vec<ItemRename<'a>>, &'a AgentConfigurationItem> {
    let mut renames = Vec::new();
    if let Some(saved) = saved {
        for pick in &saved.items {
            let id = pick.item_id.as_str();
            let new = catalog_item_id(pick, target).ok_or(pick)?;
            if new != id {
                // Two saved choices may disagree. Never overwrite the canonical row.
                if saved
                    .items
                    .iter()
                    .any(|other| other.kind == pick.kind && other.item_id == new)
                {
                    return Err(pick);
                }
                renames.push((pick.kind, id, new));
            }
        }
    }
    Ok(renames)
}

fn catalog_item_id<'a>(
    pick: &'a AgentConfigurationItem,
    target: &RolloutTarget<'a>,
) -> Option<&'a str> {
    use ConfigurationItemKind::*;

    let id = pick.item_id.as_str();
    let independently_installed = |kind| {
        target
            .installed
            .pins()
            .any(|pin| pin.root && pin.kind == kind && pin.name == id)
    };
    match pick.kind {
        Capability => {
            let listed = |id| {
                target
                    .lists
                    .capabilities
                    .iter()
                    .find(|row| row.capability == id)
            };
            let mut capability = listed(id);
            if capability.is_none() && id == "colliculus:image.generate/v1" {
                capability = listed("colliculus:media/v1");
            }
            capability.map(|row| row.capability.as_str())
        }
        Flow => target
            .flows
            .iter()
            .find(|flow| {
                flow.package == id || flow.package.strip_prefix("@cortexkit/flow-") == Some(id)
            })
            .map(|flow| flow.package.as_str())
            .or_else(|| {
                let flows = target.installed.flows();
                flows
                    .is_some_and(|flows| flows.contains_key(id))
                    .then_some(id)
            }),
        Skill => (target.lists.skills.iter().any(|skill| skill.skill == id)
            || independently_installed(PackageKind::Skill))
        .then_some(id),
        Plugin => Some(id),
    }
}

pub(super) fn is_stock_embedded_revision(payload_json: &str) -> bool {
    serde_json::from_str::<SourceRevisionPayload>(payload_json).is_ok_and(|payload| {
        legacy_swe_head_package(&payload.role).is_some()
            && payload.catalog_pin.is_none()
            && !payload.layers.is_empty()
            && payload
                .layers
                .iter()
                .all(|layer| layer.source_kind == Some(SourceLayerKind::Embedded))
    })
}

pub(super) fn may_need_guarded_rollout(saved: Option<&str>) -> bool {
    saved.is_none_or(|id| id == "swe-head")
}

/// A listed flow can be recorded as a template without an ensure when every
/// matching `flow.templates` row has a setting with no default. With no row,
/// the ensure still checks and reports whether the flow is a template.
pub(super) fn template_flows(templates: &TemplateChoices, flows: &[ListedFlow]) -> Vec<String> {
    flows
        .iter()
        .filter(|flow| {
            let Some(id) = mapped_id(&flow.package) else {
                return false;
            };
            let mut rows = templates
                .templates
                .iter()
                .filter(|template| template.name == id)
                .peekable();
            rows.peek().is_some() && rows.all(TemplateChoice::has_setting_without_default)
        })
        .map(|flow| flow.package.clone())
        .collect()
}

fn ensure_refusal<'a>(flow: &'a RolloutFlow, error: &'a ErrorBody) -> RolloutEnsureRefusal<'a> {
    RolloutEnsureRefusal {
        flow,
        code: &error.code,
        reason: error
            .detail
            .as_ref()
            .and_then(|detail| detail["reason"].as_str()),
        generation_floor: error
            .detail
            .as_ref()
            .and_then(|detail| detail["current"].as_i64()),
    }
}

/// Automations refuses to ensure a flow whose settings have no defaults. With
/// `require_covered` it answers `catalog_copy_not_covered` with reason
/// `template`, or `bound` when a grant takes its folder or other scope from a
/// setting, because it checks install coverage before template eligibility.
/// Without `require_covered` it answers `package_has_params`.
fn is_template_refusal(error: &ErrorBody) -> bool {
    error.code == PACKAGE_HAS_PARAMS
        || (error.code == "catalog_copy_not_covered"
            && matches!(
                error
                    .detail
                    .as_ref()
                    .and_then(|detail| detail["reason"].as_str()),
                Some("template" | "bound")
            ))
}

enum EnsureFailure {
    Refused(ErrorBody),
    Template(ErrorBody),
    NotInstalled,
    /// Automations answered, and will answer the same way until the catalog
    /// or the flow changes.
    Failed(String),
    /// No definite answer, for example a timeout or a lost connection.
    Unanswered(String),
}

async fn ensure_covered(
    basal: &BasalCoreClient,
    agent: &str,
    flow: &RolloutFlow,
) -> Result<Option<u64>, EnsureFailure> {
    let params = InstanceRemoveParams {
        agent_id: agent.to_owned(),
        package: mapped_id(&flow.package)
            .ok_or_else(|| EnsureFailure::Failed("invalid_package".into()))?,
        generation: flow
            .generation
            .try_into()
            .map_err(|_| EnsureFailure::Failed("invalid_generation".into()))?,
    };
    match tokio::time::timeout(
        Duration::from_secs(5),
        basal.catalog_instance_ensure_covered(&params),
    )
    .await
    {
        Ok(Ok(reply))
            if reply.generation == params.generation && reply.covered_by_catalog_install() =>
        {
            Ok(reply.seq)
        }
        Ok(Ok(reply)) if reply.state == State::NotInstalled => Err(EnsureFailure::NotInstalled),
        Ok(Ok(_)) => Err(EnsureFailure::Failed(
            "unconfirmed_catalog_install_approval".into(),
        )),
        // The move retires the built-in board-tidy and docs-proposals copies,
        // so their replacements can't be skipped as templates: those
        // refusals still stop the move below.
        Ok(Err(BasalCoreError::Refused(error)))
            if is_template_refusal(&error)
                && !SWE_HEAD_CATALOG_REPLACEMENTS.contains(&flow.package.as_str()) =>
        {
            Err(EnsureFailure::Template(error))
        }
        // These refusals leave Basal's earlier intent intact. A later pass
        // advances the generation instead of removing that earlier copy.
        Ok(Err(BasalCoreError::Refused(error)))
            if matches!(
                error.code.as_str(),
                "catalog_copy_not_covered" | "generation_conflict" | "generation_stale"
            ) =>
        {
            Err(EnsureFailure::Refused(error))
        }
        Ok(Err(error @ BasalCoreError::Refused(_))) => {
            Err(EnsureFailure::Failed(error.to_string()))
        }
        Ok(Err(error)) => Err(EnsureFailure::Unanswered(error.to_string())),
        Err(_) => Err(EnsureFailure::Unanswered("ensure_timeout".into())),
    }
}
