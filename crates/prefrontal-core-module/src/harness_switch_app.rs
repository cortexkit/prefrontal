use std::time::Duration;

use prefrontal_base::catalog_follower::contains_management_operation;
use prefrontal_base::fetch_plan::admission::{describe_advertises_plans, LLM_RUNNER_V1};
use prefrontal_base::harness_move::start::{copy_can_move, open_switch, NewSwitch};
use prefrontal_base::runner_head::{declares_group, ADOPT_GROUP, OP_HOST_START, OP_SESSION_ADOPT};
use prefrontal_core_store::runner_head::switch_harness::{
    app::{
        app_switch_steps, sealed_switch_steps, AppSwitchCancel, AppSwitchProgress, SwitchStep,
        SwitchStepState,
    },
    HarnessSwitch, StartSwitch, SwitchHistory, SwitchState,
};
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::CatalogList;
use tokio::sync::Notify;

use crate::{CoreState, HandlerOutcome, RouteContext};

mod checks;
#[cfg(test)]
#[path = "runtime_tests/others/harness_switch_app_vectors.rs"]
mod harness_switch_app_vectors;
#[cfg(test)]
pub(crate) mod tests;

pub(crate) const START: &str = "agent.switch_harness";
pub(crate) const CANCEL: &str = "agent.switch_harness_cancel";
pub(crate) const STATUS: &str = "agent.switch_status";
pub(crate) const WATCH: &str = "agent.switch_status_watch";
pub(crate) const TARGETS: &str = "agent.switch_targets";
pub(crate) const TABLE: &str = "runner_head_harness_switch";
const START_READ_TIMEOUT: Duration = Duration::from_secs(10);
/// How long the target list waits for the modules that decide how a chat's
/// history would move. The list is read while a menu opens, so one module that
/// hangs must not hold it.
const TARGET_HISTORY_WAIT: Duration = Duration::from_secs(3);
/// Internal: a module that has a say in how the history moves didn't answer, so
/// nothing is known about this pair. No app gets this code.
const HISTORY_UNREAD: &str = "history_unread";
const CANCEL_WAIT: Duration = Duration::from_secs(10);
/// Stop message recorded when the person cancels a switch before the point of
/// no return.
pub(crate) const CANCELLED: &str = "The person cancelled the move to another harness.";
/// Shown before a switch that may be the chat's first to leave older messages
/// where they are, because that is when these limits begin. Whether any message
/// stays behind is known only once the source is frozen.
const FIRST_SEALED_NOTICE: &str = "If this Fonso's chat was ever summarized, the Fonso can't be archived or moved to another computer after this switch, until a later update. Everything else works as before.";

const THALAMUS: &str = "thalamus-harness";
const MAGIC_CONTEXT: &str = "magic-context";
const BROCA: &str = "broca";

type Reply<T> = Result<T, Refusal>;

#[derive(Clone, Debug)]
pub(crate) struct Refusal(&'static str, Option<Value>);

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
struct MissingOperation {
    module: &'static str,
    operation: &'static str,
}

impl Refusal {
    pub(crate) fn store_unavailable() -> Self {
        Self("store_unavailable", None)
    }

    fn move_unavailable(missing: Vec<MissingOperation>) -> Self {
        // The move needs every listed operation. Name each missing pair so the
        // person and the desktop can see which module to fix.
        let mut detail = json!({"missing": missing, "retryable": false});
        if let [required] = missing.as_slice() {
            detail["module"] = json!({"id": required.module});
        }
        Self("move_unavailable", Some(detail))
    }

    fn with_fact(mut self, name: &str, value: Value) -> Self {
        let detail = self.1.get_or_insert_with(|| {
            if self.0 == "move_check_unavailable" {
                json!({"retryable": true})
            } else {
                json!({})
            }
        });
        detail[name] = value;
        self
    }

    fn message_for(code: &'static str) -> &'static str {
        match code {
            "agent_archived" => "This Fonso is archived. Restore it before moving it to another harness.",
            "agent_moving" => "This Fonso is moving to another computer. Try again once that move finishes.",
            "agent_unknown" => "Prefrontal knows no Fonso with that id.",
            "harness_unsupported" => "That harness can't host this Fonso yet.",
            "invalid_params" => "The request is missing a field or has one prefrontal doesn't accept.",
            "model_not_served" => "The chosen harness doesn't serve that model. Pick a model it lists.",
            "move_check_unavailable" => "The memory module couldn't check the move just now. Try again in a moment.",
            "move_unavailable" => "A module the move needs isn't running, so the move can't start.",
            "operator_carrier_required" => "Only the person, from the desktop or the paired phone, can move a Fonso to another harness.",
            "same_harness" => "This Fonso already runs on that harness.",
            "store_unavailable" => "Prefrontal couldn't read its records just now. Try again in a moment.",
            "project_folder_changing" => "The folder of this Fonso's project is being moved right now. Try again in a minute.",
            "switch_in_progress" => "A move to another harness is already running for this Fonso.",
            "switch_notice_required" => "The app has to show first what this move changes. Update the app, then start the move again.",
            "switch_not_cancellable" => "The move is past the point where it can be cancelled; it finishes or stops on its own.",
            "switch_unknown" => "No harness move with that id exists.",
            // A copy would leave this chat's older messages behind, so each of
            // these refuses instead of copying.
            "sealed_history_source_unsupported" => "The harness this Fonso runs on can't pass on its older messages yet. Update CortexKit on this computer and try again.",
            "sealed_history_destination_unsupported" => "That harness can't take over this Fonso's older messages yet. Pick another one, or update CortexKit on this computer and try again.",
            "sealed_history_parts_unreadable" => "That harness can't open this Fonso's older messages, so they would be missing there. Pick another one.",
            "sealed_history_compaction_unsupported" => "The memory module can't follow this Fonso's older messages to that harness yet. Update CortexKit on this computer and try again.",
            "switch_depends_on_parts" => "This Fonso's older messages would have stayed behind, so the move didn't start. Try again in a moment.",
            _ => "The move to another harness was refused.",
        }
    }

    pub(crate) fn outcome(self) -> HandlerOutcome {
        let Self(code, detail) = self;
        let message = Self::message_for(code).to_owned();
        if let Some(detail) = detail {
            return HandlerOutcome::ErrorWithDetail {
                code: code.into(),
                message,
                detail,
            };
        }
        if matches!(code, "move_check_unavailable" | "store_unavailable") {
            HandlerOutcome::ErrorWithDetail {
                code: code.into(),
                message,
                detail: json!({"retryable": true}),
            }
        } else {
            crate::error_outcome(code, message)
        }
    }
}

fn store_error(error: impl std::fmt::Debug) -> Refusal {
    tracing::debug!(?error, "harness switch store operation failed");
    Refusal::store_unavailable()
}

fn parse<T: DeserializeOwned>(params: Value) -> Reply<T> {
    serde_json::from_value(params).map_err(|_| Refusal("invalid_params", None))
}

#[derive(Clone, Copy, Deserialize)]
enum Harness {
    #[serde(rename = "opencode2")]
    Opencode2,
    #[serde(rename = "claude-code")]
    ClaudeCode,
    #[serde(rename = "antigravity")]
    Antigravity,
    #[serde(rename = "pi")]
    Pi,
    #[serde(rename = "broca")]
    Broca,
}

impl Harness {
    /// Every harness, in declaration order. `agent.switch_targets` lists them
    /// in this order; add each new variant here too.
    const ALL: [Self; 5] = [
        Self::Opencode2,
        Self::ClaudeCode,
        Self::Antigravity,
        Self::Pi,
        Self::Broca,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Opencode2 => "opencode2",
            Self::ClaudeCode => "claude-code",
            Self::Antigravity => "antigravity",
            Self::Pi => "pi",
            Self::Broca => "broca",
        }
    }

    fn runner_module(self) -> &'static str {
        match self {
            Self::Opencode2 | Self::ClaudeCode | Self::Antigravity | Self::Pi => THALAMUS,
            Self::Broca => BROCA,
        }
    }

    /// The name the apps show for this harness.
    fn title(self) -> &'static str {
        prefrontal_base::harness_move::start::harness_title(self.name())
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Model {
    provider: String,
    model: String,
    #[serde(
        default,
        deserialize_with = "model_variant",
        skip_serializing_if = "Option::is_none"
    )]
    variant: Option<String>,
}

fn model_variant<'de, D: serde::Deserializer<'de>>(value: D) -> Result<Option<String>, D::Error> {
    String::deserialize(value).map(Some)
}

fn valid_name(s: &str) -> bool {
    !s.is_empty() && s.trim() == s
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AgentParams {
    agent_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StartParams {
    agent_id: String,
    harness: Harness,
    model: Model,
    /// The person saw the `notice` that `agent.switch_targets` served for this
    /// harness. An app that can't show it leaves this out.
    #[serde(default)]
    notice_shown: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CancelParams {
    switch_id: String,
}

pub(crate) fn admit(route: Option<&RouteContext>) -> Reply<()> {
    use crate::operator_app_authority::operator_app;
    if route.is_some_and(|route| route.scope.is_none() && operator_app(Some(route))) {
        Ok(())
    } else {
        Err(Refusal("operator_carrier_required", None))
    }
}

pub(super) fn drivers(state: &CoreState) -> &prefrontal_base::harness_move::DriverRegistry {
    state
        .harness_switch_drivers
        .get_or_init(|| prefrontal_core_module::harness_move_clients::registry(&state.manager))
}

pub(crate) async fn serve(
    state: &CoreState,
    route: Option<&RouteContext>,
    method: &str,
    params: Value,
    connection_file: &std::path::Path,
) -> HandlerOutcome {
    if let Err(error) = admit(route) {
        return error.outcome();
    }
    if let Some(refusal) = crate::breaker_method_gate(state.breaker.as_ref(), method) {
        return refusal;
    }
    if method == START {
        if let Err(error) =
            prefrontal_base::op_error::ManagerOpError::require_current_computer(&state.store)
        {
            return crate::error_outcome(error.code, error.message);
        }
    }
    let ops = AppSwitchOps {
        store: &state.store,
        signal_switch_driver: &|id| drivers(state).signal(id),
    };
    let live = checks::Live {
        runtime: &state.manager,
        drivers: drivers(state),
        connection_file,
        declared: Default::default(),
    };
    let reply = match method {
        START => ops.start(params, &live).await,
        CANCEL => ops.cancel(params).await,
        STATUS => status(&state.store, params),
        TARGETS => targets(&state.store, params, &live).await,
        _ => unreachable!("only harness switch app operations are served here"),
    };
    reply.map_or_else(Refusal::outcome, crate::result_outcome)
}

struct AppSwitchOps<'a> {
    store: &'a AlfonsoCoreStore,
    signal_switch_driver: &'a (dyn Fn(&str) + Sync),
}

impl AppSwitchOps<'_> {
    async fn start(&self, params: Value, reads: &dyn checks::StartReads) -> Reply<Value> {
        let StartParams {
            agent_id,
            harness,
            model,
            notice_shown,
        } = parse(params)?;
        if !valid_name(&model.provider)
            || !valid_name(&model.model)
            || model.variant.as_deref().is_some_and(|s| !valid_name(s))
        {
            return Err(Refusal("invalid_params", None));
        }
        require_agent(self.store, &agent_id)?;

        let target = harness.name();
        let with_fonso = |code| Refusal(code, None).with_fact("fonso", json!({"id": agent_id}));
        let with_program = |error: Refusal| error.with_fact("program", json!({"id": target}));
        let selection = json!(model);
        if let Some(open) = self
            .store
            .open_runner_head_switch_for_agent(&agent_id)
            .map_err(store_error)?
        {
            if open.origin != "app"
                || open.target_harness != target
                || open.target_model != selection
            {
                return Err(with_fonso("switch_in_progress"));
            }
            if open.state != SwitchState::Stuck {
                return Ok(self.started(&open.id));
            }
            // Resume under the store's origin/identity check. No source is passed,
            // so if the row closed concurrently this cannot insert a new switch.
            match self
                .store
                .start_app_runner_head_switch(
                    &open.id,
                    &agent_id,
                    None,
                    target,
                    &selection,
                    prefrontal_base::clock::now_ms(),
                )
                .map_err(store_error)?
            {
                StartSwitch::AlreadyHeld(id) => return Ok(self.started(&id)),
                StartSwitch::Busy(Some(_)) => return Err(with_fonso("switch_in_progress")),
                StartSwitch::Busy(None) | StartSwitch::NoSource => {}
                StartSwitch::Held | StartSwitch::Sealing | StartSwitch::DependsOnParts => {
                    unreachable!("resume cannot insert without a source")
                }
            }
        }

        let model_check = async {
            if !checked(reads.head_choices(harness, &model)).await? {
                return Err(Refusal("model_not_served", None)
                    .with_fact("model", json!({"id": model.model})));
            }
            Ok(())
        };
        let (source, history) = move_checks(self.store, &agent_id, harness, reads, model_check)
            .await
            .map_err(|refusal| match refusal.0 {
                HISTORY_UNREAD | "move_check_unavailable" => with_fonso("move_check_unavailable"),
                "switch_in_progress"
                | "agent_moving"
                | "agent_archived"
                | "sealed_history_source_unsupported"
                | "sealed_history_compaction_unsupported" => with_fonso(refusal.0),
                "sealed_history_destination_unsupported" | "sealed_history_parts_unreadable" => {
                    with_program(with_fonso(refusal.0))
                }
                "same_harness" => with_program(with_fonso(refusal.0)),
                "harness_unsupported" => with_program(refusal),
                _ => refusal,
            })?;

        // Such a move can take away what the person can do with the Fonso later,
        // so it never starts from an app that didn't say so.
        if !notice_shown && may_leave_first_part(self.store, &agent_id, history)? {
            return Err(Refusal("switch_notice_required", None));
        }

        let id = prefrontal_base::scenario::nonce().map_err(store_error)?;
        let new = NewSwitch {
            id: &id,
            source: &source,
            harness: target,
            model: &selection,
        };
        match open_switch(self.store, &new, history, prefrontal_base::clock::now_ms()).map_err(
            |error| {
                if error.refusal()
                    == Some(prefrontal_core_store::StoreRefusal::ProjectFolderChanging)
                {
                    Refusal(
                        "project_folder_changing",
                        Some(json!({"group":"wait","retryable":true})),
                    )
                } else {
                    store_error(error)
                }
            },
        )? {
            StartSwitch::Held | StartSwitch::Sealing => Ok(self.started(&id)),
            StartSwitch::DependsOnParts => Err(with_fonso("switch_depends_on_parts")),
            StartSwitch::AlreadyHeld(id) => Ok(self.started(&id)),
            StartSwitch::Busy(Some(_)) => Err(with_fonso("switch_in_progress")),
            StartSwitch::Busy(None) => Err(with_fonso("agent_moving")),
            StartSwitch::NoSource => Err(with_program(Refusal("harness_unsupported", None))),
        }
    }

    fn started(&self, id: &str) -> Value {
        (self.signal_switch_driver)(id);
        json!({"switchId": id})
    }

    async fn cancel(&self, params: Value) -> Reply<Value> {
        let CancelParams { switch_id: id } = parse(params)?;
        if !valid_name(&id) {
            return Err(Refusal("invalid_params", None));
        }
        let notify = std::sync::Arc::new(Notify::new());
        let changes = self.store.change_feed().subscribe(Some(&[TABLE]));
        changes.set_waker(std::sync::Arc::new({
            let notify = notify.clone();
            move || notify.notify_one()
        }));
        let read = || {
            self.store
                .app_runner_head_switch(&id)
                .map_err(store_error)?
                .ok_or(Refusal("switch_unknown", None))
        };
        match self
            .store
            .cancel_app_runner_head_switch(&id, CANCELLED, prefrontal_base::clock::now_ms())
            .map_err(store_error)?
        {
            AppSwitchCancel::Unknown => return Err(Refusal("switch_unknown", None)),
            AppSwitchCancel::NotCancellable => return Err(Refusal("switch_not_cancellable", None)),
            AppSwitchCancel::Unchanged => return Ok(payload(Some(&read()?))),
            AppSwitchCancel::Started => (self.signal_switch_driver)(&id),
        }
        let deadline = tokio::time::Instant::now() + CANCEL_WAIT;
        loop {
            changes.take();
            let row = read()?;
            if row.state != SwitchState::Running {
                return Ok(payload(Some(&row)));
            }
            if tokio::time::timeout_at(deadline, notify.notified())
                .await
                .is_err()
            {
                return Ok(payload(Some(&read()?)));
            }
        }
    }
}

/// Runs every check `agent.switch_harness` makes before it starts a move of
/// this Fonso to `harness`, except the checks on the chosen model, and returns
/// the binding the move starts from and how its history moves.
/// `agent.switch_targets` runs this same function for each harness, so the list
/// can never offer a harness the start would refuse, or name another kind of
/// move than the start makes.
///
/// `model_check` runs where the start checks the chosen model: after the
/// checks on the Fonso and its current harness, and before the owner modules
/// are read. That keeps the start's order of refusals, and its reads, as they
/// were before the target list shared these checks. Once the catalog shows
/// every owner the move needs, a Thalamus pair needs source translation and
/// destination support for hosting and adopting the translated session.
async fn move_checks(
    store: &AlfonsoCoreStore,
    agent_id: &str,
    harness: Harness,
    reads: &dyn checks::StartReads,
    model_check: impl std::future::Future<Output = Reply<()>>,
) -> Reply<(RunnerHeadBinding, SwitchHistory)> {
    // A start that matches the open app switch resumes it before reaching
    // here; any switch still open now belongs to another request.
    if store
        .open_runner_head_switch_for_agent(agent_id)
        .map_err(store_error)?
        .is_some()
    {
        return Err(Refusal("switch_in_progress", None));
    }
    match checked(reads.agent_where(agent_id)).await? {
        checks::AgentWhere::Moving => return Err(Refusal("agent_moving", None)),
        checks::AgentWhere::Archived => return Err(Refusal("agent_archived", None)),
        checks::AgentWhere::Ready => {}
    }
    let source = store.runner_head_binding(agent_id).map_err(store_error)?;
    if source
        .as_ref()
        .is_some_and(|source| source.harness == harness.name())
    {
        return Err(Refusal("same_harness", None));
    }
    let source = source
        .filter(|source| source.adopted_at_ms.is_some())
        .ok_or(Refusal("harness_unsupported", None))?;

    if !copy_can_move(&source, harness.name()) {
        let catalog = known(reads.catalog()).await?;
        // A part that is still starting, for example right after an update, isn't
        // listed yet. That says nothing about what the harness can host.
        let missing = not_running(&catalog, &source, harness);
        if !missing.is_empty() {
            return Err(Refusal::move_unavailable(missing));
        }
        if chosen(reads, &source, harness).await? != SwitchHistory::Sealed {
            return Err(Refusal("harness_unsupported", None));
        }
        sealed_checks(&catalog, &source, harness, reads).await?;
        model_check.await?;
        return Ok((source, SwitchHistory::Sealed));
    }

    model_check.await?;
    let catalog = checked(reads.catalog()).await?;
    if not_running(&catalog, &source, harness).is_empty()
        && chosen(reads, &source, harness).await? == SwitchHistory::Sealed
    {
        sealed_checks(&catalog, &source, harness, reads).await?;
        return Ok((source, SwitchHistory::Sealed));
    }
    let missing = owners_available(&catalog, harness);
    if !missing.is_empty() {
        return Err(Refusal::move_unavailable(missing));
    }
    if harness.runner_module() == THALAMUS {
        let describe = checked(reads.runner_describe(&source)).await?;
        if !thalamus_moves_within(&describe, &source.harness, harness) {
            return Err(Refusal("harness_unsupported", None));
        }
        let destination = checked(reads.destination_describe(harness)).await?;
        if !thalamus_can_adopt(&destination, &source.harness, harness) {
            return Err(Refusal("harness_unsupported", None));
        }
    }
    Ok((source, SwitchHistory::Copy))
}

/// The modules that have a say in how the history moves and aren't there to be asked.
/// Without one of them only a copy is left, and its own checks name what is missing.
fn not_running(
    catalog: &CatalogList,
    source: &RunnerHeadBinding,
    harness: Harness,
) -> Vec<MissingOperation> {
    [
        (THALAMUS, "role.describe"),
        (BROCA, "role.describe"),
        (MAGIC_CONTEXT, "move.check"),
    ]
    .into_iter()
    .filter(|(id, _)| {
        *id == MAGIC_CONTEXT || *id == source.runner_module || *id == harness.runner_module()
    })
    .filter(|(id, _)| !catalog.modules.iter().any(|module| module.module_id == *id))
    .map(|(module, operation)| MissingOperation { module, operation })
    .collect()
}

async fn chosen(
    reads: &dyn checks::StartReads,
    source: &RunnerHeadBinding,
    harness: Harness,
) -> Reply<SwitchHistory> {
    known(reads.history(source, harness))
        .await?
        .map_err(|refusal| Refusal(refusal.code(), None))
}

/// What a move that leaves the older messages in place needs. The runners say in
/// `role.describe` which pairs they move, so only the other owners are looked up
/// in the catalog.
async fn sealed_checks(
    catalog: &CatalogList,
    source: &RunnerHeadBinding,
    harness: Harness,
    reads: &dyn checks::StartReads,
) -> Reply<()> {
    let mut missing = Vec::new();
    collect_history_owners(catalog, &mut missing);
    if !missing.is_empty() {
        return Err(Refusal::move_unavailable(missing));
    }
    let from = known(reads.runner_describe(source)).await?;
    let to = known(reads.destination_describe(harness)).await?;
    let packaged = move_names(&from, "exports").any(|name| name == source.harness)
        && move_names(&to, "imports").any(|name| name == harness.name());
    // A module can name a pair of its own harnesses before it packs chats for others.
    let within = || {
        source.runner_module == harness.runner_module()
            && harness_move_declaration(&from)
                .and_then(|member| member.get("within"))
                .is_some_and(|pairs| within_matches(pairs, &source.harness, harness))
    };
    if (packaged || within()) && (harness.runner_module() != THALAMUS || thalamus_adopts(&to)) {
        Ok(())
    } else {
        Err(Refusal("harness_unsupported", None))
    }
}

/// The `harness_move` format this module reads from a runner's `role.describe`.
const HARNESS_MOVE_FORMAT: &str = "harness-move/v1";

/// Whether Thalamus, from its `role.describe` answer, moves a head from its
/// own harness `from` to its own harness `to` with `harness_move.translate`.
/// The answer's `harness_move.within` lists each such pair. A runner that
/// declares no `harness_move` member, or one in another format, predates the
/// declaration: it moves between OpenCode 2 and Claude Code only.
///
/// The member's `exports` and `imports` lists are for moves by a package, which
/// only a move with sealed history uses.
fn thalamus_moves_within(describe: &Value, from: &str, to: Harness) -> bool {
    match harness_move_declaration(describe) {
        Some(member) => member
            .get("within")
            .is_some_and(|pairs| within_matches(pairs, from, to)),
        None => matches!(to, Harness::Opencode2 | Harness::ClaudeCode),
    }
}

fn harness_move_declaration(describe: &Value) -> Option<&Value> {
    describe
        .get("harness_move")
        .filter(|member| member.get("format").and_then(Value::as_str) == Some(HARNESS_MOVE_FORMAT))
}

fn move_names<'a>(describe: &'a Value, list: &str) -> impl Iterator<Item = &'a str> {
    harness_move_declaration(describe)
        .and_then(|member| member.get(list)?.as_array())
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
}

fn within_targets<'a>(pairs: &'a Value, from: &'a str) -> impl Iterator<Item = &'a str> {
    pairs
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(move |pair| {
            if pair.get("from")?.as_str()? != from {
                return None;
            }
            pair.get("to")?.as_str()
        })
}

fn within_matches(within: &Value, from: &str, to: Harness) -> bool {
    within_targets(within, from).any(|target| target == to.name())
}

/// Whether the runner declares a switch away from `from`, without checking a
/// particular chat or its model. A move between runners needs the source to
/// export the chat in a package and the destination to import it. A missing
/// answer matters only if it could change the result.
pub(super) fn can_leave_declared<'a>(
    from: &str,
    source: Option<&Value>,
    other_runners: impl IntoIterator<Item = Option<&'a Value>>,
) -> Option<bool> {
    let source = source?;
    if harness_move_declaration(source)
        .and_then(|member| member.get("within"))
        .is_some_and(|pairs| within_targets(pairs, from).any(|target| target != from))
    {
        return Some(true);
    }
    if !move_names(source, "exports").any(|name| name == from) {
        return Some(false);
    }
    let mut missing = false;
    for destination in other_runners {
        if let Some(destination) = destination {
            if move_names(destination, "imports").any(|to| to != from) {
                return Some(true);
            }
        } else {
            missing = true;
        }
    }
    (!missing).then_some(false)
}

/// A declared pair includes `harness.host_start` for the chat that the switch
/// brings, even where a new chat of that harness starts with its first message and
/// the operation isn't listed. Older Thalamus roles can adopt without declaring
/// their pairs; those have to list it.
fn thalamus_can_adopt(describe: &Value, from: &str, to: Harness) -> bool {
    thalamus_adopts(describe)
        && match harness_move_declaration(describe).and_then(|member| member.get("within")) {
            Some(pairs) => within_matches(pairs, from, to),
            None => describe
                .get("extensions")
                .and_then(Value::as_array)
                .is_some_and(|extensions| {
                    extensions
                        .iter()
                        .any(|op| op.as_str() == Some(OP_HOST_START))
                }),
        }
}

/// Whether Thalamus takes over a chat it was given with our plan.
fn thalamus_adopts(describe: &Value) -> bool {
    declares_group(describe, ADOPT_GROUP)
        && describe_advertises_plans(describe)
        && describe
            .get("majors")
            .and_then(Value::as_array)
            .and_then(|majors| {
                majors
                    .iter()
                    .find(|major| major["version"] == LLM_RUNNER_V1)
            })
            .and_then(|major| major.get("ops"))
            .and_then(Value::as_array)
            .is_some_and(|ops| ops.iter().any(|op| op.as_str() == Some(OP_SESSION_ADOPT)))
}

/// `agent.switch_targets`: one entry per harness saying whether
/// `agent.switch_harness` would accept a move there with a model that harness
/// serves. Models are not checked here; the apps read each harness's models
/// from `route.head_choices`. A refused entry carries the code, and any detail,
/// that the start would refuse with. An offered entry says how the history moves,
/// and warns while no earlier move has left older messages in place.
///
/// Every request asks the modules anew, so the list is as fresh as its reply. A
/// harness is left out while a module that decides how the history would move
/// there doesn't answer: the list never guesses, and never waits for it long.
async fn targets(
    store: &AlfonsoCoreStore,
    params: Value,
    reads: &dyn checks::StartReads,
) -> Reply<Value> {
    let AgentParams { agent_id } = parse(params)?;
    require_agent(store, &agent_id)?;
    let reads = checks::ReadOnce::new(reads);
    let checks = Harness::ALL.map(|harness| {
        let reads = &reads;
        let agent_id = &agent_id;
        async move {
            let answer = move_checks(store, agent_id, harness, reads, async { Ok(()) }).await;
            (harness, answer)
        }
    });
    let mut targets = Vec::new();
    for (harness, answer) in futures_util::future::join_all(checks).await {
        let mut target = json!({
            "harness": harness.name(),
            "runnerModule": harness.runner_module(),
            "title": harness.title(),
            "offered": false,
        });
        match answer {
            Ok((_, history)) => {
                target["offered"] = json!(true);
                target["history"] = json!(history);
                if may_leave_first_part(store, &agent_id, history)? {
                    target["notice"] = json!(FIRST_SEALED_NOTICE);
                }
            }
            // A failed read says nothing about any one harness, so the whole
            // list fails the way the start would, and the app can retry.
            Err(refusal) if matches!(refusal.0, "store_unavailable" | "move_check_unavailable") => {
                return Err(refusal)
            }
            Err(Refusal(HISTORY_UNREAD, _)) => continue,
            // No runner translates a chat into Pi, so where history can't stay in
            // place Pi was never a choice. Don't list it as one that fails.
            Err(Refusal(code, _)) if matches!(harness, Harness::Pi) && code != "same_harness" => {
                continue
            }
            Err(Refusal(code, detail)) => {
                target["reason"] = json!(code);
                if let Some(detail) = detail {
                    target["detail"] = detail;
                }
            }
        }
        targets.push(target);
    }
    Ok(json!({"targets": targets}))
}

/// Whether the switch can leave the chat's first messages behind. Earlier sealed
/// switches that found nothing closed left none.
fn may_leave_first_part(
    store: &AlfonsoCoreStore,
    agent_id: &str,
    history: SwitchHistory,
) -> Reply<bool> {
    Ok(history == SwitchHistory::Sealed
        && store
            .runner_head_sealed_parts(agent_id)
            .map_err(store_error)?
            .is_none_or(|parts| parts.is_empty()))
}

async fn checked<T>(read: impl std::future::Future<Output = Result<T, String>>) -> Reply<T> {
    match tokio::time::timeout(START_READ_TIMEOUT, read).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => {
            tracing::debug!(%error, "harness switch admission read failed");
            Err(Refusal("move_check_unavailable", None))
        }
        Err(_) => Err(Refusal("move_check_unavailable", None)),
    }
}

/// A read that only the choice of how the history moves needs.
async fn known<T>(read: impl std::future::Future<Output = Result<T, String>>) -> Reply<T> {
    checked(read)
        .await
        .map_err(|_| Refusal(HISTORY_UNREAD, None))
}

fn owners_available(catalog: &CatalogList, target: Harness) -> Vec<MissingOperation> {
    let mut missing = Vec::new();
    collect_missing(
        catalog,
        &mut missing,
        THALAMUS,
        &[
            "harness_move.freeze",
            "harness_move.translate",
            "harness_move.list_page",
            "harness_move.abort",
        ],
    );
    collect_history_owners(catalog, &mut missing);
    let (owner, ops): (_, &[_]) = match target {
        Harness::Broca => (BROCA, &["harness_move.list_page", "session.import"]),
        _ => (THALAMUS, &["harness_move.install_view"]),
    };
    collect_missing(catalog, &mut missing, owner, ops);
    missing
}

/// The owners of the chat's summaries and code history, which every kind of
/// move needs.
fn collect_history_owners(catalog: &CatalogList, missing: &mut Vec<MissingOperation>) {
    use prefrontal_base::harness_move::ports::{AFT_MODULE, COPY_SESSION_OP};

    collect_missing(
        catalog,
        missing,
        MAGIC_CONTEXT,
        &[
            "wrapup.start",
            "summarizer.read",
            "summarizer.watch",
            "move.check",
            "move.run",
        ],
    );
    collect_missing(catalog, missing, AFT_MODULE, &[COPY_SESSION_OP]);
}

fn collect_missing(
    catalog: &CatalogList,
    missing: &mut Vec<MissingOperation>,
    owner: &'static str,
    ops: &[&'static str],
) {
    for op in ops {
        if !contains_management_operation(catalog, owner, op) {
            missing.push(MissingOperation {
                module: owner,
                operation: op,
            });
        }
    }
}

fn require_agent(store: &AlfonsoCoreStore, id: &str) -> Reply<()> {
    if !valid_name(id) {
        return Err(Refusal("invalid_params", None));
    }
    store
        .get_agent_row(id)
        .map_err(store_error)?
        .map(|_| ())
        .ok_or(Refusal("agent_unknown", None))
}

pub(crate) fn status(store: &AlfonsoCoreStore, params: Value) -> Reply<Value> {
    let AgentParams { agent_id } = parse(params)?;
    require_agent(store, &agent_id)?;
    Ok(payload(
        store
            .latest_app_runner_head_switch(&agent_id)
            .map_err(store_error)?
            .as_ref(),
    ))
}

fn payload(row: Option<&HarnessSwitch>) -> Value {
    json!({"switch": row.map(record)})
}

/// The step an app is told about. Copying the undo history takes a moment and
/// means nothing to the person, so it shows as the step that comes after it.
fn served_step(app: &AppSwitchProgress) -> SwitchStep {
    match app.step {
        SwitchStep::CodeHistory if app.steps.contains_key(&SwitchStep::MoveMemory) => {
            SwitchStep::MoveMemory
        }
        SwitchStep::CodeHistory => SwitchStep::Start,
        step => step,
    }
}

fn record(row: &HarnessSwitch) -> Value {
    let app = row
        .app
        .as_ref()
        .expect("only app switches have a wire record");
    let order: Vec<_> = match row.history {
        SwitchHistory::Copy => app_switch_steps(&row.target_harness).collect(),
        SwitchHistory::Sealed => sealed_switch_steps().collect(),
    };
    let current = served_step(app);
    let steps: Vec<_> = order
        .into_iter()
        .filter(|name| *name != SwitchStep::CodeHistory)
        .filter_map(|name| {
            // A step can be missing in the row, for example when the chat has no memory.
            let mut state = *app.steps.get(&name)?;
            if name == current {
                state = *app.steps.get(&app.step)?;
            }
            let mut step = json!({"name": name, "state": state});
            if name == app.step && state == SwitchStepState::Waiting {
                if let Some(until) = app.until_ms {
                    step["untilMs"] = json!(until);
                }
                if name == SwitchStep::Hold
                    && row.state == SwitchState::Running
                    && app.abort.is_none()
                {
                    if let Some(blocker) = &app.freeze_blocker {
                        let mut visible = json!({"code": blocker.code, "text": blocker.text});
                        if let Some(since) = blocker.since_ms {
                            visible["since_ms"] = json!(since);
                        }
                        if let Some(tool) = &blocker.tool {
                            visible["tool"] = json!(tool);
                        }
                        step["blocker"] = visible;
                    }
                }
            }
            if let Some(progress) = app.progress.as_ref().and_then(Value::as_object) {
                // The progress belongs to the summary, or before it to the count of
                // sealed messages, which is gone once that step is done.
                let sealing = app.step == SwitchStep::Seal;
                let mut visible = if name
                    == (if sealing {
                        SwitchStep::Seal
                    } else {
                        SwitchStep::WrapUp
                    }) {
                    progress.clone()
                } else {
                    Default::default()
                };
                visible.remove("owner_stop");
                visible.remove("owner_transport");
                visible.remove("retirement_release");
                if name == current {
                    if let Some(cause) = progress.get("owner_transport") {
                        visible.insert("owner_transport".into(), cause.clone());
                    }
                }
                if !visible.is_empty()
                    || (name == SwitchStep::WrapUp && !sealing && progress.is_empty())
                {
                    step["progress"] = Value::Object(visible);
                }
            }
            Some(step)
        })
        .collect();
    let from = row
        .source
        .plan
        .get("model")
        .filter(|model| model.is_object())
        .unwrap_or(&row.source.model);
    let mut record = json!({
        "switchId": row.id,
        "agentId": row.source.agent_id,
        "from": {"harness": row.source.harness, "model": wire_model(from)},
        "to": {"harness": row.target_harness, "model": wire_model(&row.target_model)},
        "state": row.state,
        "step": current,
        "steps": steps,
        "cancellable": app.cancellable,
        "startedAtMs": app.started_at_ms,
        "endedAtMs": app.ended_at_ms,
    });
    if let Some(stopped) = app.stopped.as_ref() {
        record["stopped"] = json!({"code": stopped.code, "message": stopped.message});
        if let Some(detail) = &stopped.detail {
            record["stopped"]["detail"] = detail.clone();
        }
        prefrontal_base::cause_answer::add_to(
            &mut record["stopped"],
            [prefrontal_base::harness_move::stopped_cause(stopped)],
        );
    }
    record
}

fn wire_model(model: &Value) -> Value {
    let mut result = serde_json::Map::new();
    for key in ["provider", "model", "variant"] {
        if let Some(value) = model.get(key).filter(|value| !value.is_null()) {
            result.insert(key.into(), value.clone());
        }
    }
    Value::Object(result)
}
