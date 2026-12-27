//! The capabilities a session can't go without: its persona lists them as
//! mandatory, or a worker inherits them from the Fonso that launches it.
//!
//! A tool that carries the capability's tag meets the need. So do the hooks of
//! the module that the tag's namespace names, once the plan holds them: for
//! `team-rules:command_check/v1`, the module `team-rules` lists
//! `command-check/v1` in its manifest beside
//! [`STEP_TRANSFORM_PROVIDES`](super::step_transform::STEP_TRANSFORM_PROVIDES).
//! The entry in the manifest alone isn't enough.

use std::{collections::BTreeSet, future::Future, path::Path, time::Duration};

use serde_json::{json, Map, Value};
use subc_protocol::ErrorBody;

use super::{
    plan::{PlanSpec, SessionKind},
    preflight::{Discovery, PreflightError, PreflightPort, Preflighter},
    production::ComposeError,
};

pub const UNSERVED_CODE: &str = "persona_capability_unserved";
const UNSERVED: &str = "A capability this Fonso's persona requires isn't served by any module on this computer, so its plan can't be built.";

/// The mandatory capabilities a composition has to meet.
#[derive(Debug, Clone, Default)]
pub struct RequiredCapabilities {
    pub tags: Vec<String>,
    /// Ask again, within the composition's time, a module whose hooks one of
    /// the tags needs. A refresh asks once: its session keeps the plan it has.
    pub wait: bool,
    /// The step-transform items of the plan a refreshed session runs on. The
    /// hooks a tag needs may not become weaker in the middle of a session.
    pub accepted_hooks: Vec<Value>,
    /// For a worker, the modules whose hooks its Fonso's plan has.
    pub hooked: BTreeSet<String>,
}

/// Why no module's hooks meet a mandatory capability.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnservedReason {
    NotInstalled,
    RunnerHasNoHooks,
    NotAnswering,
    DeclarationRefused,
    /// It answered as the contract asks, and names no hook that this session may
    /// have.
    NothingDeclared,
    /// Its answer or the list in its manifest breaks the contract, so nobody
    /// knows what it does. That stays so until the module is replaced.
    AnswerUnusable,
    HookNotRun,
    /// The module needs a capability group that the runner doesn't declare.
    RunnerLacksGroup,
    /// The provider declares less than the running session's plan holds.
    DeclaresLess,
    /// The person hasn't answered yet whether the module may work in chats.
    WaitingForPermission,
    /// The person said no, or took the yes away.
    NotAllowed,
}

impl UnservedReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NotInstalled => "not_installed",
            Self::RunnerHasNoHooks => "runner_has_no_hooks",
            Self::NotAnswering => "not_answering",
            Self::DeclarationRefused => "declaration_refused",
            Self::NothingDeclared => "nothing_declared",
            Self::AnswerUnusable => "answer_unusable",
            Self::HookNotRun => "hook_not_run",
            Self::RunnerLacksGroup => "runner_lacks_group",
            Self::DeclaresLess => "declares_less",
            Self::WaitingForPermission => "waiting_for_permission",
            Self::NotAllowed => "not_allowed",
        }
    }

    /// Whether only the person's answer is missing.
    pub fn is_permission(self) -> bool {
        matches!(self, Self::WaitingForPermission | Self::NotAllowed)
    }

    /// What a person reads. A model reads it after [`UNSERVED`].
    fn sentence(self, module: &str) -> String {
        match self {
            Self::NotInstalled => "It needs a module that isn't installed on this computer.".into(),
            Self::RunnerHasNoHooks => "It needs checks that the program running its chat can't do.".into(),
            Self::NotAnswering => format!("It needs {module}, which isn't answering right now."),
            Self::DeclarationRefused => format!("It needs {module}, which refused to say what it checks."),
            Self::NothingDeclared => format!("It needs {module}, which has no checks for this kind of chat."),
            Self::AnswerUnusable => format!("It needs {module}, whose description of its own checks is faulty. Only another version of {module} changes that."),
            Self::RunnerLacksGroup => format!("It needs {module}, which needs something that the program running its chat can't do. A newer version of that program can change that."),
            Self::DeclaresLess => format!("The module {module} checks less now than when this chat started, so the chat keeps the setup it has."),
            Self::HookNotRun => format!("It needs {module}, but the program running its chat leaves out one of its checks."),
            Self::WaitingForPermission => format!("This Fonso needs {module} in its chat. Allow it on the card in Approvals."),
            Self::NotAllowed => format!("This Fonso needs {module}, and you haven't allowed it in your chats. You can change that on the Permissions page."),
        }
    }

    /// Why a chat waits for a module that the person allowed, whatever its
    /// persona needs.
    fn allowed_module_sentence(self, module: &str) -> String {
        match self {
            Self::HookNotRun | Self::RunnerHasNoHooks => format!("You allowed the module {module} in your chats, but the program that runs this chat is too old for it. The chat waits until that program is updated, or until you turn the module off or revoke its permission on the Permissions page."),
            Self::AnswerUnusable => format!("You allowed the module {module} in your chats, but its description of what it does there is faulty. The chat waits until you install another version of the module, or until you turn it off or revoke its permission on the Permissions page."),
            Self::RunnerLacksGroup => format!("You allowed the module {module} in your chats, but it needs something that the program running this chat can't do. The chat waits until you update that program or the module, or until you turn the module off or revoke its permission on the Permissions page."),
            _ => format!("You allowed the module {module} in your chats, and it doesn't answer right now. The chat waits until it runs, or until you turn it off or revoke its permission on the Permissions page."),
        }
    }
}

/// Why a provider's hooks aren't in a plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Omission {
    pub reason: UnservedReason,
    /// With [`UnservedReason::RunnerLacksGroup`], the groups that are missing.
    pub groups: Vec<String>,
}

impl From<UnservedReason> for Omission {
    fn from(reason: UnservedReason) -> Self {
        Self {
            reason,
            groups: Vec::new(),
        }
    }
}

/// A mandatory capability that nothing in the plan meets.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
pub struct Unserved {
    pub capability: String,
    pub module: Option<String>,
    /// `None` when it isn't known whether a module offers the capability, for
    /// example while a tool provider doesn't answer.
    pub reason: Option<UnservedReason>,
    /// The card on which the person can allow the module.
    #[serde(default)]
    pub card_id: Option<String>,
    /// The groups that the module needs and the runner doesn't declare.
    #[serde(default)]
    pub groups: Vec<String>,
}

impl Unserved {
    pub fn new(capability: &str) -> Self {
        Self {
            capability: capability.to_owned(),
            module: None,
            reason: None,
            card_id: None,
            groups: Vec::new(),
        }
    }

    pub fn with_card(mut self, card_id: Option<&str>) -> Self {
        self.card_id = card_id.map(str::to_owned);
        self
    }

    pub fn because(mut self, reason: UnservedReason) -> Self {
        self.reason = Some(reason);
        self
    }

    pub fn by(mut self, module: &str) -> Self {
        self.module = Some(module.to_owned());
        self
    }

    pub fn retryable(&self) -> bool {
        self.reason == Some(UnservedReason::NotAnswering)
    }

    /// What a caller that tries again itself reads.
    pub fn message(&self) -> String {
        let reason = match self.reason {
            Some(reason) if !reason.is_permission() && !self.is_allowed_module() => {
                format!("{UNSERVED} {}", self.reason_text())
            }
            _ => self.reason_text(),
        };
        if self.retryable() {
            format!("{reason} Try again in a minute.")
        } else {
            reason
        }
    }

    /// The reason alone, for a person who is told separately whether Prefrontal
    /// tries the start again.
    pub fn reason_text(&self) -> String {
        let module = self.module.as_deref().unwrap_or_default();
        match self.reason {
            Some(reason) if reason.is_permission() || !self.is_allowed_module() => {
                reason.sentence(module)
            }
            Some(reason) => reason.allowed_module_sentence(module),
            None => UNSERVED.to_owned(),
        }
    }

    /// The chat needs the module because the person allowed it, not because its
    /// persona asks for it.
    pub fn is_allowed_module(&self) -> bool {
        super::module_hooks::policy::module_of_required_tag(&self.capability).is_some()
    }

    /// What a person reads when a quick session doesn't start, and a model when
    /// a sidekick or a review seat doesn't, because of an allowed module.
    pub fn not_started(&self) -> String {
        let module = self.module.as_deref().unwrap_or_default();
        match self.reason {
            Some(UnservedReason::HookNotRun | UnservedReason::RunnerHasNoHooks) => format!("This session didn't start. The module {module} is allowed in chats, but the program that runs this session is too old for it. Update that program, or turn the module off or revoke its permission on the Permissions page."),
            Some(UnservedReason::AnswerUnusable) => format!("This session didn't start. The module {module} is allowed in chats, but its description of what it does there is faulty. Install another version of the module, or turn it off or revoke its permission on the Permissions page."),
            Some(UnservedReason::RunnerLacksGroup) => format!("This session didn't start. The module {module} is allowed in chats, but it needs something that the program running this session can't do. Update that program or the module, or turn the module off or revoke its permission on the Permissions page."),
            _ => format!("This session didn't start. The module {module} is allowed in chats, and it doesn't answer right now. Start the session again when the module runs, or turn the module off or revoke its permission on the Permissions page."),
        }
    }

    pub fn detail(&self) -> Value {
        let mut detail = json!({"capability": self.capability});
        if let Some(module) = &self.module {
            detail["module"] = json!(module);
        }
        if let Some(reason) = self.reason {
            detail["reason"] = json!(reason.as_str());
        }
        if self.retryable() {
            detail["retryable"] = json!(true);
        }
        if let Some(card) = &self.card_id {
            detail["card_id"] = json!(card);
        }
        if !self.groups.is_empty() {
            detail["groups"] = json!(self.groups);
        }
        detail
    }

    pub fn refusal(&self) -> ErrorBody {
        ErrorBody::new(UNSERVED_CODE, self.message()).with_detail(self.detail())
    }

    /// Why a plan was refused with [`UNSERVED_CODE`], without the advice that
    /// [`Unserved::message`] adds. Other refusals with that code name no
    /// [`UnservedReason`], and their message is the reason.
    pub fn refusal_reason(error: &ErrorBody) -> String {
        error
            .detail
            .clone()
            .and_then(|detail| serde_json::from_value::<Self>(detail).ok())
            .filter(|unserved| unserved.reason.is_some())
            .map_or_else(|| error.message.clone(), |unserved| unserved.reason_text())
    }

    /// The refusal of a worker's launch. It already waited for the module, so
    /// the launch isn't repeated by itself; `retryable` in the detail tells the
    /// launching Fonso that doing it again can help.
    pub fn wire_error(&self) -> crate::persona::wire::WireError {
        crate::persona::wire::WireError::new(UNSERVED_CODE, self.message())
            .with_details(self.detail())
    }
}

/// Whether the plan offers a tool with `tag`, directly or in programs.
pub fn tools_meet(spec: &PlanSpec, tag: &str) -> bool {
    spec.tool_items
        .iter()
        .flat_map(|item| &item.tools)
        .any(|tool| tool.capabilities.iter().any(|known| known == tag))
        || spec
            .tool_definitions
            .values()
            .any(|tool| tool_has(tool, tag))
}

fn tool_has(tool: &Value, tag: &str) -> bool {
    tool["capabilities"]
        .as_array()
        .is_some_and(|tags| tags.iter().any(|known| known == tag))
}

/// Whether hooks in the plan meet `tag`. `None` when the module it names isn't
/// listed with it; the error says why an offering module's hooks aren't there.
pub fn hooks_meet(spec: &PlanSpec, modules: &[Value], tag: &str) -> Option<Result<(), Unserved>> {
    let module = super::step_transform::offering(modules, tag)?;
    if spec
        .step_transform_items
        .iter()
        .any(|item| item.item.provider == module && !item.subscriptions.is_empty())
    {
        return Some(Ok(()));
    }
    let Omission { reason, groups } = spec
        .step_transform_omissions
        .get(module)
        .cloned()
        .unwrap_or(UnservedReason::NothingDeclared.into());
    let policy = spec.module_hooks.policy.as_ref();
    let card = policy
        .and_then(|policy| policy.card(module))
        .filter(|_| reason == UnservedReason::WaitingForPermission);
    let mut unserved = Unserved::new(tag).by(module).because(reason);
    unserved.groups = groups;
    Some(Err(unserved.with_card(card)))
}

/// Why a capability is unmet that no module offers with a tool or with hooks.
/// `unanswered` names the tool providers that didn't say what they serve.
pub fn unoffered(modules: &[Value], tag: &str, unanswered: &BTreeSet<String>) -> Unserved {
    let unserved = Unserved::new(tag);
    match tag.split_once(':') {
        Some((module, _)) => {
            let silent = unanswered.contains(module)
                || listed(modules, module).is_some_and(declares_nothing_yet);
            unserved.by(module).because(if silent {
                UnservedReason::NotAnswering
            } else {
                UnservedReason::NotInstalled
            })
        }
        None if unanswered.is_empty() => unserved.because(UnservedReason::NotInstalled),
        None => unserved,
    }
}

fn listed<'a>(modules: &'a [Value], module: &str) -> Option<&'a Value> {
    modules.iter().find(|entry| entry["module_id"] == module)
}

/// Whether a listed module is still starting: the daemon then lists it without
/// what its manifest offers.
fn declares_nothing_yet(entry: &Value) -> bool {
    entry["ready"] != true
        && entry
            .pointer("/capabilities/provides")
            .and_then(Value::as_array)
            .is_none_or(Vec::is_empty)
}

/// Whether one of a persona's mandatory `tags` needs the hooks of a module in
/// the list. A module that is still starting doesn't say yet what it offers, so
/// a tag that names it counts too.
pub fn needs_step_transform(modules: &[Value], tags: &[String]) -> bool {
    tags.iter()
        .any(|tag| super::step_transform::offering(modules, tag).is_some())
        || still_starting(modules, tags).is_some()
}

/// The first of `tags` whose module is listed but still starting.
pub fn still_starting(modules: &[Value], tags: &[String]) -> Option<Unserved> {
    tags.iter().find_map(|tag| {
        let (module, _) = tag.split_once(':')?;
        listed(modules, module)
            .is_some_and(declares_nothing_yet)
            .then(|| {
                Unserved::new(tag)
                    .by(module)
                    .because(UnservedReason::NotAnswering)
            })
    })
}

const MODULE_LIST_INTERVAL: Duration = Duration::from_secs(1);

/// Read the module list, again and again while a module that one of `tags`
/// names is starting. After `deadline`, the list as it is then.
pub async fn settled_modules<E, F, Fut>(
    tags: &[String],
    deadline: tokio::time::Instant,
    mut read: F,
) -> Result<Vec<Value>, E>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Vec<Value>, E>>,
{
    loop {
        let modules = read().await?;
        if still_starting(&modules, tags).is_none()
            || tokio::time::Instant::now() + MODULE_LIST_INTERVAL >= deadline
        {
            return Ok(modules);
        }
        tokio::time::sleep(MODULE_LIST_INTERVAL).await;
    }
}

/// Whether the session gets a tool that runs commands or changes files.
pub fn acts_on_files(spec: &PlanSpec) -> bool {
    any_acts_on_files(
        spec.tool_items
            .iter()
            .flat_map(|item| &item.tools)
            .flat_map(|tool| &tool.capabilities)
            .map(String::as_str),
    )
}

/// [`acts_on_files`] for a plan that is already built.
pub fn plan_acts_on_files(plan: &Value) -> bool {
    let list = |value: &'_ Value| value.as_array().cloned().unwrap_or_default();
    list(&plan["composition"]["providers"])
        .iter()
        .flat_map(|provider| list(&provider["tools"]))
        .any(|tool| {
            any_acts_on_files(
                tool["capabilities"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str),
            )
        })
}

fn any_acts_on_files<'a>(mut tags: impl Iterator<Item = &'a str>) -> bool {
    tags.any(|tag| crate::persona::role::contract::workers::READ_ONLY_DENYLIST.contains(&tag))
}

/// The mandatory capabilities that `plan` meets with tools of a module that is
/// still installed. A worker of that Fonso doesn't inherit them.
pub fn met_by_planned_tools(plan: &Value, modules: &[Value], tag: &str) -> bool {
    let installed = |module: &str| {
        prefrontal_core::is_self(module) || modules.iter().any(|entry| entry["module_id"] == module)
    };
    let direct = plan["composition"]["providers"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|provider| {
            provider["provider"].as_str().is_some_and(installed)
                && provider["tools"]
                    .as_array()
                    .is_some_and(|tools| tools.iter().any(|tool| tool_has(tool, tag)))
        });
    direct
        || super::head_selection::HeadSelection::from_plan(plan)
            .ok()
            .flatten()
            .and_then(|mut selection| selection.capabilities.remove(tag))
            .is_some_and(|selected| {
                !selected.tools.is_empty() && selected.provider.as_deref().is_some_and(installed)
            })
}

/// Check a worker's composed plan against the capabilities it inherits. Its
/// Fonso's plan doesn't meet them with tools of an installed module, so either
/// the plan has the hooks, or the Fonso's plan is older than what its persona
/// or its modules say now.
pub(super) async fn check_inherited<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    spec: &PlanSpec,
    modules: &[Value],
    cwd: &Path,
    tags: &[String],
) -> Result<(), ComposeError> {
    for tag in tags {
        if let Some(unserved) = unmet_by_worker(preflighter, spec, modules, cwd, tag).await {
            return Err(ComposeError::RequiredCapabilityUnserved(unserved));
        }
    }
    Ok(())
}

async fn unmet_by_worker<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    spec: &PlanSpec,
    modules: &[Value],
    cwd: &Path,
    tag: &str,
) -> Option<Unserved> {
    // Only tools can serve any other tag, and those aren't inherited.
    let (module, _) = super::step_transform::hook_tag(tag)?;
    if let Some(met) = hooks_meet(spec, modules, tag) {
        return met.err();
    }
    let unserved = unoffered(modules, tag, &BTreeSet::new());
    let hooked = preflighter.required_capabilities.hooked.contains(module);
    if hooked || listed(modules, module).is_none() {
        return Some(unserved);
    }
    if unserved.retryable() {
        return Some(unserved);
    }
    // Only the module's own tools show whether it serves the tag with tools,
    // which a worker doesn't inherit. While it doesn't say, the worker could
    // miss its checks, so it doesn't start.
    match tool_tags(preflighter, modules, module, cwd).await {
        Ok(tags) => (!tags.iter().any(|known| known == tag)).then_some(unserved),
        Err(_) => Some(
            Unserved::new(tag)
                .by(module)
                .because(UnservedReason::NotAnswering),
        ),
    }
}

/// Every tag that a tool provider puts on a tool for a Fonso.
async fn tool_tags<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    module: &str,
    cwd: &Path,
) -> Result<Vec<String>, PreflightError> {
    if preflighter.discovery(modules, module, cwd).await? != Discovery::Confirmed {
        return Ok(Vec::new());
    }
    let empty = Map::new();
    let default = preflighter.manifest(module, cwd, "", &empty, false).await?;
    let preset = preflighter.listed_preset(module, &default, SessionKind::Head.role_preset());
    let head = match preset {
        Some(preset) => {
            preflighter
                .manifest(module, cwd, preset, &empty, false)
                .await?
                .tools
        }
        None => Vec::new(),
    };
    Ok(default
        .tools
        .into_iter()
        .chain(head)
        .flat_map(|tool| tool.capabilities)
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    const TAG: &str = "team-rules:command_check/v1";

    #[tokio::test(start_paused = true)]
    async fn a_starting_module_is_waited_for_and_a_missing_one_is_not() {
        let tags = [TAG.to_owned()];
        let starting = json!({"module_id":"team-rules","ready":false});
        let ready = json!({"module_id":"team-rules","ready":true,"capabilities":{"provides":[
            super::super::step_transform::STEP_TRANSFORM_PROVIDES, "command-check/v1"
        ]}});
        let limit = Duration::from_secs(75);
        for (seconds, lists) in [
            (
                3,
                vec![starting.clone(), starting.clone(), starting.clone(), ready],
            ),
            (0, vec![json!({"module_id":"other","ready":false})]),
            (74, vec![starting]),
        ] {
            let started = tokio::time::Instant::now();
            let mut lists = lists.into_iter().peekable();
            let mut current = Value::Null;
            let modules = settled_modules(&tags, started + limit, || {
                current = lists.next().unwrap_or(current.clone());
                std::future::ready(Ok::<_, ()>(vec![current.clone()]))
            })
            .await
            .unwrap();
            assert_eq!(started.elapsed(), Duration::from_secs(seconds));
            assert_eq!(modules, [current]);
            let unserved = still_starting(&modules, &tags);
            assert_eq!(unserved.is_some(), seconds == 74);
            if let Some(unserved) = unserved {
                assert_eq!(
                    unserved.detail(),
                    json!({"capability":TAG,"module":"team-rules","reason":"not_answering","retryable":true})
                );
            }
        }
    }

    #[test]
    fn a_person_reads_only_the_reason_of_a_refusal() {
        for (reason, advice) in [
            (UnservedReason::NotAnswering, " Try again in a minute."),
            (UnservedReason::HookNotRun, ""),
        ] {
            let error = Unserved::new(TAG)
                .by("team-rules")
                .because(reason)
                .refusal();
            let text = Unserved::refusal_reason(&error);
            assert!(!text.contains("Try again"), "{text}");
            assert_eq!(error.message, format!("{UNSERVED} {text}{advice}"));
        }
        let other =
            ErrorBody::new(UNSERVED_CODE, "Another reason.").with_detail(json!({"capability":TAG}));
        assert_eq!(Unserved::refusal_reason(&other), "Another reason.");
    }

    #[test]
    fn a_workers_refusal_reads_like_its_fonsos() {
        let unserved = Unserved::new(TAG)
            .by("team-rules")
            .because(UnservedReason::HookNotRun);
        let (fonso, worker) = (unserved.refusal(), unserved.wire_error());
        assert_eq!(fonso.code, worker.code);
        assert_eq!(fonso.message, worker.message);
        assert_eq!(fonso.detail, Some(worker.details.clone()));
        // The launch has already waited, so it isn't repeated by itself.
        assert!(!worker.retryable);
    }
}
