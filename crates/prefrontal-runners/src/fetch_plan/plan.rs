//! The fetch plan core sends a runner on a session's first `session.send`,
//! and the composition it carries. The wire is pinned by
//! `test-vectors/fetch-plan-v1`, whose README is the field-by-field reference.
//!
//! A plan names, per provider, the preset and params the runner fetches it
//! with. It carries the session's composition: for every provider in the
//! plan, its module id, the final tool names it serves and each tool's
//! capability tags. Core computes the composition from each tool provider's
//! preflight manifest (see [`super::preflight`]), so every fetch the runner
//! makes is resolved against the same final tool set, core's own persona
//! fetch included.
//!
//! Everything here is pure: a [`PlanSpec`] in, a [`FetchPlan`] (the plan's
//! JSON, its composition digest and its identity) out.

use std::collections::{BTreeMap, BTreeSet};

use cortexkit_role_llm_runner::delivery_order::{Slot, Template};
use cortexkit_role_llm_runner::tool_routes::ToolRoutes;
use serde_json::{json, Map, Value};

/// prefrontal-core's module id, as a plan names it.
pub const CORE_PROVIDER: &str = prefrontal_core::MODULE_ID;
pub const AFT_PROVIDER: &str = "aft";
pub const COMPACTING_PREFLIGHT_CAPABILITY: &str = "compacting-preflight/v1";
/// (Runner module, compaction provider) pairs whose cost per model step stays
/// flat on a long history. A pair belongs here only once a benchmark of both
/// sides shows it: the median and p95 cost of every part they run on each step
/// at 150,000 and 500,000 messages is at most 2.0 times the cost at 1,000, or
/// under 2 ms whatever the ratio. A runner-hosted head carries its context provider's compaction
/// item only for a listed pair, and only while both sides still declare the
/// capabilities.
pub const HEAD_COMPACTION_BENCHMARKED: &[(&str, &str)] = &[
    ("thalamus-harness", "magic-context"),
    ("broca", "magic-context"),
];

/// A module can host several harnesses; its measured compaction pair must not
/// opt a newly hosted harness into compaction without its own benchmark.
pub fn head_compaction_benchmarks(harness: &str) -> &'static [(&'static str, &'static str)] {
    match harness {
        "opencode" | "opencode2" | "pi" | "claude-code" | "broca" => HEAD_COMPACTION_BENCHMARKED,
        "antigravity" => &[("thalamus-harness", "magic-context")],
        _ => &[],
    }
}
pub const OPTIONAL_TOOLS_CAPABILITY: &str = "fetch-plan-optional-tools/v1";

/// Legacy forwarding names reserved to core on worker and service plans.
pub const CORE_ONLY_TOOLS: &[&str] = &["browser_use", "computer_use"];
/// The search name core must not serve on Broca plans.
pub const DIRECT_WEB_SEARCH: &str = "web_search";

pub fn has_runner_head_core_item(plan: &Value) -> bool {
    plan["tool_items"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|item| {
            item["provider"]
                .as_str()
                .is_some_and(prefrontal_core::is_self)
                && item["preset"] == crate::runner_head_tools::PRESET
        })
}

pub fn composed_tool_names<'a>(plan: &'a Value, module: &str) -> impl Iterator<Item = &'a str> {
    composed_tools(plan, module).filter_map(|tool| tool["name"].as_str())
}

pub(crate) fn composed_tools<'a>(plan: &'a Value, module: &str) -> impl Iterator<Item = &'a Value> {
    plan["composition"]["providers"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|provider| provider["provider"] == module)
        .and_then(|provider| provider["tools"].as_array())
        .into_iter()
        .flatten()
}

/// One tool of a provider's manifest: its model-facing name and capability
/// tags.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComposedTool {
    pub name: String,
    pub capabilities: Vec<String>,
}
prefrontal_core::held_bytes!(ComposedTool { name, capabilities });

impl ComposedTool {
    pub fn new(name: impl Into<String>, capabilities: &[&str]) -> Self {
        Self {
            name: name.into(),
            capabilities: capabilities.iter().map(|tag| (*tag).to_owned()).collect(),
        }
    }
}

/// A plan item: provider, preset and params, passed to the provider verbatim.
#[derive(Debug, Clone, PartialEq)]
pub struct PlanItem {
    pub provider: String,
    pub preset: Option<String>,
    pub params: Map<String, Value>,
    /// Tool and system-text items may be optional; a head's persona never is.
    pub optional: bool,
}

impl PlanItem {
    pub fn new(provider: impl Into<String>, preset: impl Into<String>, params: Value) -> Self {
        Self {
            provider: provider.into(),
            preset: Some(preset.into()),
            params: match params {
                Value::Object(map) => map,
                _ => Map::new(),
            },
            optional: false,
        }
    }

    pub fn optional(mut self) -> Self {
        self.optional = true;
        self
    }

    fn to_value(&self) -> Value {
        let mut value = json!({
            "provider": self.provider,
            "params": Value::Object(self.params.clone()),
        });
        if let Some(preset) = &self.preset {
            value["preset"] = json!(preset);
        }
        // Producers omit the member unless it is true (fetch-plan-v1 README,
        // "Optional").
        if self.optional {
            value["optional"] = json!(true);
        }
        value
    }
}

/// A tool provider's item together with its preflight manifest: the tools
/// it would serve for that preset and params, in its catalog order.
#[derive(Debug, Clone, PartialEq)]
pub struct ToolItem {
    pub item: PlanItem,
    pub tools: Vec<ComposedTool>,
}

/// A step-transform item: an item plus its frozen subscriptions, copied from
/// the provider's per-preset declaration.
#[derive(Debug, Clone, PartialEq)]
pub struct StepItem {
    pub item: PlanItem,
    pub subscriptions: Vec<Value>,
}

impl StepItem {
    fn to_value(&self) -> Value {
        let mut value = self.item.to_value();
        value["subscriptions"] = Value::Array(self.subscriptions.clone());
        value
    }
}

/// Everything a plan is built from.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PlanSpec {
    /// No person drives this session; omit the wire member on older runners.
    pub non_person: bool,
    /// Tool providers in model-facing order.
    pub tool_items: Vec<ToolItem>,
    /// Per-provider display hints for tool items, kept separate from provider inputs.
    pub tool_upfront: BTreeMap<String, Vec<String>>,
    /// Per-provider routing metadata populated only by runner-head composition.
    pub tool_routes: BTreeMap<String, ToolRoutes>,
    /// System-prompt providers in precedence order, core first.
    pub system_text_items: Vec<PlanItem>,
    /// Provider opt-ins and declared harness facts, retained off-wire until model selection.
    pub system_text_facts: super::system_text_facts::Context,
    pub compaction_item: Option<PlanItem>,
    pub senders: Vec<cortexkit_role_llm_runner::delivery_order::PlanSender>,
    /// Modules the runner must let read this session (`app_readers`). Empty
    /// means the plan names none and the runner keeps its own read admission.
    pub readers: Vec<String>,
    /// No module but the owner may read this session. The plan then carries an
    /// empty `readers` list, because runners let every module read a session
    /// whose plan has none.
    pub closed_to_readers: bool,
    /// Bare module principals admitted to prepare isolated answer forks.
    pub fork_callers: Vec<String>,
    pub step_transform_items: Vec<StepItem>,
    /// Step-transform providers whose hooks aren't in the plan, with the reason.
    pub step_transform_omissions: BTreeMap<String, super::required::Omission>,
    /// Whose hooks the plan may hold, and what they may replace.
    pub module_hooks: super::module_hooks::PlanHooks,
    /// The capabilities the runner declares in `role.describe`.
    pub runner_capabilities: RunnerCapabilities,
    /// The repository provider's shell tool takes a `runon` argument: its input schema
    /// in the preflight catalog declares that property. The composition carries no
    /// schemas, so this never reaches the plan or the wire; core records it in the
    /// worker's run state for role rendering.
    pub shell_takes_runon: bool,
    /// Availability observed while composing; refresh uses it without changing wire bytes.
    pub provider_observations: super::provider::ProviderObservations,
    /// Unavailable providers whose tools in this spec come from the last accepted
    /// plan, narrowed to what the head's configuration still allows.
    pub retained_providers: BTreeSet<String>,
    /// Text-only provider probes that failed without confirming the system text is gone.
    pub unavailable_system_text: BTreeSet<String>,
    pub provider_fingerprints: super::provider::CatalogFingerprints,
    /// Full preflight tool definitions retained by core, never sent in the plan.
    pub tool_definitions: prefrontal_core_store::runner_head_typed::ToolDefinitions,
    /// Session-local authorization evidence for catalog-absence grace; not wire data.
    pub app_server_state: super::app_server::State,
    /// The word the plan's guidance tells the model to end a turn with after
    /// it already answered through a tool (llm-runner §9.27). Display data the
    /// apps use to hide that closing line; the runner never shows it to the
    /// model. Only head composition sets it, through [`say_turn_end_word`].
    pub turn_end_word: Option<String>,
    /// How the plan's guidance tells the model to reach the person (llm-runner
    /// §9.28). Display data too: the runner stamps it on every reply it stores, so
    /// the apps show an old reply by the plan it was written under. Only head
    /// composition sets it, through [`head_reply_method`].
    pub reply_method: Option<cortexkit_role_llm_runner::reply_method::ReplyMethod>,
    /// What the runner tells the model once when a person's message got no answer through
    /// `say` (llm-runner §9.42). Only head composition sets it, through [`head_answer_check`].
    pub answer_check: Option<cortexkit_role_llm_runner::answer_check::AnswerCheck>,
}

impl PlanSpec {
    pub fn apply_session_notice_declarations(
        &mut self,
        modules: &[Value],
        now: i64,
        kind: SessionKind,
        repository_provider: &str,
    ) {
        if !self.runner_capabilities.declares_delivery_order {
            self.app_server_state.session_notices = Default::default();
            self.add_session_notice_senders(&BTreeSet::new());
            return;
        }
        let providers = self.app_server_state.session_notices.resolve(modules, now);
        self.add_session_notice_senders(&providers);
        // A late command completion may join a worker's next turn, but must not
        // start another run after the worker has reported its result.
        if kind != SessionKind::Head {
            for sender in &mut self.senders {
                if sender.module == repository_provider {
                    sender.idle_start = false;
                }
            }
        }
    }

    pub fn add_session_notice_senders(&mut self, providers: &BTreeSet<String>) {
        self.senders = tool_senders(
            self.runner_capabilities,
            &self.tool_items,
            None,
            providers,
            std::mem::take(&mut self.senders),
        );
    }

    pub(crate) fn apply_notice_templates<'a>(
        &mut self,
        catalogs: impl IntoIterator<Item = (&'a str, &'a [Template])>,
    ) {
        if self.runner_capabilities.declares_delivery_order {
            for (provider, templates) in catalogs {
                if let Some(sender) = self
                    .senders
                    .iter_mut()
                    .find(|sender| sender.module == provider)
                {
                    sender.templates = templates.to_vec();
                }
            }
        }
        self.keep_renderable_templates();
    }

    /// Omit datetime templates from this plan when the runner cannot render
    /// them, without removing them from the cache shared with other runners.
    pub fn keep_renderable_templates(&mut self) {
        if !self.runner_capabilities.declares_template_datetime {
            for sender in &mut self.senders {
                sender.templates.retain(|template| {
                    !template
                        .slots
                        .values()
                        .any(|slot| matches!(slot, Slot::Datetime { .. }))
                });
            }
        }
    }

    /// Tool and transform params belong with their preset. Without
    /// that variant they use the provider's empty discovery params. System text
    /// has a separate runner/provider compatibility gate.
    pub fn retain_provider_preset(&mut self, provider: &str, preset: Option<&str>) {
        self.retain_provider_presets(
            provider,
            &preset.map(str::to_owned).into_iter().collect::<Vec<_>>(),
        );
    }

    pub fn retain_provider_presets(&mut self, provider: &str, presets: &[String]) {
        if self.compaction_item.as_ref().is_some_and(|item| {
            item.provider == provider
                && item
                    .preset
                    .as_ref()
                    .is_none_or(|preset| !presets.contains(preset))
        }) {
            tracing::warn!(provider, "plan_compaction_omitted reason=unlisted_preset");
            self.compaction_item = None;
        }
        for item in self.tool_items.iter_mut().map(|tool| &mut tool.item).chain(
            self.step_transform_items
                .iter_mut()
                .map(|step| &mut step.item),
        ) {
            if item.provider == provider
                && item
                    .preset
                    .as_ref()
                    .is_none_or(|preset| !presets.contains(preset))
            {
                item.preset = None;
                item.params.clear();
            }
        }
    }

    pub fn apply_system_text_defaults(&mut self, modules: &[Value], preset_required: Option<&str>) {
        for item in &mut self.system_text_items {
            if self.runner_capabilities.declares_system_text_default
                && preset_required != Some(item.provider.as_str())
                && provides_system_text_default(modules, &item.provider)
            {
                item.preset = None;
            }
        }
    }
}

/// Whether `provider` serves its system text without a preset
/// (`system-text-default/v1` in its catalog entry's `provides`).
pub fn provides_system_text_default(modules: &[Value], provider: &str) -> bool {
    modules.iter().any(|module| {
        module["module_id"] == provider
            && module["ready"] != Value::Bool(false)
            && module["capabilities"]["provides"]
                .as_array()
                .is_some_and(|capabilities| {
                    capabilities.iter().any(|capability| {
                        capability == cortexkit_role_tool_provider::SYSTEM_TEXT_DEFAULT
                    })
                })
    })
}

/// Runner features that gate optional plan sections.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RunnerCapabilities {
    pub declares_system_text_default: bool,
    pub declares_user_commands: bool,
    pub declares_compaction: bool,
    pub step_hooks: StepHooks,
    pub declares_delivery_order: bool,
    pub declares_template_datetime: bool,
    pub declares_optional_tools: bool,
    pub declares_tool_upfront: bool,
    pub declares_tool_routes: bool,
    pub declares_app_readers: bool,
    pub declares_fork_answer: bool,
    pub declares_sender_succession: bool,
    pub declares_rich_ui_stamp: bool,
    pub declares_call_yield: bool,
    pub declares_notice_yield: bool,
    /// The runner accepts the display-only `turn_end_word` plan member and
    /// serves it on `session.plan_view` (llm-runner §9.27). A runner without
    /// the group refuses any plan carrying the member.
    pub declares_turn_end_word: bool,
    /// The runner accepts the display-only `reply_method` plan member and stamps it on
    /// each reply (llm-runner §9.28). A runner without the group refuses it.
    pub declares_reply_method: bool,
    /// The runner reminds the model once when a person's message got no answer through the
    /// tool that the plan names (llm-runner §9.42). A runner without the group refuses it.
    pub declares_answer_check: bool,
    /// The runner takes a grant to replace a person's message, and hooks that
    /// only read ([`super::module_hooks::PRE_USER_REPLACE`]).
    pub declares_pre_user_replace: bool,
    /// The runner gives a `post_tool` hook a result's structured data
    /// ([`super::module_hooks::HOOK_STRUCTURED`]).
    pub declares_hook_structured: bool,
}

impl RunnerCapabilities {
    pub(super) fn hook_groups(&self) -> super::module_hooks::wire::HookGroups {
        super::module_hooks::wire::HookGroups {
            pre_user_replace: self.declares_pre_user_replace,
            hook_structured: self.declares_hook_structured,
        }
    }
}

/// The step-transform hooks a runner runs for every session, from its
/// `role.describe.step_hooks` (llm-runner 0.7.35): `pre_user`, `pre_tool`,
/// `post_tool` and `post_assistant`. Absent or empty means none; an unknown
/// name grants nothing. A plan may subscribe a provider only to hooks the
/// runner lists.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StepHooks {
    pub pre_user: bool,
    pub pre_tool: bool,
    pub post_tool: bool,
    pub post_assistant: bool,
}

impl StepHooks {
    pub const ALL: Self = Self {
        pre_user: true,
        pre_tool: true,
        post_tool: true,
        post_assistant: true,
    };

    /// Read `step_hooks` from a runner's raw `role.describe` answer.
    pub fn from_describe(describe: &Value) -> Self {
        let mut hooks = Self::default();
        for hook in describe["step_hooks"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            match hook {
                "pre_user" => hooks.pre_user = true,
                "pre_tool" => hooks.pre_tool = true,
                "post_tool" => hooks.post_tool = true,
                "post_assistant" => hooks.post_assistant = true,
                _ => {}
            }
        }
        hooks
    }

    pub fn runs(&self, hook: &str) -> bool {
        match hook {
            "pre_user" => self.pre_user,
            "pre_tool" => self.pre_tool,
            "post_tool" => self.post_tool,
            "post_assistant" => self.post_assistant,
            _ => false,
        }
    }

    /// Whether the runner runs at least one hook and every hook these
    /// subscriptions name.
    pub fn covers(&self, subscriptions: &[Value]) -> bool {
        *self != Self::default()
            && subscriptions.iter().all(|subscription| {
                subscription["hook"]
                    .as_str()
                    .is_some_and(|hook| self.runs(hook))
            })
    }
}

/// llm-runner 0.7.14 CONTRACT.md:3782-3851 defines the group that preserves a
/// teaching answer's stamp on replies. Keep the string while core pins 0.7.1.
pub const RICH_UI_STAMP: &str = "rich_ui_stamp";

/// The single word a head's persona tells it to end a turn with once
/// everything already went out through the `say` tool. The plan names it so
/// the apps can hide that closing line.
pub const SAY_TURN_END_WORD: &str = "sent";

/// The `turn_end_word` a head plan carries: [`SAY_TURN_END_WORD`] when the
/// plan offers core's `say` tool and the runner declares the `turn_end_word`
/// group, otherwise none. A runner without the group refuses the whole plan
/// when the member is present, so it never gets one.
pub fn say_turn_end_word(spec: &PlanSpec) -> Option<String> {
    turn_end_word(&spec.runner_capabilities, offers_say(spec))
}

fn turn_end_word(able: &RunnerCapabilities, say: bool) -> Option<String> {
    (able.declares_turn_end_word && say).then(|| SAY_TURN_END_WORD.to_owned())
}

/// The `reply_method` a head plan carries on a runner that declares the group: `text` for a
/// head without core's `say`, whose closing text is its answer, and `say` for one that has it.
///
/// `say` needs [`head_answer_check`] beside it. Some models (GLM-5.3 among them) have the tool
/// and still answer with plain text, and the app reader takes every text of a reply stamped
/// `say` for a work note, so without the runner's reminder the person would see no answer. On a
/// runner that can't remind, such a head gets no stamp, and the last text of its turn shows.
pub fn head_reply_method(
    spec: &PlanSpec,
) -> Option<cortexkit_role_llm_runner::reply_method::ReplyMethod> {
    reply_method(
        &spec.runner_capabilities,
        offers_say(spec),
        spec.answer_check.is_some(),
    )
}

fn reply_method(
    able: &RunnerCapabilities,
    say: bool,
    has_check: bool,
) -> Option<cortexkit_role_llm_runner::reply_method::ReplyMethod> {
    use cortexkit_role_llm_runner::reply_method::ReplyMethod;
    if !able.declares_reply_method {
        None
    } else if !say {
        Some(ReplyMethod::Text)
    } else {
        has_check.then_some(ReplyMethod::Say)
    }
}

/// What the runner tells a head's model that ended a turn without answering the person.
const ANSWER_REMINDER: &str = "The user wrote to you in this turn and hasn't got an answer: only `say` reaches them, your other text doesn't. Send your answer with `say` now. If a question you filed already answers them, just end your turn.";

/// The `answer_check` a head plan carries: core's `say`, on a runner that can remind the model
/// and that stamps how each reply reached the person.
fn head_answer_check(
    able: &RunnerCapabilities,
    say: bool,
) -> Option<cortexkit_role_llm_runner::answer_check::AnswerCheck> {
    (able.declares_answer_check && able.declares_reply_method && able.declares_call_yield && say)
        .then(|| {
            cortexkit_role_llm_runner::answer_check::AnswerCheck::new(
                crate::say::tool::NAME,
                ANSWER_REMINDER,
            )
            .expect("the reminder is within the contract's limits")
        })
}

pub struct HeadReplyFields {
    say: bool,
    turn_end_word: Option<String>,
    reply_method: Option<cortexkit_role_llm_runner::reply_method::ReplyMethod>,
    answer_check: Option<cortexkit_role_llm_runner::answer_check::AnswerCheck>,
}

impl HeadReplyFields {
    fn derive(able: &RunnerCapabilities, say: bool) -> Self {
        let answer_check = head_answer_check(able, say);
        Self {
            say,
            turn_end_word: turn_end_word(able, say),
            reply_method: reply_method(able, say, answer_check.is_some()),
            answer_check,
        }
    }

    pub fn from_composition(plan: &Value, able: &RunnerCapabilities) -> Self {
        let say = plan["composition"]["providers"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|provider| {
                provider["provider"]
                    .as_str()
                    .is_some_and(prefrontal_core::is_self)
            })
            .flat_map(|provider| provider["tools"].as_array().into_iter().flatten())
            .any(|tool| tool["name"] == crate::say::tool::NAME);
        Self::derive(able, say)
    }

    /// Whether `plan` tells its head or the apps that answers come with a tool which `plan` itself
    /// doesn't offer.
    /// Members that are only missing or worded differently don't count: they come with the next
    /// ordinary refresh, while this answer leads to a refresh at once, which also applies every
    /// change that still waits and so rewrites the head's whole prompt cache.
    pub fn names_other_tool(&self, plan: &Value) -> bool {
        use cortexkit_role_llm_runner::{
            answer_check::PLAN_ANSWER_CHECK, reply_method::PLAN_REPLY_METHOD,
            turn_end_word::PLAN_TURN_END_WORD,
        };
        let method = plan[PLAN_REPLY_METHOD].as_str();
        if self.say {
            method == Some("text")
        } else {
            method == Some("say")
                || plan.get(PLAN_ANSWER_CHECK).is_some()
                || plan.get(PLAN_TURN_END_WORD).is_some()
        }
    }

    pub fn write_to(&self, plan: &mut Map<String, Value>) {
        for (key, value) in self.members() {
            if let Some(value) = value {
                plan.insert(key.into(), value);
            } else {
                plan.remove(key);
            }
        }
    }

    fn members(&self) -> [(&'static str, Option<Value>); 3] {
        reply_members(
            self.turn_end_word.as_deref(),
            self.reply_method,
            self.answer_check.as_ref(),
        )
    }
}

pub fn configure_head_reply_fields(spec: &mut PlanSpec) {
    let fields = HeadReplyFields::derive(&spec.runner_capabilities, offers_say(spec));
    spec.turn_end_word = fields.turn_end_word;
    spec.reply_method = fields.reply_method;
    spec.answer_check = fields.answer_check;
}

fn reply_members(
    word: Option<&str>,
    method: Option<cortexkit_role_llm_runner::reply_method::ReplyMethod>,
    check: Option<&cortexkit_role_llm_runner::answer_check::AnswerCheck>,
) -> [(&'static str, Option<Value>); 3] {
    use cortexkit_role_llm_runner::{
        answer_check::PLAN_ANSWER_CHECK, reply_method::PLAN_REPLY_METHOD,
        turn_end_word::PLAN_TURN_END_WORD,
    };
    [
        (PLAN_TURN_END_WORD, word.map(|v| json!(v))),
        (PLAN_REPLY_METHOD, method.map(|v| json!(v))),
        (PLAN_ANSWER_CHECK, check.map(|v| json!(v))),
    ]
}

fn offers_say(spec: &PlanSpec) -> bool {
    spec.tool_items.iter().any(|item| {
        prefrontal_core::is_self(&item.item.provider)
            && item
                .tools
                .iter()
                .any(|tool| tool.name == crate::say::tool::NAME)
    })
}

/// Why core refuses to build a plan. Each is a bug or a configuration core
/// must not send: Broca would refuse it at admission anyway.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlanError {
    /// A provider appears twice in one plan list.
    DuplicateProvider {
        list: &'static str,
        provider: String,
    },
    /// Two providers serve the same model-facing tool name.
    ToolNameCollision {
        name: String,
        providers: Vec<String>,
    },
    /// A tool only core may serve is served by another provider, or core
    /// serves the tool Broca reaches on Plexus directly.
    ForwardingRule { provider: String, tool: String },
    /// An item that may not be optional is marked optional.
    OptionalNotAllowed {
        list: &'static str,
        provider: String,
    },
    /// The plan includes hooks the runner did not declare.
    RunnerDoesNotDeclareHooks,
    /// The plan includes compaction the runner did not declare.
    RunnerDoesNotDeclareCompaction,
    /// A mode-3 plan member failed the runner's own contract check.
    Mode3Field(&'static str),
    /// The plan includes an optional tool provider an older runner would reject.
    RunnerDoesNotDeclareOptionalTools,
    /// The composition could not be canonicalized.
    Canonical(String),
}

impl PlanError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::DuplicateProvider { .. } => "plan_duplicate_provider",
            Self::ToolNameCollision { .. } => "plan_tool_name_collision",
            Self::ForwardingRule { .. } => "plan_forwarding_rule",
            Self::OptionalNotAllowed { .. } => "plan_optional_not_allowed",
            Self::RunnerDoesNotDeclareHooks => "plan_runner_hooks_not_declared",
            Self::RunnerDoesNotDeclareCompaction => "plan_runner_compaction_not_declared",
            Self::Mode3Field(_) => "plan_mode3_invalid",
            Self::RunnerDoesNotDeclareOptionalTools => "plan_runner_optional_tools_not_declared",
            Self::Canonical(_) => "plan_not_canonical",
        }
    }
}

impl std::fmt::Display for PlanError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DuplicateProvider { list, provider } => {
                write!(f, "{provider} appears twice in {list}")
            }
            Self::ToolNameCollision { name, providers } => write!(
                f,
                "tool {name} is served by more than one provider: {}",
                providers.join(", ")
            ),
            Self::ForwardingRule { provider, tool } => {
                if tool == DIRECT_WEB_SEARCH {
                    write!(
                        f,
                        "{provider} serves {tool}, which a Broca session reaches on Plexus directly"
                    )
                } else {
                    write!(
                        f,
                        "{provider} serves {tool}, which only {CORE_PROVIDER} may serve in a Broca session"
                    )
                }
            }
            Self::OptionalNotAllowed { list, provider } => {
                write!(f, "{provider}'s item in {list} may not be optional")
            }
            Self::RunnerDoesNotDeclareHooks => {
                write!(f, "runner did not declare hooks for step_transform_items")
            }
            Self::RunnerDoesNotDeclareCompaction => {
                write!(f, "runner did not declare compaction for compaction_item")
            }
            Self::Mode3Field(field) => write!(f, "invalid or unadvertised {field}"),
            Self::RunnerDoesNotDeclareOptionalTools => {
                write!(f, "runner did not declare {OPTIONAL_TOOLS_CAPABILITY}")
            }
            Self::Canonical(error) => write!(f, "the plan does not canonicalize: {error}"),
        }
    }
}

/// A built plan.
#[derive(Debug, Clone, PartialEq)]
pub struct FetchPlan {
    /// The plan writer rechecks this before commit. Runners never receive it.
    pub catalog_guard: Option<prefrontal_core_store::catalog_plan::Guard>,
    /// Captured with a head plan and kept outside its runner-facing bytes.
    pub head_route_projection: Option<prefrontal_core_store::runner_head_typed::RouteProjection>,
    /// The plan as it rides on `session.send` (`plan`).
    pub value: Value,
    /// SHA-256 of the composition's RFC 8785 bytes, lowercase hex.
    pub composition_digest: String,
    /// SHA-256 of the whole plan's RFC 8785 bytes: the plan's identity, as
    /// Broca compares it for `plan_drift`.
    pub identity: String,
    /// Every tool name in the session, sorted.
    pub tool_names: Vec<String>,
    pub provider_observations: super::provider::ProviderObservations,
    /// The listed providers that a new session's plan goes without because
    /// they were silent or refused. `None` for every other plan.
    pub left_out_providers:
        Option<BTreeMap<String, prefrontal_core_store::runner_head_typed::ProviderAbsence>>,
    /// See [`PlanSpec::retained_providers`].
    pub retained_providers: BTreeSet<String>,
    pub unavailable_system_text: BTreeSet<String>,
    /// A runner refusal confirmed by the provider's current declarations. Kept off the wire.
    pub system_text_preset_required: Option<String>,
    pub provider_fingerprints: super::provider::CatalogFingerprints,
    pub tool_definitions: prefrontal_core_store::runner_head_typed::ToolDefinitions,
    /// Persisted by the owner alongside the plan, never sent to the runner.
    pub app_server_state: super::app_server::State,
    pub module_hooks: super::module_hooks::PlanHooks,
    /// The current routes for providers that might be retained during a head refresh.
    pub tool_routes: BTreeMap<String, ToolRoutes>,
}

pub fn apply_tool_routes(plan: &mut Value, routes: &BTreeMap<String, ToolRoutes>) {
    for item in plan
        .get_mut("tool_items")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
        .filter_map(Value::as_object_mut)
    {
        if let Some(routes) = item
            .get("provider")
            .and_then(Value::as_str)
            .and_then(|provider| routes.get(provider))
        {
            item.insert("routes".into(), json!(routes));
        } else {
            item.remove("routes");
        }
    }
}

/// The canonical form of a capability list: sorted bytewise, no repeats.
fn canonical_strings(values: &[String]) -> Vec<String> {
    let set: BTreeSet<&String> = values.iter().collect();
    set.into_iter().cloned().collect()
}

fn check_unique(list: &'static str, providers: &[&str]) -> Result<(), PlanError> {
    let mut seen = BTreeSet::new();
    for provider in providers {
        if !seen.insert(*provider) {
            return Err(PlanError::DuplicateProvider {
                list,
                provider: (*provider).to_owned(),
            });
        }
    }
    Ok(())
}

/// Preserve the forwarding boundary for Broca worker, service and confined plans.
pub fn check_broca_forwarding(spec: &PlanSpec) -> Result<(), PlanError> {
    check_broca_tool_ownership(spec, prefrontal_core::is_self)
}

/// Broca runner heads reach browser and computer directly on Cerebellum.
/// An unavailable or deselected tool may be absent from the composition.
pub fn check_broca_head_forwarding(spec: &PlanSpec) -> Result<(), PlanError> {
    check_broca_tool_ownership(spec, |provider| {
        provider == crate::runner_head_tools::CEREBELLUM_HEAD_PROVIDER
    })
}

fn check_broca_tool_ownership(
    spec: &PlanSpec,
    owns_browser_and_computer: impl Fn(&str) -> bool,
) -> Result<(), PlanError> {
    for item in &spec.tool_items {
        for tool in &item.tools {
            let provider = &item.item.provider;
            let violates = (tool.name == DIRECT_WEB_SEARCH && prefrontal_core::is_self(provider))
                || (CORE_ONLY_TOOLS.contains(&tool.name.as_str())
                    && !owns_browser_and_computer(provider));
            if violates {
                return Err(PlanError::ForwardingRule {
                    provider: item.item.provider.clone(),
                    tool: tool.name.clone(),
                });
            }
        }
    }
    Ok(())
}

/// The composition: every provider in any plan list, sorted by module id,
/// each with its tools sorted by name and each tool's tags sorted, plus the
/// compaction provider when set and the plan's step-transform list. The step
/// list is always present, `[]` when empty: core never omits it.
pub fn composition(spec: &PlanSpec) -> Value {
    let mut providers: BTreeMap<String, Vec<ComposedTool>> = BTreeMap::new();
    for item in &spec.tool_items {
        let mut tools = item.tools.clone();
        tools.sort_by(|left, right| left.name.cmp(&right.name));
        providers.insert(item.item.provider.clone(), tools);
    }
    let others = spec
        .system_text_items
        .iter()
        .chain(spec.compaction_item.iter())
        .chain(spec.step_transform_items.iter().map(|step| &step.item));
    for item in others {
        providers.entry(item.provider.clone()).or_default();
    }
    let providers: Vec<Value> = providers
        .into_iter()
        .map(|(provider, tools)| {
            let mut value = json!({
                "provider": provider,
                "tools": tools
                    .iter()
                    .map(|tool| json!({
                        "name": tool.name,
                        "capabilities": canonical_strings(&tool.capabilities),
                    }))
                    .collect::<Vec<_>>(),
            });
            if let Some(names) = spec
                .tool_upfront
                .get(&provider)
                .filter(|names| !names.is_empty())
            {
                value["upfront"] = json!(names);
            }
            value
        })
        .collect();
    let mut value = json!({
        "providers": providers,
        "step_transform_items": spec
            .step_transform_items
            .iter()
            .map(StepItem::to_value)
            .collect::<Vec<_>>(),
    });
    if let Some(item) = &spec.compaction_item {
        value["compaction"] = json!({"provider": item.provider});
    }
    value
}

/// SHA-256 of `value`'s RFC 8785 bytes.
pub fn jcs_digest(value: &Value) -> Result<String, PlanError> {
    prefrontal_core::rfc8785::canonical_digest(value)
        .map_err(|error| PlanError::Canonical(error.to_string()))
}

/// Validate plan lists and runner-gated sections before sending. The Broca
/// forwarding rule is checked separately ([`check_broca_forwarding`]), because
/// vectors also pin a plan that breaks it on purpose.
pub fn build_plan(spec: &PlanSpec) -> Result<FetchPlan, PlanError> {
    if spec.compaction_item.is_some() && !spec.runner_capabilities.declares_compaction {
        return Err(PlanError::RunnerDoesNotDeclareCompaction);
    }
    if let Some(item) = spec.compaction_item.as_ref().filter(|item| item.optional) {
        return Err(PlanError::OptionalNotAllowed {
            list: "compaction_item",
            provider: item.provider.clone(),
        });
    }
    if !spec.runner_capabilities.declares_optional_tools
        && spec.tool_items.iter().any(|tool| tool.item.optional)
    {
        return Err(PlanError::RunnerDoesNotDeclareOptionalTools);
    }
    if spec.step_transform_items.iter().any(|step| {
        !spec
            .runner_capabilities
            .step_hooks
            .covers(&step.subscriptions)
    }) {
        return Err(PlanError::RunnerDoesNotDeclareHooks);
    }

    let tool_providers: Vec<&str> = spec
        .tool_items
        .iter()
        .map(|item| item.item.provider.as_str())
        .collect();
    check_unique("tool_items", &tool_providers)?;
    let text_providers: Vec<&str> = spec
        .system_text_items
        .iter()
        .map(|item| item.provider.as_str())
        .collect();
    check_unique("system_text_items", &text_providers)?;
    let step_providers: Vec<&str> = spec
        .step_transform_items
        .iter()
        .map(|step| step.item.provider.as_str())
        .collect();
    check_unique("step_transform_items", &step_providers)?;
    if let Some(step) = spec
        .step_transform_items
        .iter()
        .find(|step| step.item.optional)
    {
        return Err(PlanError::OptionalNotAllowed {
            list: "step_transform_items",
            provider: step.item.provider.clone(),
        });
    }
    // A head's persona item is never optional: a runner drops an optional item
    // it can't fetch, and a head must never start without its persona text.
    if let Some(item) = spec.system_text_items.iter().find(|item| {
        item.optional
            && prefrontal_core::is_self(&item.provider)
            && item.preset.as_deref() == Some(crate::forwarding_provider::PRESET_HEAD)
    }) {
        return Err(PlanError::OptionalNotAllowed {
            list: "system_text_items",
            provider: item.provider.clone(),
        });
    }

    let mut owners: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    for item in &spec.tool_items {
        for tool in &item.tools {
            owners
                .entry(tool.name.as_str())
                .or_default()
                .push(item.item.provider.clone());
        }
    }
    if let Some((name, providers)) = owners.iter().find(|(_, providers)| providers.len() > 1) {
        return Err(PlanError::ToolNameCollision {
            name: (*name).to_owned(),
            providers: providers.clone(),
        });
    }

    let composition = composition(spec);
    let composition_digest = jcs_digest(&composition)?;
    let mut value = json!({
        "tool_items": spec.tool_items.iter().map(|item| {
            let mut value = item.item.to_value();
            if let Some(names) = spec.tool_upfront.get(&item.item.provider).filter(|names| !names.is_empty()) {
                value["upfront"] = json!(names);
            }
            value
        }).collect::<Vec<_>>(),
        "system_text_items": spec.system_text_items.iter().map(PlanItem::to_value).collect::<Vec<_>>(),
    });
    let tool_routes = if spec.runner_capabilities.declares_tool_routes {
        spec.tool_routes.clone()
    } else {
        BTreeMap::new()
    };
    if !tool_routes.is_empty() {
        apply_tool_routes(&mut value, &tool_routes);
    }
    if spec.non_person && spec.runner_capabilities.declares_user_commands {
        value["interactive"] = json!(false);
    }
    if let Some(item) = &spec.compaction_item {
        value["compaction_item"] = item.to_value();
    }
    if !spec.senders.is_empty() {
        value["senders"] = json!(spec.senders);
    }
    let closed = spec.closed_to_readers && spec.runner_capabilities.declares_app_readers;
    if closed || !spec.readers.is_empty() {
        value["readers"] = json!(spec.readers);
    }
    for (key, member) in reply_members(
        spec.turn_end_word.as_deref(),
        spec.reply_method,
        spec.answer_check.as_ref(),
    ) {
        if let Some(member) = member {
            value[key] = member;
        }
    }
    if !spec.fork_callers.is_empty() {
        if !spec.runner_capabilities.declares_fork_answer {
            return Err(PlanError::Mode3Field("plan.fork_callers"));
        }
        value["fork_callers"] = json!(spec.fork_callers);
    }
    for (index, (item, wire_item)) in spec
        .tool_items
        .iter()
        .zip(value["tool_items"].as_array().unwrap())
        .enumerate()
    {
        cortexkit_role_llm_runner::upfront::check_item(
            wire_item,
            index,
            spec.runner_capabilities.declares_tool_upfront,
        )
        .map_err(|_| PlanError::Mode3Field("upfront"))?;
        if let Some(names) = spec.tool_upfront.get(&item.item.provider) {
            cortexkit_role_llm_runner::upfront::resolve(
                &item.item.provider,
                names,
                item.tools.iter().map(|tool| tool.name.as_str()),
            )
            .map_err(|_| PlanError::Mode3Field("upfront"))?;
        }
    }
    let mut declared = Vec::new();
    if spec.runner_capabilities.declares_delivery_order {
        declared.push(cortexkit_role_llm_runner::capabilities::DELIVERY_ORDER);
    }
    if spec.runner_capabilities.declares_template_datetime {
        declared.push(cortexkit_role_llm_runner::capabilities::TEMPLATE_DATETIME);
    }
    if spec.runner_capabilities.declares_app_readers {
        declared.push(cortexkit_role_llm_runner::capabilities::APP_READERS);
    }
    if spec.runner_capabilities.declares_fork_answer {
        declared.push(cortexkit_role_llm_runner::capabilities::FORK_ANSWER);
    }
    if spec.runner_capabilities.declares_sender_succession {
        declared.push(cortexkit_role_llm_runner::capabilities::SENDER_SUCCESSION);
    }
    if spec.runner_capabilities.declares_call_yield {
        declared.push(cortexkit_role_llm_runner::capabilities::CALL_YIELD);
    }
    if spec.runner_capabilities.declares_notice_yield {
        declared.push(cortexkit_role_llm_runner::capabilities::NOTICE_YIELD);
    }
    if spec.runner_capabilities.declares_turn_end_word {
        declared.push(cortexkit_role_llm_runner::capabilities::TURN_END_WORD);
    }
    if spec.runner_capabilities.declares_reply_method {
        declared.push(cortexkit_role_llm_runner::capabilities::REPLY_METHOD);
    }
    if spec.runner_capabilities.declares_answer_check {
        declared.push(cortexkit_role_llm_runner::capabilities::ANSWER_CHECK);
    }
    let object = value.as_object().expect("plan object");
    cortexkit_role_llm_runner::call_yield::check_plan_for_owner(
        object,
        &declared,
        Some(CORE_PROVIDER),
    )
    .map_err(|field| {
        PlanError::Mode3Field(if field.ends_with(".yields") {
            "senders.yields"
        } else {
            "senders.person"
        })
    })?;
    cortexkit_role_llm_runner::compaction::check_plan(object).map_err(PlanError::Mode3Field)?;
    // The contract checks `succeeds` before the ordinary sender checks.
    cortexkit_role_llm_runner::sender_succession::check_plan(object, &declared)
        .map_err(|_| PlanError::Mode3Field("senders.succeeds"))?;
    cortexkit_role_llm_runner::app_readers::check_plan(object, &declared)
        .map_err(PlanError::Mode3Field)?;
    cortexkit_role_llm_runner::fork_answer::check_plan(object, &declared)
        .map_err(PlanError::Mode3Field)?;
    cortexkit_role_llm_runner::delivery_order::check_plan(object, &declared)
        .map_err(PlanError::Mode3Field)?;
    cortexkit_role_llm_runner::turn_end_word::check_plan(object, &declared)
        .map_err(PlanError::Mode3Field)?;
    cortexkit_role_llm_runner::reply_method::check_plan(object, &declared)
        .map_err(PlanError::Mode3Field)?;
    cortexkit_role_llm_runner::answer_check::check_plan(object, &declared)
        .map_err(PlanError::Mode3Field)?;
    value["step_transform_items"] = Value::Array(
        spec.step_transform_items
            .iter()
            .map(StepItem::to_value)
            .collect(),
    );
    let owner = spec
        .compaction_item
        .as_ref()
        .map(|item| item.provider.as_str());
    let providers = spec
        .step_transform_items
        .iter()
        .map(|item| item.item.provider.as_str())
        .collect::<Vec<_>>();
    if !cortexkit_role_step_transform_provider::subscription::reduction_owner_first(
        &providers, owner,
    ) {
        return Err(PlanError::Mode3Field("plan.step_transform_items"));
    }
    for item in &spec.step_transform_items {
        for subscription in &item.subscriptions {
            let module = &item.item.provider;
            let granted = spec.module_hooks.grants_pre_user(module);
            if !super::module_hooks::wire::may_be_planned(subscription, module, owner, granted) {
                return Err(PlanError::Mode3Field("plan.step_transform_items"));
            }
        }
    }
    value["composition"] = composition;
    value["composition_digest"] = json!(composition_digest);
    spec.module_hooks.write_grants(&mut value);
    let identity = jcs_digest(&value)?;
    Ok(FetchPlan {
        catalog_guard: None,
        head_route_projection: None,
        value,
        composition_digest,
        identity,
        tool_names: owners.keys().map(|name| (*name).to_owned()).collect(),
        provider_observations: spec.provider_observations.clone(),
        left_out_providers: None,
        retained_providers: spec.retained_providers.clone(),
        unavailable_system_text: spec.unavailable_system_text.clone(),
        system_text_preset_required: None,
        provider_fingerprints: spec.provider_fingerprints.clone(),
        tool_definitions: spec.tool_definitions.clone(),
        app_server_state: spec.app_server_state.clone(),
        module_hooks: spec.module_hooks.clone(),
        tool_routes,
    })
}

/// The identity of a plan as received: SHA-256 of its RFC 8785 bytes.
pub fn plan_identity(plan: &Value) -> Result<String, PlanError> {
    jcs_digest(plan)
}

/// What kind of session a plan is for. Managed read-only workers keep core's
/// worker helpers while selecting the repository provider's reader preset.
/// Compaction is a separate plan fact, never a preset choice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionKind {
    Head,
    /// Masons and spec slices.
    Worker,
    /// Managed explore/gather workers can ask their parent and research, but cannot write repositories.
    ReadOnlyWorker,
    /// Sidekick readers, planners and one-shots.
    Reader,
}

impl SessionKind {
    pub fn role_preset(self) -> &'static str {
        match self {
            Self::Head => "head",
            Self::Worker | Self::ReadOnlyWorker => "worker",
            Self::Reader => "reader",
        }
    }

    pub fn aft_preset(self) -> &'static str {
        if self == Self::ReadOnlyWorker {
            "reader"
        } else {
            self.role_preset()
        }
    }

    pub fn context_provider_preset(self) -> &'static str {
        self.role_preset()
    }

    /// The shared-vocabulary params core asks AFT for.
    pub fn aft_params(self) -> Value {
        match self {
            Self::Head => json!({"behavior": "interactive", "scope": "all", "tool_descs": "full"}),
            Self::Worker => json!({"behavior": "autonomous", "scope": "all", "tool_descs": "full"}),
            Self::Reader | Self::ReadOnlyWorker => {
                json!({"behavior": "autonomous", "scope": "read", "tool_descs": "concise"})
            }
        }
    }

    /// Core's own tool item for a Broca session. Heads relay browser and desktop
    /// tools, with `web_search` excluded; workers get only core's worker helpers.
    pub fn core_tool_item(self) -> PlanItem {
        PlanItem::new(
            CORE_PROVIDER,
            self.role_preset(),
            json!({"exclude": [DIRECT_WEB_SEARCH]}),
        )
    }
}

/// The model a head's persona item names: the model every send of the
/// episode carries (`params.model {provider, id, variant?}`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanModel {
    pub provider: String,
    pub id: String,
    pub variant: Option<String>,
}

impl PlanModel {
    pub fn to_value(&self) -> Value {
        let mut value = json!({"provider": self.provider, "id": self.id});
        if let Some(variant) = &self.variant {
            value["variant"] = json!(variant);
        }
        value
    }

    /// The model as `session.send` carries it: `{provider, model, variant?}`.
    pub fn send_value(&self) -> Value {
        let mut value = json!({"provider": self.provider, "model": self.id});
        if let Some(variant) = &self.variant {
            value["variant"] = json!(variant);
        }
        value
    }
}

/// Core's system-text item for a head: the persona for `model`.
pub fn head_persona_item(model: &PlanModel) -> PlanItem {
    PlanItem::new(CORE_PROVIDER, "head", json!({"model": model.to_value()}))
}

/// Core's system-text item for a worker: `role`'s text. It names no model.
pub fn worker_role_item(role: &str) -> PlanItem {
    PlanItem::new(CORE_PROVIDER, "worker", json!({"role": role}))
}

/// The selected context provider's identity travels with its preflighted tools.
#[derive(Debug, Clone, PartialEq)]
pub struct ContextProviderManifest {
    pub module: String,
    pub tools: Vec<ComposedTool>,
}

/// The manifests one plan is composed from, by provider.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Manifests {
    pub core: Vec<ComposedTool>,
    pub aft: Option<Vec<ComposedTool>>,
    /// Absent when no context provider is selected: a module never requires
    /// another, so the session runs without it.
    pub context_provider: Option<ContextProviderManifest>,
    /// Whether the context provider's tools were preflighted with `compacting: true`.
    pub context_provider_compacting: bool,
}

/// Omit the flag for plain sessions so older providers receive unchanged params.
pub fn context_provider_params(compacting: bool) -> Value {
    if compacting {
        json!({"compacting": true})
    } else {
        json!({})
    }
}

/// Compose provider items for a [`SessionKind`], with core's system text first.
/// Heads include the context provider's tools and guidance; workers include them only
/// after an opted-in compacting preflight, as do runner-hosted heads (see
/// `compose_session_with_worker_params`): every other head keeps the plain
/// preflight until the long-history benchmark passes. Readers never grant it
/// access.
pub fn session_spec(
    kind: SessionKind,
    mut core_text: PlanItem,
    manifests: &Manifests,
    runner_capabilities: RunnerCapabilities,
) -> PlanSpec {
    core_text.preset = Some(kind.role_preset().to_owned());
    let mut spec = PlanSpec::default();
    spec.non_person = kind != SessionKind::Head;
    spec.runner_capabilities = runner_capabilities;
    let mut texts = vec![core_text];
    if let Some(tools) = &manifests.aft {
        let preset = kind.aft_preset();
        spec.tool_items.push(ToolItem {
            item: PlanItem::new(AFT_PROVIDER, preset, kind.aft_params()),
            tools: tools.clone(),
        });
        texts.push(PlanItem::new(AFT_PROVIDER, preset, json!({})));
    }
    if kind == SessionKind::Head
        || (kind == SessionKind::Worker && manifests.context_provider_compacting)
    {
        if let Some(provider) = &manifests.context_provider {
            let preset = kind.context_provider_preset();
            // A runner-hosted head opts into compaction the way an opted-in
            // mason worker does. Only the runner-head prepare and adopt paths
            // set the flag for a head, so every other head keeps plain context tools.
            let compacting = (kind == SessionKind::Worker || kind == SessionKind::Head)
                && manifests.context_provider_compacting;
            let params = context_provider_params(compacting);
            spec.tool_items.push(ToolItem {
                item: PlanItem::new(&provider.module, preset, params.clone()),
                tools: provider.tools.clone(),
            });
            texts.push(PlanItem::new(&provider.module, preset, params));
            if compacting {
                // Masons are ephemeral, so the worker engine does not write summaries.
                // A runner-hosted head's compaction summary rides the head preset.
                spec.compaction_item = Some(PlanItem::new(
                    &provider.module,
                    kind.context_provider_preset(),
                    json!({}),
                ));
            }
        }
    }
    spec.tool_items.push(ToolItem {
        item: kind.core_tool_item(),
        tools: manifests.core.clone(),
    });
    spec.system_text_items = texts;
    // Prefrontal owns the head's session, so its own notices may cut a running tool
    // short (`yields`). Any other sender needs its own `yields` grant to do that.
    let senders = if kind == SessionKind::Head
        && runner_capabilities.declares_call_yield
        && runner_capabilities.declares_notice_yield
    {
        vec![
            cortexkit_role_llm_runner::delivery_order::PlanSender::new(CORE_PROVIDER).with_yields(),
        ]
    } else {
        Vec::new()
    };
    spec.senders = tool_senders(
        runner_capabilities,
        &spec.tool_items,
        manifests
            .context_provider
            .as_ref()
            .map(|provider| provider.module.as_str()),
        &BTreeSet::new(),
        senders,
    );
    spec
}

/// Thalamus formerly hosted the apps' reader and sent under this identity. Keep
/// it only as the app server's predecessor: llm-runner 0.8.12
/// CONTRACT.md:3855-3877 preserves historical keyed retries and send-status
/// lookup even after the predecessor is removed from the sender list.
pub const RETIRED_APP_SENDER: &str = "thalamus-harness";

fn tool_senders(
    capabilities: RunnerCapabilities,
    tool_items: &[ToolItem],
    context_provider: Option<&str>,
    session_notice_providers: &BTreeSet<String>,
    mut senders: Vec<cortexkit_role_llm_runner::delivery_order::PlanSender>,
) -> Vec<cortexkit_role_llm_runner::delivery_order::PlanSender> {
    if !capabilities.declares_delivery_order {
        return Vec::new();
    }
    if let Some(provider) = context_provider {
        if tool_items.iter().any(|item| item.item.provider == provider) {
            senders.push(cortexkit_role_llm_runner::delivery_order::PlanSender::new(
                provider,
            ));
        }
    }
    add_notice_senders(
        &mut senders,
        tool_items.iter().map(|item| item.item.provider.as_str()),
        session_notice_providers,
    );
    senders
}

pub fn add_notice_senders<'a>(
    senders: &mut Vec<cortexkit_role_llm_runner::delivery_order::PlanSender>,
    tool_providers: impl Iterator<Item = &'a str>,
    session_notice_providers: &BTreeSet<String>,
) {
    for provider in tool_providers {
        if !session_notice_providers.contains(provider) {
            continue;
        }
        if let Some(sender) = senders.iter_mut().find(|sender| sender.module == provider) {
            *sender = sender.clone().with_idle_start();
        } else {
            senders.push(
                cortexkit_role_llm_runner::delivery_order::PlanSender::new(provider)
                    .with_idle_start(),
            );
        }
    }
}

#[cfg(test)]
mod turn_end_word_tests {
    use super::*;

    /// A head spec whose core item serves `tools`, on a runner that does or
    /// doesn't declare the `turn_end_word` group.
    fn head_spec(tools: &[&str], declares: bool) -> PlanSpec {
        let mut spec = PlanSpec::default();
        spec.runner_capabilities.declares_turn_end_word = declares;
        spec.tool_items.push(ToolItem {
            item: PlanItem::new(CORE_PROVIDER, "head", json!({})),
            tools: tools
                .iter()
                .map(|name| ComposedTool::new(*name, &[]))
                .collect(),
        });
        spec.system_text_items
            .push(PlanItem::new(CORE_PROVIDER, "head", json!({})));
        spec
    }

    fn composed(mut spec: PlanSpec) -> Value {
        spec.turn_end_word = say_turn_end_word(&spec);
        build_plan(&spec).unwrap().value
    }

    #[test]
    fn head_with_say_on_a_declaring_runner_names_sent_as_its_turn_end_word() {
        let plan = composed(head_spec(&["ask", "say"], true));
        assert_eq!(plan["turn_end_word"], json!("sent"));
        assert_eq!(SAY_TURN_END_WORD, "sent");
        // The runner's own admission accepts the member from a declaring runner.
        cortexkit_role_llm_runner::turn_end_word::check_plan(
            plan.as_object().unwrap(),
            &[cortexkit_role_llm_runner::capabilities::TURN_END_WORD],
        )
        .unwrap();
    }

    #[test]
    fn head_without_say_gets_no_turn_end_word() {
        let spec = head_spec(&["ask", "notify"], true);
        assert_eq!(say_turn_end_word(&spec), None);
        assert!(composed(spec).get("turn_end_word").is_none());
        // A `say` served by another provider is not core's reply tool.
        let mut other = head_spec(&["ask"], true);
        other.tool_items.push(ToolItem {
            item: PlanItem::new("other-provider", "head", json!({})),
            tools: vec![ComposedTool::new("say", &[])],
        });
        assert_eq!(say_turn_end_word(&other), None);
    }

    #[test]
    fn runner_without_the_turn_end_word_group_never_gets_the_member() {
        let spec = head_spec(&["ask", "say"], false);
        assert_eq!(say_turn_end_word(&spec), None);
        assert!(composed(spec.clone()).get("turn_end_word").is_none());
        // Such a runner refuses the whole plan, so the builder refuses it first.
        let mut forced = spec;
        forced.turn_end_word = Some(SAY_TURN_END_WORD.into());
        assert_eq!(
            build_plan(&forced).unwrap_err(),
            PlanError::Mode3Field("plan.turn_end_word")
        );
    }

    #[test]
    fn only_a_head_without_say_names_how_the_person_is_answered() {
        let mut spec = head_spec(&["ask"], true);
        assert_eq!(head_reply_method(&spec), None);
        spec.runner_capabilities.declares_reply_method = true;
        spec.reply_method = head_reply_method(&spec);
        let plan = build_plan(&spec).unwrap();
        assert_eq!(plan.value["reply_method"], json!("text"));
        let without = PlanSpec {
            reply_method: None,
            ..spec.clone()
        };
        let without = build_plan(&without).unwrap();
        assert_eq!(plan.composition_digest, without.composition_digest);
        // A runner without the group refuses the whole plan.
        spec.runner_capabilities.declares_reply_method = false;
        assert_eq!(
            build_plan(&spec).unwrap_err(),
            PlanError::Mode3Field("plan.reply_method")
        );
    }

    #[test]
    fn a_head_with_say_names_it_only_where_the_runner_reminds_a_silent_model() {
        let mut spec = head_spec(&["ask", "say"], true);
        spec.runner_capabilities.declares_reply_method = true;
        spec.runner_capabilities.declares_call_yield = true;
        let compose = |spec: &mut PlanSpec| {
            configure_head_reply_fields(spec);
            build_plan(spec).unwrap()
        };
        // A model that answers with plain text although it has `say` would look silent.
        let silent = compose(&mut spec);
        assert!(silent.value.get("reply_method").is_none());
        assert!(silent.value.get("answer_check").is_none());

        spec.runner_capabilities.declares_answer_check = true;
        let reminded = compose(&mut spec);
        assert_eq!(reminded.value["reply_method"], json!("say"));
        assert_eq!(
            reminded.value["answer_check"],
            json!({"tool": "say", "text": ANSWER_REMINDER})
        );
        // Neither member is part of what the model sees at first.
        assert_eq!(reminded.composition_digest, silent.composition_digest);

        let mut without_say = head_spec(&["ask"], true);
        without_say.runner_capabilities = spec.runner_capabilities.clone();
        let text = compose(&mut without_say);
        assert_eq!(text.value["reply_method"], json!("text"));
        assert!(text.value.get("answer_check").is_none());
    }

    #[test]
    fn turn_end_word_changes_only_the_display_member_of_the_plan() {
        let with_word = build_plan(&{
            let mut spec = head_spec(&["ask", "say"], true);
            spec.turn_end_word = say_turn_end_word(&spec);
            spec
        })
        .unwrap();
        let without_word = build_plan(&head_spec(&["ask", "say"], true)).unwrap();
        let mut stripped = with_word.value.clone();
        assert_eq!(
            stripped.as_object_mut().unwrap().remove("turn_end_word"),
            Some(json!("sent"))
        );
        assert_eq!(stripped, without_word.value);
        assert_eq!(
            with_word.composition_digest,
            without_word.composition_digest
        );
        assert_eq!(with_word.tool_names, without_word.tool_names);
        // The member still changes the plan's identity, as every member does.
        assert_ne!(with_word.identity, without_word.identity);
    }
}
