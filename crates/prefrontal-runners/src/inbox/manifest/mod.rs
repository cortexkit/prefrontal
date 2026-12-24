//! The manifest of everything that posts to the agent inbox.
//!
//! Every notice that can start or steer a turn goes through the inbox instead of
//! an injection path of its own. This manifest has one row per producer family.
//! The families are sorted into groups `a`–`f` by what they announce. A row names
//! its group, or why the path stays outside the inbox (`excluded`), the call
//! sites of the old path that must stay gone, the stored rows of the old path
//! that a start adopts, and the policy columns of the items the family inserts.
//!
//! The rule: every path that can start or steer a turn has a row here. The gate
//! test (`tests/it/inbox_gate.rs`) finds those paths in the current source and
//! compares them with the rows. Each row's `carries` column says which notices
//! the family delivers.
//!
//! The gate test keeps every row's status honest:
//! - a `Moved` row whose legacy call site still exists fails, naming the site;
//! - a listed native inbox call site must exist on a `Moved` row;
//! - a `Pending` or `Excluded` row whose call site no longer exists fails, so a
//!   renamed or deleted site cannot leave the manifest stale;
//! - an enumerated call site that no row lists fails;
//! - a row in groups `a`–`f` without a group fails.
//!
//! Every family has moved, so [`CAMPAIGN_COMPLETE_CHECK`] is on and any row
//! still `Pending` fails.

mod a;
mod b;
mod c;
mod d;
mod e;
mod f;
pub mod runner_delivery;

pub use cortexkit_role_agent_inbox::post::Attention;

/// The group a row belongs to, or why the path stays out of the inbox.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Group {
    /// Worker completion and failure, consult completion, sidekick answers and losses.
    A,
    /// Ask wakes, parent-question reminders, user answers and clarifications.
    B,
    /// Peer messages.
    C,
    /// Room posts, mentions and folds.
    D,
    /// Flow digests, flow owner notices, flow-template expiry, external events and
    /// late results, schedules.
    E,
    /// Idleness check-ins, stall watchdog, revival, launch, retry and refusal
    /// notices, interrupted Broca worker notices.
    F,
    /// Not a producer family that moves: the inbox's own delivery path, a reader
    /// of an effect type, a transport, or a path that stays as it is. The
    /// text is the reason.
    Excluded(&'static str),
}

impl Group {
    /// The intent's spelling: a letter, or `excluded(<reason>)`.
    pub fn label(self) -> String {
        match self {
            Self::A => "a".into(),
            Self::B => "b".into(),
            Self::C => "c".into(),
            Self::D => "d".into(),
            Self::E => "e".into(),
            Self::F => "f".into(),
            Self::Excluded(reason) => format!("excluded({reason})"),
        }
    }
}

/// Whether a row's legacy call sites are still expected in the code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    /// The family still uses its legacy path; its call sites must all exist.
    Pending,
    /// The family delivers through the inbox; none of its legacy sites may exist.
    Moved,
    /// The path stays outside the inbox for good; its call sites must all exist.
    Excluded,
}

/// One legacy or native inbox call site, keyed the way the gate test enumerates it: the
/// repository-relative file, the enclosing function (`Type::method` for a
/// method, the item name for a `const` or `static`, `<module>` for top-level
/// TypeScript), and the token found there.
///
/// Tokens are spelled as the gate enumerates them: an effect-type literal with
/// its quotes (`"prompt_session"`, or the SQL form `'prompt_session'`), an
/// identifier (`OP_SESSION_SEND`, `send_frozen`, ...), or
/// `enqueue_wake_fire(WakeSourceKind::<Variant>)`. A call to
/// `enqueue_wake_fire` whose kind is not a literal `WakeSourceKind` path is
/// spelled `enqueue_wake_fire(?)`, and fails the gate until a row names its
/// function with that token.
/// A native Group F producer listed for verification uses `family_f::post("<family>")`.
///
/// Only the gate test reads sites, so release builds leave them out: they
/// exist with `cfg(test)` or the `test-support` feature, which the crate's
/// own integration tests enable.
#[cfg(any(test, feature = "test-support"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Site {
    pub file: &'static str,
    pub function: &'static str,
    pub token: &'static str,
}

#[cfg(any(test, feature = "test-support"))]
pub const fn site(file: &'static str, function: &'static str, token: &'static str) -> Site {
    Site {
        file,
        function,
        token,
    }
}

/// Who an item targets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    HeadOrWorker,
    /// A head agent.
    Head,
    /// A worker task.
    Worker,
    /// Not applicable: an excluded row inserts no item.
    None,
}

/// A residence an item is delivered on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Residence {
    Broca,
    OpenCode,
    Pi,
}

/// Head residences reached through the existing host-effect path.
pub const HEADS: &[Residence] = &[Residence::OpenCode, Residence::Pi];
/// Worker residence: every live worker runs on Broca.
pub const WORKERS: &[Residence] = &[Residence::Broca];

/// The family's do-not-disturb rule. The user's own input passes DND (input
/// whose attested principal is the user, and answers or clarifications to an
/// ask the target owns), as do a worker's blocking question and news about work
/// the head delegated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dnd {
    /// Held while effective DND is active for the head target.
    Held,
    /// Passes: input whose attested principal is the user (phone or CLI ops).
    ExemptUserInput,
    /// Passes: an answer or clarification to an ask the target owns.
    ExemptAnswerToOwnAsk,
    /// Passes: a question that blocks a worker until the head answers it
    /// (`prefrontal_core_store::inbox::DND_PASSING_FAMILIES`).
    ExemptBlockingQuestion,
    /// Passes: results and lifecycle notices for work the head delegated. DND
    /// protects the head's focus without holding the work it is waiting for.
    ExemptDelegatedWork,
    /// Not applicable: worker targets are never held by DND, and excluded rows
    /// insert no item.
    NotApplicable,
}

/// One kind of durable legacy row the family's move adopts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LegacySource {
    /// The table and discriminator, for example `wake_fire(source_kind=Flow)`.
    pub source: &'static str,
    /// The key that groups linked rows into one logical unit, which becomes
    /// exactly one item keyed by the unit's canonical source id.
    pub unit_key: &'static str,
    /// The linked rows adoption supersedes in the same transaction.
    pub supersedes: &'static str,
    /// The linked rows adoption keeps.
    pub keeps: &'static str,
    /// Where the item's content comes from.
    pub content: &'static str,
    /// The signal that a unit is already in someone's custody, which maps it to
    /// `unconfirmed` rather than `pending`.
    pub custody: &'static str,
}

/// For peer messages: readiness and template rendition per urgency.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerRendition {
    pub urgency: &'static str,
    /// The policy-readiness rule for this urgency.
    pub readiness: &'static str,
    /// The catalog template; a steer renders it `Busy`, an idle start or a
    /// release renders it `Idle`.
    pub template: &'static str,
}

/// One producer family.
#[derive(Clone, Copy, Debug)]
pub struct FamilyRow {
    /// The family name items carry (the inbox list action's `family` filter).
    pub family: &'static str,
    /// The group whose slice moves the family, or `Excluded(reason)`. Only
    /// `None` in a malformed row, which the gate rejects.
    pub group: Option<Group>,
    pub status: Status,
    /// The producer functions that will insert the family's items.
    pub producers: &'static [&'static str],
    /// Legacy injection call sites the move deletes (or, for an excluded row,
    /// the sites that stay). Present with `cfg(test)` or the `test-support`
    /// feature; see [`Site`].
    #[cfg(any(test, feature = "test-support"))]
    pub sites: &'static [Site],
    /// Durable legacy rows the move adopts.
    pub sources: &'static [LegacySource],
    /// The source identity stored on the item.
    pub identity: &'static str,
    /// The currentness predicate: a store function keyed by the stored identity.
    pub currentness: &'static str,
    /// The attested principal (`core` for a core-internal family).
    pub principal: &'static str,
    /// The delegated source (the family name for a core-internal family).
    pub delegated_source: &'static str,
    pub dnd: Dnd,
    pub target: Target,
    /// The family's maximum attention.
    pub attention: Attention,
    pub replace_key: &'static str,
    /// Run- or attempt-scoped, never task-only.
    pub idempotency_key: &'static str,
    pub residences: &'static [Residence],
    /// Catalog template ids the family inserts, versioned
    /// (`<family>.<name>.v<N>`). Empty when the family inserts text.
    pub templates: &'static [&'static str],
    /// Peer messages only.
    pub peer: &'static [PeerRendition],
    /// Which notices the family delivers.
    pub carries: &'static str,
}

/// The column values an excluded row carries: it inserts no item, so every
/// item column is empty.
pub const EXCLUDED: FamilyRow = FamilyRow {
    family: "",
    group: None,
    status: Status::Excluded,
    producers: &[],
    #[cfg(any(test, feature = "test-support"))]
    sites: &[],
    sources: &[],
    identity: "",
    currentness: "",
    principal: "",
    delegated_source: "",
    dnd: Dnd::NotApplicable,
    target: Target::None,
    attention: Attention::Silent,
    replace_key: "",
    idempotency_key: "",
    residences: &[],
    templates: &[],
    peer: &[],
    carries: "",
};

/// Every inbox family has moved; surviving session-only transports are
/// explicitly excluded. A newly pending row must fail the gate test.
pub const CAMPAIGN_COMPLETE_CHECK: bool = true;

/// Every row: the family groups in order, then the excluded rows.
pub fn rows() -> Vec<&'static FamilyRow> {
    [
        a::ROWS,
        b::ROWS,
        c::ROWS,
        d::ROWS,
        e::ROWS,
        f::ROWS,
        EXCLUDED_ROWS,
    ]
    .into_iter()
    .flatten()
    .collect()
}

/// Paths that stay outside the inbox. The scheduler, release and both
/// adapters were built before this manifest, so their own sites are recorded
/// here; the head adapter's rows are the effect path it delivers through,
/// which survives the campaign.
pub const EXCLUDED_ROWS: &[FamilyRow] = &[
    FamilyRow {
        family: "operational_legacy_adoption_reader",
        group: Some(Group::Excluded("upgrade reader classifies existing effects, never creates one")),
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site("crates/prefrontal-core-store/src/inbox/adopt_f.rs", "AlfonsoCoreStore::inbox_adopt_group_f", "\"notify_parent\""),
            site("crates/prefrontal-core-store/src/inbox/adopt_f.rs", "AlfonsoCoreStore::inbox_adopt_group_f", "\"prompt_session\""),
        ],
        ..EXCLUDED
    },
    FamilyRow {
        family: "legacy_undelivered_wake_diagnostics",
        group: Some(Group::Excluded("read-only diagnostics of historical effect outcomes; never mints a notice")),
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site("crates/prefrontal-core-store/src/effects.rs", "UNDELIVERED_WAKE_PREDICATE", "'notify_parent'"),
            site("crates/prefrontal-core-store/src/effects.rs", "UNDELIVERED_WAKE_PREDICATE", "'renudge_parent'"),
            site("crates/prefrontal-core-store/src/effects.rs", "UNDELIVERED_WAKE_PREDICATE", "'prompt_session'"),
        ],
        ..EXCLUDED
    },
    FamilyRow {
        family: "held_result_retention_reader",
        group: Some(Group::Excluded("retention sweep finds a settled attempt's linked effect to clear its body; never mints a notice")),
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site("crates/prefrontal-core-store/src/inbox/retention.rs", "ATTEMPT_CANDIDATE", "'prompt_session'"),
        ],
        ..EXCLUDED
    },
    FamilyRow {
        family: "fresh_session_handoff_reader",
        group: Some(Group::Excluded("reads the head's already-sent follow-ups so a worker's fresh session after a context overflow can be told them again; never mints a notice")),
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site("crates/prefrontal-core-store/src/fresh_session.rs", "AlfonsoCoreStore::fresh_session_head_messages", "'prompt_session'"),
        ],
        ..EXCLUDED
    },
    FamilyRow {
        family: "stall_retry_clock_reader",
        group: Some(Group::Excluded("reads the pending prompt's run identity to time a worker stall; does not create or send a prompt")),
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site("crates/prefrontal-core-store/src/owned_execution_stall/routing.rs", "mason_retry", "'prompt_session'"),
        ],
        ..EXCLUDED
    },
    FamilyRow {
        family: "scheduled_account_wait_diagnostics",
        group: Some(Group::Excluded("read-only diagnostics that tell a prompt waiting for its account from a stuck one; never mints a notice")),
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site("crates/prefrontal-base/src/diagnostics_findings.rs", "current_prompt_account_wait", "\"prompt_session\""),
        ],
        ..EXCLUDED
    },
    FamilyRow {
        family: "pinned_quota_revival_reader",
        group: Some(Group::Excluded("checks that a refused revival intent is a prompt before reporting the pinned worker's quota stop; never mints a notice")),
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site("crates/prefrontal-base/src/task_lifecycle/pinned_quota.rs", "PinnedQuotaStop::for_revival", "\"prompt_session\""),
        ],
        ..EXCLUDED
    },
    FamilyRow {
        family: "agent_details_test_fixture",
        group: Some(Group::Excluded("test-support fixture seeding a revived worker's history for agent.details tests; never runs in production")),
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site("crates/prefrontal-core-store/src/agent_details_fixtures.rs", "seed_revived", "\"prompt_session\""),
        ],
        ..EXCLUDED
    },
    FamilyRow {
        family: "hire_sample_runner_fixture",
        group: Some(Group::Excluded(
            "Test support only: the hire sample runner answers session.send from canned replies and sends nothing.",
        )),
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site("crates/prefrontal-core-module/src/agent_hire_start/sample_runner.rs", "Port::call", "OP_SESSION_SEND"),
        ],
        ..EXCLUDED
    },
    FamilyRow {
        family: "effect_dispatcher",
        group: Some(Group::Excluded(
            "effect path: the effect dispatcher and host payload preparation the head adapter delivers through",
        )),
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            // Composes every recorded notify_parent payload's text at dispatch,
            // including legacy completion intents the inbox adopted and the
            // effect path still redrives.
            site(
                "crates/prefrontal-runners/src/completion_notice.rs",
                "compose_completion_text",
                "\"notify_parent\"",
            ),
            site(
                "crates/prefrontal-runners/src/effect_dispatch.rs",
                "require_notify_parent_envelopes",
                "\"notify_parent\"",
            ),
            site(
                "crates/prefrontal-ground/src/harness_controls.rs",
                "HostEffect::effect_type",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-ground/src/harness_controls.rs",
                "RunnerOperation::effect_type",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-core-module/src/manager_runtime.rs",
                "ManagerRuntime::apply_recorded_worker_prompt_context",
                "\"notify_parent\"",
            ),
            site(
                "crates/prefrontal-core-module/src/manager_runtime.rs",
                "ManagerRuntime::apply_recorded_worker_prompt_context",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-core-module/src/manager_runtime.rs",
                "ManagerRuntime::apply_worker_prompt_context",
                "\"notify_parent\"",
            ),
            site(
                "crates/prefrontal-core-module/src/manager_runtime.rs",
                "ManagerRuntime::apply_worker_prompt_context",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-core-module/src/manager_runtime.rs",
                "ManagerRuntime::dispatch_effect",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-core-module/src/manager_runtime/substrate_reconcile.rs",
                "ManagerRuntime::reconcile_substrate_intent",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-core-module/src/manager_runtime/wake_owner_hold.rs",
                "owner_hold_bound_for",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-base/src/task_lifecycle/service_prompt_recovery.rs",
                "WorkService::eager_dispatch_intent",
                "\"prompt_session\"",
            ),
        ],
        ..EXCLUDED
    },
    FamilyRow {
        family: "finalization_reconciler",
        group: Some(Group::Excluded(
            "effect path: the finalization reconciler that redrives and settles durable effect intents, kept through group (f) and after",
        )),
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            // The reconcile tick's prompt hook: reconcile_one_ready_intent calls
            // it for every due intent (stall notices, terminal-parent suppression).
            site(
                "crates/prefrontal-base/src/task_lifecycle/service_completion.rs",
                "WorkService::terminal_parent_notify_decision",
                "\"notify_parent\"",
            ),
            site(
                "crates/prefrontal-core-store/src/delivery_currentness.rs",
                "delivery_recheck_conn",
                "\"notify_parent\"",
            ),
            site(
                "crates/prefrontal-core-store/src/delivery_currentness.rs",
                "delivery_recheck_conn",
                "\"renudge_parent\"",
            ),
            site(
                "crates/prefrontal-core-store/src/effects.rs",
                "AlfonsoCoreStore::terminalize_exhausted_not_sent_intents",
                "'notify_parent'",
            ),
            site(
                "crates/prefrontal-core-store/src/effects.rs",
                "AlfonsoCoreStore::settle_expired_unattempted_parent_notices",
                "'notify_parent'",
            ),
            site(
                "crates/prefrontal-core-store/src/effects.rs",
                "AlfonsoCoreStore::terminalize_exhausted_not_sent_intents",
                "'prompt_session'",
            ),
            site(
                "crates/prefrontal-core-store/src/effects.rs",
                "AlfonsoCoreStore::terminalize_exhausted_not_sent_intents",
                "'renudge_parent'",
            ),
            site(
                "crates/prefrontal-core-store/src/effects.rs",
                "LOGICAL_DELIVERY_SIBLING_PREDICATE",
                "'notify_parent'",
            ),
            site(
                "crates/prefrontal-core-store/src/effects.rs",
                "settle_moot_task_intents_tx",
                "'prompt_session'",
            ),
            site(
                "crates/prefrontal-core-store/src/effects.rs",
                "settle_moot_task_intents_tx",
                "'renudge_parent'",
            ),
            // Releasing an account hold records dispatch age on the existing
            // re-probe intent; it does not create another prompt.
            site(
                "crates/prefrontal-core-store/src/routing_wait.rs",
                "AlfonsoCoreStore::release_routing_effect_hold",
                "'prompt_session'",
            ),
        ],
        ..EXCLUDED
    },
    FamilyRow {
        family: "wake_effect_types_reader",
        group: Some(Group::Excluded(
            "effect path: the WAKE_EFFECT_TYPES reader",
        )),
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site(
                "crates/prefrontal-core/src/effects/reconcile.rs",
                "is_wake_effect_type",
                "WAKE_EFFECT_TYPES",
            ),
        ],
        ..EXCLUDED
    },
    FamilyRow {
        family: "pi_route_effect",
        // Pi plugin routing is gone. The sites left here are store helpers that
        // still settle intents recorded before the removal.
        group: Some(Group::Excluded(
            "effect path: Pi route_effect and plugin routing of recorded intents, which the head adapter delivers through",
        )),
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site(
                "crates/prefrontal-core-store/src/effects.rs",
                "AlfonsoCoreStore::acknowledge_plugin_turn_hold",
                "'notify_parent'",
            ),
            site(
                "crates/prefrontal-core-store/src/effects.rs",
                "AlfonsoCoreStore::acknowledge_plugin_turn_hold",
                "'renudge_parent'",
            ),
        ],
        ..EXCLUDED
    },
    FamilyRow {
        family: "effect_intent_readers",
        group: Some(Group::Excluded(
            "reader of an effect type: pause gate, unsettled-prompt checks, work-graph readers, route rehoming and confirmed-delivery bookkeeping",
        )),
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            // Renews only the identity of an owner's refused resume; this
            // reads its existing receipt and creates no producer notice.
            site(
                "crates/prefrontal-core-store/src/worker_pause.rs",
                "AlfonsoCoreStore::renew_refused_task_resume_inner",
                "'prompt_session'",
            ),
            // Holds or retires an existing finalization reminder; it creates no session text.
            site(
                "crates/prefrontal-base/src/worker_liveness/service_watch.rs",
                "WorkService::hold_mason_finalization_nudge_intent",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-base/src/worker_liveness/service_watch.rs",
                "WorkService::prompt_intent_pending_or_unreadable",
                "\"prompt_session\"",
            ),
            // Asks whether a recent prompt to a worker is still unsettled, to time a reminder.
            site(
                "crates/prefrontal-core-store/src/effects.rs",
                "AlfonsoCoreStore::has_unsettled_prompt_since",
                "'prompt_session'",
            ),
            site(
                "crates/prefrontal-base/src/worker_pause/service.rs",
                "WorkService::pause_blocks_intent",
                "\"prompt_session\"",
            ),
            // The effect types an open pause holds, shared by the reconcile
            // skip and the health backlog's pause clause; they create no text.
            site(
                "crates/prefrontal-core-store/src/worker_pause.rs",
                "PAUSE_BLOCKED_EFFECT_TYPES",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-core-store/src/worker_pause.rs",
                "PAUSE_BLOCKED_EFFECT_TYPES",
                "\"notify_parent\"",
            ),
            site(
                "crates/prefrontal-core-store/src/worker_pause.rs",
                "PAUSE_BLOCKED_EFFECT_TYPES",
                "\"renudge_parent\"",
            ),
            site(
                "crates/prefrontal-core-store/src/worker_pause.rs",
                "pause_held_intent_clause",
                "'prompt_session'",
            ),
            // Settles a paused worker's prompt from the run it already started;
            // it sends nothing.
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/owner_pause.rs",
                "settle_paused_prompt_from_run_record",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-core-store/src/agent_registry/residence_route.rs",
                "rehome_parent_routes_after_flip",
                "'notify_parent'",
            ),
            site(
                "crates/prefrontal-core-store/src/agent_registry/residence_route.rs",
                "rehome_parent_routes_after_flip",
                "'renudge_parent'",
            ),
            site(
                "crates/prefrontal-core-store/src/work_graph.rs",
                "LIST_UNREVIEWED_DELIVERIES_SQL",
                "'prompt_session'",
            ),
            site(
                "crates/prefrontal-core-store/src/stranded_execution_candidates.sql",
                "<sql>",
                "'notify_parent'",
            ),
            // Determines whether a worker is waiting for its recorded prompt; it does not dispatch it.
            site(
                "crates/prefrontal-core-store/src/work_waiting.sql",
                "<sql>",
                "'prompt_session'",
            ),
            // Receipt recording creates no session text.
            site(
                "crates/prefrontal-core-store/src/effects.rs",
                "record_head_delivery_conn",
                "\"renudge_parent\"",
            ),
            site(
                "crates/prefrontal-core-store/src/effects.rs",
                "record_head_delivery_conn",
                "\"notify_parent\"",
            ),
        ],
        ..EXCLUDED
    },
    FamilyRow {
        family: "llm_runner_consumer_transport",
        group: Some(Group::Excluded(
            "the llm-runner consumer's own transport functions",
        )),
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            // Classifies a send plan's network reach without producing or sending session text.
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "send_plan_network",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::follow_send_inner",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/send_evidence.rs",
                "LlmRunnerConsumer::follow_send_receipt_inner",
                "OP_SESSION_SEND",
            ),
            // Serializes a request its caller already composed, dropping members that
            // stay in prefrontal's own records; it adds no session text.
            site(
                "crates/prefrontal-runners/src/message_marks.rs",
                "wire_body",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::prepared_raw_call",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::raw_call",
                "OP_SESSION_SEND",
            ),
            // Reads the plan of a request its caller already composed, to describe the
            // session; it adds no session text.
            site(
                "crates/prefrontal-core-module/src/runner_head_runtime/port.rs",
                "SubcRunnerHeadPort::request_staged_history",
                "OP_SESSION_SEND",
            ),
            // Applies the runner's advertised service tier to a send already composed
            // by its caller, then hands it to the scoped send path.
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::call_typed_in",
                "OP_SESSION_SEND",
            ),
            // Selects the deadline for the caller's request without adding session text.
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/readiness.rs",
                "LlmRunnerConsumer::scoped_raw_call",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/readiness.rs",
                "LlmRunnerConsumer::scoped_raw_call_with_evidence",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/readiness.rs",
                "LlmRunnerConsumer::mark_scoped_attempt",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/readiness.rs",
                "LlmRunnerConsumer::send_call_inner",
                "OP_SESSION_SEND",
            ),
            // Read which operation a runner refusal came from, to decide whether a
            // refused send is final or waits for its release deadline; they send nothing.
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/refused_send.rs",
                "terminal_send_refusal",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-campaign/src/consult/runtime/attempts.rs",
                "CampaignService::settle_failed_consult_send",
                "OP_SESSION_SEND",
            ),
            // Names the send in the error it builds when the runner could not be
            // described before sending; nothing reaches the runner.
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/outage.rs",
                "short_send_preparation_error",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::send_frozen",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::send_frozen",
                "send_short_request",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::send_frozen_in",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::send_frozen_in",
                "send_frozen",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::send_frozen_in",
                "send_short_with",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::send_inheriting_tools",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::send_recorded",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::send_short_admission",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::send_short_admission",
                "send_short_with",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::short_tool_send_request",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::send_short_inheriting_tools",
                "send_short_request",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::send_short_inheriting_tools_in",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::send_short_inheriting_tools_in",
                "send_short_with",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::send_short_request",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::send_short_request",
                "send_short_with",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::send_short_with_tool_declarations",
                "send_short_request",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::send_short_with_tool_declarations_in",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::send_short_with_tool_declarations_in",
                "send_short_with",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::send_short_without_tools",
                "send_short_request",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::send_with_tool_declarations",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerConsumer::send_worker_turn",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerEffectExecutor::execute_effect",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerEffectExecutor::execute_effect",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerEffectExecutor::recover_unjournaled_auth_pause",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerEffectExecutor::recover_unjournaled_auth_pause",
                "send_for_run",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerEffectExecutor::resend_recorded_send",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerEffectExecutor::resend_recorded_send",
                "send_for_run",
            ),
            // Selects a decoder for a reply already received; it sends nothing.
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/send_reply.rs",
                "LlmRunnerConsumer::decode_live_reply",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "session_call_body",
                "OP_SESSION_SEND",
            ),
            // Measures the wire size of a first prompt too large to send, so
            // its refusal can state the exact byte count; it sends nothing.
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/send_size.rs",
                "original_body_bytes",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "short_variant_fallback",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "worker_send_request",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-base/src/task_lifecycle/runner_calls.rs",
                "WorkService::llm_oneshot_on_consumer",
                "send_short_without_tools",
            ),
            // The status read before a revival prompt is labelled with the
            // caller that asked for it, for Broca's per-caller read counters; it
            // sends nothing.
            site(
                "crates/prefrontal-base/src/task_lifecycle/runner_calls.rs",
                "WorkService::llm_runner_session_status_for_prompt",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/send_evidence.rs",
                "LlmRunnerConsumer::finish_send_evidence",
                "OP_SESSION_SEND",
            ),
        ],
        ..EXCLUDED
    },
    FamilyRow {
        family: "inbox_adapters",
        group: Some(Group::Excluded(
            "an inbox adapter's own send/recovery: the Broca and runner-head adapters' session.send",
        )),
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            // Classifies a Broca inbox steer refusal; it does not send anything.
            site(
                "crates/prefrontal-runners/src/inbox/broca.rs",
                "steer_send_error_verdict",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs",
                "LlmRunnerEffectExecutor::inbox_send",
                "OP_SESSION_SEND",
            ),
            // Classifies a runner's refusal of a catalog-checked send; it does not send anything.
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/catalog_policy/evidence.rs",
                "CatalogPolicy::direct_send_refusal",
                "OP_SESSION_SEND",
            ),
            // Rebuilds a seat's saved refusal to classify it; it sends nothing.
            site(
                "crates/prefrontal-campaign/src/consult/runtime/attempts/catalog_hold.rs",
                "CampaignService::hold_recorded_refusal",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-core-module/src/runner_head_runtime/send.rs",
                "ManagerRuntime::call_catalog_inbox_send",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-core-store/src/inbox/head_status.rs",
                "on_sending",
                "'prompt_session'",
            ),
        ],
        ..EXCLUDED
    },
    FamilyRow {
        family: "harness_switch_first_send",
        group: Some(Group::Excluded(
            "a harness switch's one notice to the moved Alfonso on Model Runner: sent on the new chat before cutover, so its first run starts there, keyed by the switch",
        )),
        #[cfg(any(test, feature = "test-support"))]
        sites: &[site(
            "crates/prefrontal-core-module/src/runner_head_runtime/switch_harness/app_start.rs",
            "send_first",
            "OP_SESSION_SEND",
        )],
        ..EXCLUDED
    },
    FamilyRow {
        family: "worker_prompt_channel",
        group: Some(Group::Excluded(
            "the head's own direct instructions to its worker (manager.prompt steers, startup steers, held sends, undelivered-steer replay, resume prompt): instructions with their own ordered delivery, not producer notices",
        )),
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site(
                "crates/prefrontal-base/src/task_lifecycle/service_prompts.rs",
                "WorkService::drain_startup_steers",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-base/src/task_lifecycle/service_session_recovery.rs",
                "WorkService::flush_held_broca_sends",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-base/src/task_lifecycle/service_status_poll.rs",
                "WorkService::poll_one_session",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-base/src/task_lifecycle/service_prompts.rs",
                "WorkService::prompt_steer",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-base/src/task_lifecycle/service.rs",
                "WorkService::worker_prompt_intent_spec",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-base/src/worker_liveness/service_watch.rs",
                "WorkService::send_worker_prompt_with_effect_id",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-base/src/worker_pause/service.rs",
                "WorkService::dispatch_owner_resume",
                "\"prompt_session\"",
            ),
            // The head's prompt after a context-overflow stop, delivered as the
            // first turn of the worker's fresh Broca session.
            site(
                "crates/prefrontal-base/src/task_lifecycle/service_prompts.rs",
                "WorkService::run_context_overflow_fresh_session_follow_up",
                "\"prompt_session\"",
            ),
            // Moving to the fresh session retires the head's prompts still
            // aimed at the old one, in the same follow-up claim.
            site(
                "crates/prefrontal-core-store/src/manager.rs",
                "AlfonsoCoreStore::claim_follow_up_inner",
                "'prompt_session'",
            ),
            site(
                "crates/prefrontal-core-store/src/tool_permission.rs",
                "AlfonsoCoreStore::resumed_tool_permission_steer",
                "'prompt_session'",
            ),
            site(
                "crates/prefrontal-core-store/src/tool_permission.rs",
                "release_tool_permission_wait_for_admitted_prompt_conn",
                "'prompt_session'",
            ),
        ],
        ..EXCLUDED
    },
    FamilyRow {
        family: "worker_own_turn",
        group: Some(Group::Excluded(
            "the worker's own work: launch brief, continuation or handoff to a fresh session, and resends of its own paused send",
        )),
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site(
                "crates/prefrontal-base/src/task_lifecycle/service_session_setup.rs",
                "WorkService::dispatch_initial_effect",
                "\"prompt_session\"",
            ),
            // Give the worker a turn to consider results already delivered by
            // the inbox. The prompt does not deliver those results again.
            site(
                "crates/prefrontal-base/src/worker_liveness/service_recovery.rs",
                "WorkService::settle_or_wake_late_awaited_work",
                "\"prompt_session\"",
            ),
            // Reads the recorded send of the worker's current run to date when
            // an idle wake delivered a result; it sends nothing.
            site(
                "crates/prefrontal-base/src/worker_liveness/service_recovery.rs",
                "WorkService::reconcile_submitted_awaited_work",
                "send_for_run",
            ),
            site(
                "crates/prefrontal-base/src/task_lifecycle/service_runner_recovery.rs",
                "WorkService::handle_broca_context_overflow",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-base/src/task_lifecycle/service_prompt_recovery.rs",
                "WorkService::handle_broca_quota_exhaustion_inner",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-base/src/task_lifecycle/service_runner_recovery.rs",
                "WorkService::handle_broca_terminal_status_inner",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-base/src/task_lifecycle/service_runner_recovery.rs",
                "WorkService::handle_broca_provider_error",
                "send_for_run",
            ),
            site(
                "crates/prefrontal-base/src/task_lifecycle/service_runner_recovery.rs",
                "WorkService::drive_broca_provider_retry",
                "send_for_run",
            ),
            // Reads which send started a run the runner's withdrawn model
            // catalog stopped, to leave a refused inbox message to the inbox;
            // it sends nothing.
            site(
                "crates/prefrontal-base/src/task_lifecycle/worker_catalog_stop.rs",
                "WorkService::named_send",
                "send_for_run",
            ),
            // Reads the recorded send to name the account a retry is charged to; it sends nothing.
            site(
                "crates/prefrontal-runners/src/broca_provider_retry.rs",
                "BrocaRetryCredentialId::for_run",
                "send_for_run",
            ),
            site(
                "crates/prefrontal-base/src/task_lifecycle/service_runner_recovery.rs",
                "WorkService::drive_broca_provider_retry",
                "\"prompt_session\"",
            ),
            site(
                "crates/prefrontal-base/src/task_lifecycle/service_status_poll.rs",
                "WorkService::observe_substrate_wait",
                "send_for_run",
            ),
            site(
                "crates/prefrontal-base/src/task_lifecycle/service_session_recovery.rs",
                "WorkService::resend_paused_substrate_send",
                "send_for_run",
            ),
            site(
                "crates/prefrontal-base/src/task_lifecycle/service_runner_recovery.rs",
                "WorkService::revive_broca_session_after_scope_epoch_change",
                "\"prompt_session\"",
            ),
            // Repeats the launch brief once under its original send id when Broca
            // reports it never received the first send.
            site(
                "crates/prefrontal-runners/src/llm_runner_consumer/first_send_probe.rs",
                "LlmRunnerEffectExecutor::resend_first_send",
                "OP_SESSION_SEND",
            ),
            site(
                "crates/prefrontal-core-store/src/effects.rs",
                "revival_prompt_intent_sql",
                "'prompt_session'",
            ),
            site(
                "crates/prefrontal-core-store/src/manager.rs",
                "AlfonsoCoreStore::replace_running_task_session",
                "'prompt_session'",
            ),
        ],
        ..EXCLUDED
    },
    FamilyRow {
        family: "session_driver_turns",
        group: Some(Group::Excluded(
            "consult, sidekick and spec seat sessions driving their own Broca turns, not head or worker notices",
        )),
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site(
                "crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs",
                "BrocaSession::turn",
                "send_short_admission",
            ),
            site(
                "crates/prefrontal-campaign/src/spec/runtime/merge.rs",
                "CampaignService::continue_malformed_spec_merge_reply",
                "send_recorded",
            ),
            // A consult seat's one repair turn goes into the seat's own
            // session, so it is a seat driving its turn, not a notice.
            site(
                "crates/prefrontal-campaign/src/consult/runtime/attempts.rs",
                "CampaignService::follow_attempt_reply_repair",
                "send_recorded",
            ),
            // Sends a seat's own held request again once its tools are back.
            site(
                "crates/prefrontal-campaign/src/consult/runtime/attempts/catalog_hold.rs",
                "CampaignService::send_seat_release",
                "send_recorded",
            ),
            // Reads which method a runner refusal came from; it sends nothing.
            site(
                "crates/prefrontal-campaign/src/consult/runtime/review_reseat.rs",
                "account_send_refusal",
                "OP_SESSION_SEND",
            ),
        ],
        ..EXCLUDED
    },
];
