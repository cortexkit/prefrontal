//! Freezes source membership and applies or removes carried agent data inside store transactions.

mod abandon;
mod accepted_handoffs;
mod apply;
mod ask_extras;
mod board;
mod chat_switches;
mod delegated_work;
mod incoming;
mod left_files;
mod leftover;
mod membership;
mod missing_tools;
mod prepare;
mod private_files;
mod proposals;
mod purpose;
mod release;
mod remove;
mod rooms;
mod sealed;
mod source_scope;
mod taken_back;
mod waiting_messages;
mod writers;

pub use source_scope::{MoveScopeRestore, MoveScopeStamp};

use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::agent_registry::AgentRole;
use crate::{AlfonsoCoreStore, CoreStoreError};

pub const FORMAT_V1: &str = "prefrontal-agent/1";
pub const FORMAT_V2: &str = "prefrontal-agent/2";
pub const FORMAT_V3: &str = "prefrontal-agent/3";
pub const FORMAT_V4: &str = "prefrontal-agent/4";
pub const FORMAT_V5: &str = "prefrontal-agent/5";
pub const READ_FORMATS: [&str; 5] = [FORMAT_V1, FORMAT_V2, FORMAT_V3, FORMAT_V4, FORMAT_V5];
pub use private_files::{
    FileOmissions, MoveFileJournal, PrivateFile, WorkspacePublication, PRIVATE_FILES,
    PRIVATE_FILE_BYTES, PRIVATE_FILE_COUNT,
};
// Format 3 carries the agent's saved configuration and local persona packages.
// Format 4 adds what only some Fonsos have: a home in a workspace instead of a
// project, a purpose or one that was cleared, notices that the person muted, and
// a waiting notice about a meeting in a shared room. Versions up to 0.1.4 wrote
// format 3 for every other Fonso, so archives and moves still arrive in it.
// `describe` can name only one format, and an archive written in another one is
// refused.
pub const WRITE_FORMAT: &str = FORMAT_V4;

/// Refusal for a write to an agent whose data is frozen while it moves to another computer.
/// Retrying before the source is released or the move aborts can still be refused.
pub const FROZEN_REFUSAL: &str =
    "This agent is moving to another computer, so its data is briefly read-only. Try again in a few seconds.";

pub fn released_refusal(holder: &str) -> String {
    if let Some(archive) = holder.strip_prefix("archive:") {
        return format!(
            "This agent is archived (archive {archive}). Its data on this computer no longer accepts changes, so this change was not saved."
        );
    }
    if holder.is_empty() {
        return "This agent was released from this computer. Its data here no longer accepts changes, so this change was not saved.".into();
    }
    format!(
        "This agent moved to another computer (machine {holder}). Its data on this computer no longer accepts changes, so this change was not saved."
    )
}

/// Why `agent_data.diverged` answers `advanced` for an agent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MoveAdvanced {
    /// The agent has a head binding or a residence on this computer that is
    /// still in use here.
    HeldHere,
    /// Another move is freezing the agent's data on this computer.
    MovingFromHere,
}

pub use apply::{MoveBindingPlan, MoveCollision, MoveContent};
pub use ask_extras::{AskExtras, PreviousOutcome};
pub use chat_switches::{ChatName, ChatSwitch};
#[cfg(any(test, feature = "test-support"))]
pub use delegated_work::seed_open_work;
pub use delegated_work::{DelegatedWork, DelegatedWorkItem, DelegatedWorkKind};
pub use delegated_work::{RetiredAgentCleanup, RetiredWork, RetiredWorkAction};
#[cfg(any(test, feature = "test-support"))]
pub use incoming::dry_run::{DryRunExport, MoveDryRunReport, MoveFinding};
pub(crate) use incoming::reserved;
pub use incoming::{IncomingRefusal, IncomingStage, IncomingStep, MoveCheckoutPlan, MoveImport};
pub use membership::{MoveBlob, MoveRecord, MoveSnapshot};
pub(crate) use missing_tools::forget as forget_missing_tools;
pub use prepare::{MovePrepareCheckpoint, PREPARE_SPOOL_PREFIX};
pub const CUT_SPOOL_PREFIX: &str = "cut-";
pub const CUT_SPOOL_RANDOM_LEN: usize = 6;
pub use release::{MoveRelease, MoveReleaseTarget};
pub use remove::{remove_carried_content, RemovedMoveContent};
pub use rooms::record_move_tombstone;
pub use rooms::RoomsToldUse;
pub(crate) use rooms::{is_room, retire_pending_shared_posts};
pub(crate) use writers::{
    agent_write, artifact_write, ask_write, destination, frozen, kept_item, mute_write,
    protected_item, refuse_kept_item, refuse_new_released_ask, refuse_released, review_write,
};

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct MoveHeader {
    pub format: String,
    pub agent_id: String,
    pub cut_id: String,
    pub origin_machine_id: String,
    #[serde(default)]
    pub providers: Vec<MoveProvider>,
    pub generation: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    pub runner_module: String,
    pub harness: String,
    pub native_session: String,
    pub residence_epoch: i64,
    pub residence_address: Value,
    pub entorhinal_epoch: i64,
    pub inbox_cutoff: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inbox_hold_started_at_ms: Option<i64>,
    /// What the source's clock showed when the agent's data was frozen. Left out
    /// when no question waits with a deadline, and by older sources; the deadlines
    /// then stay as they are.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frozen_at_ms: Option<i64>,
    pub counts: std::collections::BTreeMap<String, usize>,
    /// What the head has been told of its shared rooms. Older sources omit it;
    /// the head then hears only what is posted after it arrives.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rooms_told: Option<RoomsTold>,
    /// The scope that the head's session was last run under. Older sources
    /// omit it; the head then gets a scope of the destination's own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_scope: Option<HeadScope>,
    /// The chat's finished harness switches, oldest first. Left out when there
    /// was none, and by older sources; the destination then knows only the
    /// current chat.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub chat_switches: Vec<ChatSwitch>,
    /// By id, the hand-offs from other computers that the agent accepted and that
    /// their senders may still repeat, with the last time each was open. Older
    /// sources omit it; a repeated one then wakes the agent again.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub accepted_handoffs: std::collections::BTreeMap<String, i64>,
    /// The peer messages that the carried inbox items tell the agent about. Older
    /// sources omit them; the agent then can't read or answer them by id.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub peer_messages: Vec<crate::fed_handoff::PortablePeerMessage>,
    /// By question id, what the carried questions have besides their rows. Left out
    /// when none has any, and by older sources.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub ask_extras: std::collections::BTreeMap<String, AskExtras>,
    /// Older readers reject unknown row columns but can skip this header member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools_chosen: Option<bool>,
}

fn is_left_out_of_rows(table: &str, column: &str) -> bool {
    (table, column) == ("agent_configuration", "tools_chosen")
        || ask_extras::is_left_out(table, column)
}

/// A runner keeps a chat under the scope that opened it, follows only later
/// epochs of that scope, and runs the person's own messages under it as well.
/// So the scope keeps its ref for as long as the chat lives, on whatever
/// computer that is.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct HeadScope {
    #[serde(rename = "ref")]
    pub scope_ref: String,
    pub epoch: u64,
}

/// Every computer has its own copy of a shared room, so the cut carries no room
/// posts, only how far the head has got in each room.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
pub struct RoomsTold {
    /// The hub that gave out the numbers. A replaced hub starts again at 1.
    pub hub_id: Option<String>,
    /// By room id, the highest hub sequence number up to which every post was
    /// delivered to the head or read by it.
    pub through: std::collections::BTreeMap<String, u64>,
    /// By room id, the last lifecycle event the source had already handled at
    /// freeze. Unlike posts, lifecycle notices don't advance the read cursor.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub lifecycle_through: std::collections::BTreeMap<String, u64>,
}

/// What the moving Fonso belongs to, and so where the other computer looks for
/// the folder it works in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MoveHome<'a> {
    Project(&'a str),
    /// A C-level Fonso's (role `workspace_head`). It has no project.
    Workspace(&'a str),
}

impl MoveHeader {
    /// `None` when the header names no home, two homes, or a workspace in a
    /// format that has none. Such a stream is damaged.
    pub fn home(&self) -> Option<MoveHome<'_>> {
        match (&self.project_id, &self.workspace_id) {
            (Some(project), None) => Some(MoveHome::Project(project)),
            (None, Some(workspace)) if self.carries_v4_rows() => {
                Some(MoveHome::Workspace(workspace))
            }
            _ => None,
        }
    }

    fn carries_configuration(&self) -> bool {
        self.format == FORMAT_V3 || self.carries_v4_rows()
    }

    fn carries_v4_rows(&self) -> bool {
        matches!(self.format.as_str(), FORMAT_V4 | FORMAT_V5)
    }
}

/// Who may move, as this computer's copy of the agent identities knows it: a
/// Fonso with its own chat, in the project or workspace its role gives it.
struct MoveIdentity {
    project_id: Option<String>,
    workspace_id: Option<String>,
    role: Option<AgentRole>,
    generation: i64,
    retired: bool,
}

impl MoveIdentity {
    fn load(c: &Connection, agent: &str) -> rusqlite::Result<Option<Self>> {
        c.query_row(
            "SELECT project_id,workspace_id,role,generation,terminal_reason IS NOT NULL
             FROM agent_identity_replica_agent WHERE agent_id=?1",
            [agent],
            |r| {
                Ok(Self {
                    project_id: r.get(0)?,
                    workspace_id: r.get(1)?,
                    role: AgentRole::parse(&r.get::<_, String>(2)?),
                    generation: r.get(3)?,
                    retired: r.get(4)?,
                })
            },
        )
        .optional()
    }

    fn is_fonso(&self) -> bool {
        self.role.is_some_and(AgentRole::is_fonso)
    }

    fn home(&self) -> Option<MoveHome<'_>> {
        match self.role.filter(|role| role.is_fonso())? {
            AgentRole::WorkspaceHead => self.workspace_id.as_deref().map(MoveHome::Workspace),
            _ => self.project_id.as_deref().map(MoveHome::Project),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct MoveProvider {
    pub module: String,
    pub item: MovePlanItem,
    /// Omitted by older sources, which cannot prove that the provider is optional to the persona.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mandatory_capabilities: Option<Vec<String>>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MovePlanItem {
    Tool,
    SystemText,
    StepTransform,
    Compaction,
}

fn move_providers(plan: &Value) -> Vec<MoveProvider> {
    let lists = [
        ("tool_items", MovePlanItem::Tool),
        ("system_text_items", MovePlanItem::SystemText),
        ("step_transform_items", MovePlanItem::StepTransform),
    ];
    lists
        .into_iter()
        .flat_map(|(key, item)| {
            plan[key]
                .as_array()
                .into_iter()
                .flatten()
                .map(move |value| (item, value))
        })
        .chain(
            plan.get("compaction_item")
                .map(|value| (MovePlanItem::Compaction, value)),
        )
        .filter(|(item, value)| matches!(item, MovePlanItem::Tool) || value["optional"] != true)
        .filter_map(|(item, value)| {
            Some(MoveProvider {
                module: value["provider"].as_str()?.to_owned(),
                item,
                mandatory_capabilities: None,
            })
        })
        .collect()
}

#[derive(Debug)]
pub enum PrepareSource {
    Frozen(Box<MoveHeader>),
    Busy(&'static str),
    NotExportable(&'static str),
    /// A hire or a retirement that the agent proposed isn't finished. Holds what
    /// the person is told.
    UnfinishedProposal(String),
    /// The chat's older messages are in sealed parts that the move wouldn't take.
    SealedHistory,
    OtherRequest,
    Finished,
}

#[derive(Debug)]
pub struct SourceCut {
    pub agent_id: String,
    pub refs: Value,
    pub step: String,
    pub encoded_bytes: Option<i64>,
    pub stream_digest: Option<String>,
}

/// Keeps prepare from freezing an ask while its answer is being assembled outside SQLite.
pub struct MoveAnswer<'a> {
    store: &'a AlfonsoCoreStore,
    agent: Option<String>,
}

impl Drop for MoveAnswer<'_> {
    fn drop(&mut self) {
        if let Some(agent) = &self.agent {
            let mut answers = self
                .store
                .move_answers
                .lock()
                .expect("move answers poisoned");
            if let Some(count) = answers.get_mut(agent) {
                *count -= 1;
                if *count == 0 {
                    answers.remove(agent);
                }
            }
        }
    }
}

pub fn json_error(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

fn load_cut(c: &Connection, cut: &str) -> rusqlite::Result<Option<SourceCut>> {
    c.query_row(
        "SELECT c.agent_id,c.refs_json,CASE WHEN r.cut_id IS NOT NULL THEN 'released'
            WHEN i.phase='done' THEN 'activated' WHEN i.phase IN ('staged','adopting') THEN 'imported' ELSE c.step END,c.encoded_bytes,c.stream_digest
         FROM agent_move_cut c LEFT JOIN agent_move_incoming i USING(cut_id)
         LEFT JOIN agent_move_release r USING(cut_id) WHERE c.cut_id=?1",
        [cut],
        |r| Ok(SourceCut { agent_id: r.get(0)?, refs: serde_json::from_str(&r.get::<_, String>(1)?).map_err(json_error)?, step: r.get(2)?, encoded_bytes: r.get(3)?, stream_digest: r.get(4)? }),
    ).optional()
}

fn active_cut(c: &Connection, agent: &str) -> rusqlite::Result<Option<String>> {
    c.query_row(
        "SELECT cut_id FROM agent_move_freeze WHERE agent_id=?1",
        [agent],
        |r| r.get(0),
    )
    .optional()
}

fn busy(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM inbox_attempt WHERE target_kind='head' AND target_id=?1
        AND phase IN ('claimed','ready','sending'))",
        [agent],
        |r| r.get(0),
    )
}

/// What happens to a chat with sealed parts.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SealedParts {
    Refuse,
    /// Go on when Agents and Projects confirmed that it has all of them.
    IfRegistered,
    /// Go on anyway. Only tests do.
    #[cfg(any(test, feature = "test-support"))]
    Ignore,
}

struct SourceOptions {
    format: &'static str,
    answering: bool,
    sealed_parts: SealedParts,
}

fn begin(
    tx: &Transaction<'_>,
    agent: &str,
    cut: &str,
    refs: &Value,
    request: &Value,
    now: i64,
    options: SourceOptions,
) -> rusqlite::Result<PrepareSource> {
    use PrepareSource::*;
    if crate::runner_head::switch_harness::switch_is_open(tx, agent)? {
        return Ok(Busy("harness_switch"));
    }
    if reserved(tx, agent)? {
        return Ok(Busy("incoming_move"));
    }
    if crate::catalog_reconcile::hire_in_progress(tx, agent)? {
        return Ok(Busy("hire_in_progress"));
    }
    if crate::catalog_use::freezing_cut(tx, agent)?.is_some_and(|active| active != cut) {
        return Ok(Busy("another_cut"));
    }
    if let Some(active) = active_cut(tx, agent)? {
        if active != cut {
            return Ok(Busy("another_cut"));
        }
        let (prior, header): (String, String) = tx.query_row(
            "SELECT prepare_json,header_json FROM agent_move_cut WHERE cut_id=?1",
            [cut],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        if request != &serde_json::from_str::<Value>(&prior).map_err(json_error)? {
            return Ok(OtherRequest);
        }
        return Ok(Frozen(Box::new(
            serde_json::from_str(&header).map_err(json_error)?,
        )));
    }
    if load_cut(tx, cut)?.is_some() {
        return Ok(Finished);
    }
    crate::folder_change::admit_agent(tx, agent)?;
    // The package names the parts but doesn't hold their messages, and the
    // release at the source deletes every part the package names. If a part
    // didn't travel on its own, its messages would be lost.
    let stay_behind = match options.sealed_parts {
        SealedParts::Refuse => sealed::leaves_messages_behind(tx, agent, false)?,
        SealedParts::IfRegistered => sealed::leaves_messages_behind(tx, agent, true)?,
        #[cfg(any(test, feature = "test-support"))]
        SealedParts::Ignore => false,
    };
    if stay_behind {
        return Ok(SealedHistory);
    }
    let binding = tx.query_row(
        "SELECT harness,native_session,adopted_at_ms,runner_module,plan_json FROM runner_head_binding WHERE agent_id=?1",
        [agent], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, Option<i64>>(2)?, r.get::<_, String>(3)?, r.get::<_,String>(4)?)),
    ).optional()?;
    let Some((harness, native_session, adopted, runner_module, plan)) = binding else {
        return Ok(NotExportable(
            "it has never started on a runner on this computer, so it has no chat to carry. Start it here first",
        ));
    };
    let identity = MoveIdentity::load(tx, agent)?.filter(|identity| !identity.retired);
    if identity
        .as_ref()
        .is_some_and(|identity| !identity.is_fonso())
    {
        return Ok(NotExportable("it isn't a Fonso with its own chat"));
    }
    let Some((home, identity)) = identity
        .as_ref()
        .and_then(|identity| Some((identity.home()?, identity)))
    else {
        return Ok(NotExportable("no_live_project_identity"));
    };
    let residence = tx.query_row(
        "SELECT r.residence_state,r.residence_harness,r.residence_address_json,r.residence_epoch,m.binding_kind,r.residence_machine_id
         FROM agent_residence r LEFT JOIN machine_binding m ON m.machine_id=r.residence_machine_id WHERE r.agent_id=?1",
        [agent], |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, Option<String>>(1)?, r.get::<_, Option<String>>(2)?, r.get::<_, Option<i64>>(3)?, r.get::<_, Option<String>>(4)?, r.get::<_, Option<String>>(5)?)),
    ).optional()?;
    if residence
        .as_ref()
        .is_some_and(|r| matches!(r.0.as_deref(), Some("migrating" | "forced_flip_pending")))
    {
        return Ok(Busy("residence_migrating"));
    }
    let Some((
        Some(state),
        Some(residence_harness),
        Some(address),
        Some(residence_epoch),
        Some(machine),
        Some(origin_machine_id),
    )) = residence
    else {
        return Ok(NotExportable("no_live_residence"));
    };
    let residence_address: Value = serde_json::from_str(&address).map_err(json_error)?;
    if state != "live"
        || machine != "local"
        || residence_harness != harness
        || residence_address.get("session").and_then(Value::as_str) != Some(&native_session)
    {
        return Ok(NotExportable("binding_does_not_host_live_residence"));
    }
    if adopted.is_none() {
        return Ok(Busy("unadopted_binding"));
    }
    let entorhinal_epoch = tx
        .query_row(
            "SELECT epoch, status FROM entorhinal_residence WHERE agent_id=?1",
            [agent],
            |r| Ok((r.get(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?;
    let Some((entorhinal_epoch, claim_status)) = entorhinal_epoch else {
        return Ok(Busy("residence_not_observed"));
    };
    if claim_status == "archived" {
        return Ok(NotExportable("agent_archived"));
    }
    if options.answering {
        return Ok(Busy("ask_answer_in_flight"));
    }
    if busy(tx, agent)? {
        return Ok(Busy("head_busy"));
    }
    if let Some(reason) = proposals::unfinished(tx, agent)? {
        return Ok(UnfinishedProposal(reason));
    }
    if proposals::decline_untold(tx, agent)? {
        return Ok(Busy("hire_in_progress"));
    }
    if delegated_work::has_open_work(tx, agent)? {
        return Ok(Busy("delegated_work_open"));
    }
    if crate::runner_head::move_wait::pending(tx, agent)?
        || crate::runner_head::move_wait::account_pause(tx, agent)?.is_some()
    {
        return Ok(Busy("head_busy"));
    }
    if tx.query_row("SELECT EXISTS(SELECT 1 FROM residence_flip WHERE agent_id=?1 AND phase NOT IN ('completed','quarantined','failed'))", [agent], |r| r.get(0))? {
        return Ok(Busy("residence_flip"));
    }
    let inbox_cutoff = tx.query_row(
        "SELECT coalesce(max(insert_seq),0) FROM inbox_item",
        [],
        |r| r.get(0),
    )?;
    let plan = serde_json::from_str(&plan).map_err(json_error)?;
    let mut providers = move_providers(&plan);
    missing_tools::annotate_export(tx, agent, &plan, &mut providers)?;
    let mut header = MoveHeader {
        format: options.format.into(),
        agent_id: agent.into(),
        cut_id: cut.into(),
        origin_machine_id,
        providers,
        generation: identity.generation,
        project_id: match home {
            MoveHome::Project(id) => Some(id.into()),
            MoveHome::Workspace(_) => None,
        },
        workspace_id: match home {
            MoveHome::Project(_) => None,
            MoveHome::Workspace(id) => Some(id.into()),
        },
        runner_module,
        harness,
        native_session,
        residence_epoch,
        residence_address,
        entorhinal_epoch,
        inbox_cutoff,
        inbox_hold_started_at_ms: None,
        frozen_at_ms: None,
        counts: Default::default(),
        rooms_told: None,
        head_scope: None,
        chat_switches: Vec::new(),
        accepted_handoffs: Default::default(),
        peer_messages: Vec::new(),
        ask_extras: Default::default(),
        tools_chosen: None,
    };
    if header.carries_configuration() {
        let current = ChatName {
            runner_module: header.runner_module.clone(),
            harness: header.harness.clone(),
            session: header.native_session.clone(),
        };
        header.chat_switches = match chat_switches::export(tx, agent, current)? {
            Ok(switches) => switches,
            Err(reason) => return Ok(NotExportable(reason)),
        };
        header.rooms_told = Some(rooms::told(tx, agent)?);
        header.head_scope = crate::session_scope::live_head_scope(tx, agent)?;
        header.frozen_at_ms = apply::waiting_default::waits(tx, agent)?.then_some(now);
        header.accepted_handoffs = accepted_handoffs::export(tx, agent, now)?;
    }
    let members = match membership::select(tx, &header)? {
        Ok(members) => members,
        Err(reason) => return Ok(Busy(reason)),
    };
    for (table, _) in &members {
        *header.counts.entry((*table).into()).or_default() += 1;
    }
    if header.carries_configuration() {
        header.peer_messages = waiting_messages::export(tx, agent, &members)?;
        let asks = members
            .iter()
            .filter(|(table, _)| *table == "ask_requests")
            .map(|(_, key)| key.as_str());
        header.ask_extras = ask_extras::export(tx, asks)?;
        if header.counts.contains_key("agent_configuration") {
            header.tools_chosen = tx.query_row(
                "SELECT tools_chosen FROM agent_configuration WHERE agent_id=?1",
                [agent],
                |row| row.get(0),
            )?;
        }
    }
    if header.counts.contains_key("inbox_item")
        && tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM inbox_item WHERE target_kind='head' AND target_id=?1
           AND state='pending' AND expires_at_ms IS NOT NULL)",
            [agent],
            |r| r.get::<_, bool>(0),
        )?
    {
        header.inbox_hold_started_at_ms = Some(
            crate::inbox::move_hold_started_at(tx, &crate::inbox::InboxTarget::Head(agent.into()))?
                .unwrap_or(now),
        );
    }
    if !crate::catalog_use::drain_for_freeze(tx, agent, cut, entorhinal_epoch, now)? {
        return Ok(Busy("catalog_use_pending"));
    }
    crate::inbox::establish_agent_move_hold(tx, agent, now)?;
    tx.execute("INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,prepare_json,header_json,last_request_at_ms) VALUES(?1,?2,?3,'none',?4,?5,?6)",
        params![cut,agent,refs.to_string(),request.to_string(),serde_json::to_string(&header).map_err(json_error)?,now])?;
    tx.execute(
        "INSERT INTO agent_move_freeze VALUES(?1,?2,?3,?4)",
        params![agent, cut, inbox_cutoff, entorhinal_epoch],
    )?;
    for (ordinal, (table, key)) in members.iter().enumerate() {
        tx.execute(
            "INSERT INTO agent_move_member(cut_id,table_name,row_key,ordinal) VALUES(?1,?2,?3,?4)",
            params![cut, table, key, crate::sql_int::bind(ordinal)?],
        )?;
    }
    Ok(Frozen(Box::new(header)))
}

impl AlfonsoCoreStore {
    pub fn begin_agent_move(
        &self,
        agent: &str,
        cut: &str,
        refs: &Value,
        request: &Value,
        now: i64,
    ) -> Result<PrepareSource, CoreStoreError> {
        let rules = (WRITE_FORMAT, SealedParts::Refuse);
        self.begin_agent_move_in_format(agent, cut, refs, request, now, rules)
    }

    /// `begin_agent_move` while Agents and Projects takes sealed parts: a chat
    /// that has some moves once that module confirmed exactly today's list.
    pub fn begin_agent_move_with_registered_parts(
        &self,
        agent: &str,
        cut: &str,
        refs: &Value,
        request: &Value,
        now: i64,
    ) -> Result<PrepareSource, CoreStoreError> {
        let rules = (WRITE_FORMAT, SealedParts::IfRegistered);
        self.begin_agent_move_in_format(agent, cut, refs, request, now, rules)
    }

    /// `begin_agent_move` without the refusal of a chat whose older messages are
    /// in sealed parts, so that tests can move one.
    #[cfg(any(test, feature = "test-support"))]
    pub fn begin_agent_move_with_sealed_parts(
        &self,
        agent: &str,
        cut: &str,
        refs: &Value,
        request: &Value,
        now: i64,
    ) -> Result<PrepareSource, CoreStoreError> {
        self.begin_agent_move_in_format(
            agent,
            cut,
            refs,
            request,
            now,
            (WRITE_FORMAT, SealedParts::Ignore),
        )
    }

    #[cfg(feature = "test-support")]
    pub fn begin_agent_move_in_older_format(
        &self,
        agent: &str,
        cut: &str,
        refs: &Value,
        request: &Value,
        now: i64,
        format: &'static str,
    ) -> Result<PrepareSource, CoreStoreError> {
        self.begin_agent_move_in_format(
            agent,
            cut,
            refs,
            request,
            now,
            (format, SealedParts::Refuse),
        )
    }

    fn begin_agent_move_in_format(
        &self,
        agent: &str,
        cut: &str,
        refs: &Value,
        request: &Value,
        now: i64,
        (format, sealed_parts): (&'static str, SealedParts),
    ) -> Result<PrepareSource, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let answering = self
                .move_answers
                .lock()
                .expect("move answers poisoned")
                .contains_key(agent);
            let result = begin(
                &tx,
                agent,
                cut,
                refs,
                request,
                now,
                SourceOptions {
                    format,
                    answering,
                    sealed_parts,
                },
            )?;
            tx.commit()?;
            Ok(result)
        })
    }

    pub fn agent_move_busy(&self, agent: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            Ok(self
                .move_answers
                .lock()
                .expect("move answers poisoned")
                .contains_key(agent)
                || busy(c, agent)?)
        })
    }

    /// A pause that can be cancelled must not hide a different obstacle to prepare.
    pub fn agent_move_pause_blocker(
        &self,
        agent: &str,
    ) -> Result<Option<&'static str>, CoreStoreError> {
        self.with_read(|c| {
            let reason = if crate::runner_head::switch_harness::switch_is_open(c, agent)? {
                Some("harness_switch")
            } else if reserved(c, agent)? {
                Some("incoming_move")
            } else if crate::catalog_reconcile::hire_in_progress(c, agent)?
                || proposals::decline_untold(c, agent)?
            {
                Some("hire_in_progress")
            } else if active_cut(c, agent)?.is_some()
                || crate::catalog_use::freezing_cut(c, agent)?.is_some()
            {
                Some("another_cut")
            } else if c.query_row(
                "SELECT EXISTS(SELECT 1 FROM residence_flip WHERE agent_id=?1
                 AND phase NOT IN ('completed','quarantined','failed'))",
                [agent],
                |r| r.get::<_, bool>(0),
            )? {
                Some("residence_flip")
            } else {
                None
            };
            Ok(reason)
        })
    }

    pub fn begin_move_sensitive_answer(&self, ask: &str) -> Result<MoveAnswer<'_>, CoreStoreError> {
        // An ask tied to a worker task cannot be carried by a head move. Check
        // its move restrictions on a read snapshot; there is no guard to install.
        let worker_ask = self.with_read(|c| {
            let worker_ask: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM ask_requests WHERE request_id=?1 AND task_id IS NOT NULL)",
                [ask],
                |row| row.get(0),
            )?;
            if worker_ask {
                ask_write(c, ask)?;
            }
            Ok(worker_ask)
        })?;
        if worker_ask {
            return Ok(MoveAnswer {
                store: self,
                agent: None,
            });
        }

        // Move preparation checks the guard count under the writer before it
        // freezes the head. Recheck the ask and install the guard under that lock.
        self.with_conn(|c| {
            ask_write(c, ask)?;
            let agent = membership::answering_agent(c, ask)?;
            if let Some(agent) = &agent {
                *self
                    .move_answers
                    .lock()
                    .expect("move answers poisoned")
                    .entry(agent.clone())
                    .or_default() += 1;
            }
            Ok(MoveAnswer { store: self, agent })
        })
    }

    pub fn agent_move_cut(&self, cut: &str) -> Result<Option<SourceCut>, CoreStoreError> {
        self.with_read(|c| load_cut(c, cut))
    }

    pub fn replaced_computer_move_status(
        &self,
        cut: &str,
    ) -> Result<Option<&'static str>, CoreStoreError> {
        self.with_read(|c| {
            if release::released(c, cut)? {
                return Ok(Some("released"));
            }
            if c.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent_move_incoming WHERE cut_id=?1)",
                [cut],
                |r| r.get(0),
            )? {
                return Ok(Some("arriving"));
            }
            Ok(load_cut(c, cut)?.and_then(|row| (row.step == "aborted").then_some("cancelled")))
        })
    }

    pub fn agent_move_snapshot(
        &self,
        header: &MoveHeader,
    ) -> Result<Option<MoveSnapshot>, CoreStoreError> {
        self.with_read(|c| {
            if active_cut(c, &header.agent_id)?.as_deref() != Some(&header.cut_id) {
                return Ok(None);
            }
            membership::snapshot(c, &header.cut_id).map(Some)
        })
    }

    pub fn agent_move_reply(
        &self,
        cut: &str,
        op: &str,
    ) -> Result<Option<(Value, Value)>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT request_json,reply_json FROM agent_move_reply WHERE cut_id=?1 AND op=?2",
                [cut, op],
                |r| {
                    Ok((
                        serde_json::from_str(&r.get::<_, String>(0)?).map_err(json_error)?,
                        serde_json::from_str(&r.get::<_, String>(1)?).map_err(json_error)?,
                    ))
                },
            )
            .optional()
        })
    }

    pub fn touch_agent_move(&self, cut: &str, now: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|c| { c.execute("UPDATE agent_move_cut SET last_request_at_ms=max(last_request_at_ms,?2) WHERE cut_id=?1", params![cut,now])?; Ok(()) })
    }

    /// Why this computer's data for `agent` has advanced past `cut`, or `None`
    /// when the cut still describes it. A leftover head binding (see
    /// `leftover::is_leftover`) alone does not count: an incoming move replaces it.
    pub fn agent_move_advanced(
        &self,
        agent: &str,
        cut: &str,
    ) -> Result<Option<MoveAdvanced>, CoreStoreError> {
        self.with_read(|c| {
            let freeze = active_cut(c, agent)?;
            if freeze.as_deref() == Some(cut)
                || incoming::active(c, agent)?.as_deref() == Some(cut) { return Ok(None); }
            if freeze.is_some() { return Ok(Some(MoveAdvanced::MovingFromHere)); }
            let held: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM runner_head_binding WHERE agent_id=?1
                    AND NOT EXISTS(SELECT 1 FROM agent_move_tombstone WHERE agent_id=?1 AND archive_id IS NOT NULL))
                OR EXISTS(SELECT 1 FROM agent_residence r JOIN machine_binding m ON m.machine_id=r.residence_machine_id
                    WHERE r.agent_id=?1 AND m.binding_kind='local')", [agent], |r| r.get(0))?;
            Ok((held && !leftover::is_leftover(c, agent, cut)?).then_some(MoveAdvanced::HeldHere))
        })
    }

    pub fn agent_move_header(&self, cut: &str) -> Result<Option<MoveHeader>, CoreStoreError> {
        self.with_read(|c| c.query_row("SELECT header_json FROM agent_move_cut WHERE cut_id=?1 AND header_json IS NOT NULL", [cut], |r| {
            serde_json::from_str(&r.get::<_, String>(0)?).map_err(json_error)
        }).optional())
    }

    pub fn finish_move_export(
        &self,
        cut: &str,
        request: &Value,
        reply: &Value,
        owner: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let Some(state) = load_cut(&tx, cut)? else {
                return Ok(false);
            };
            if active_cut(&tx, &state.agent_id)?.as_deref() != Some(cut) {
                return Ok(false);
            }
            if tx.execute(
                "UPDATE agent_move_cut SET step='exported' WHERE cut_id=?1 AND step='prepared'",
                [cut],
            )? != 0
            {
                source_scope::retire(&tx, cut, owner, now)?;
                crate::mail_notice::retire_moving(&tx, &state.agent_id, now)?;
                record_reply(&tx, cut, "agent_data.export", request, reply)?;
            }
            tx.commit()?;
            Ok(true)
        })
    }

    pub fn abort_agent_move(
        &self,
        agent: &str,
        cut: &str,
        refs: &Value,
        request: &Value,
        reply: &Value,
        now: i64,
        confirmed_scope: Option<&MoveScopeStamp>,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(
                c,
                TransactionBehavior::Immediate,
            )?;
            let source = active_cut(&tx, agent)?;
            let draining = crate::catalog_use::freezing_cut(&tx, agent)?;
            if release::released(&tx, cut)?
                || source.as_deref().is_some_and(|active| active != cut)
                || draining.as_deref().is_some_and(|active| active != cut)
                || incoming::active(&tx, agent)?.is_some_and(|active| active != cut)
                || !source_scope::can_thaw(&tx, cut, confirmed_scope)?
                || !incoming::abort(&tx, cut)?
            {
                return Ok(false);
            }
            tx.execute(
                "INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms)
                VALUES(?1,?2,?3,'aborted',?4) ON CONFLICT(cut_id) DO UPDATE SET step='aborted'",
                params![cut, agent, refs.to_string(), now],
            )?;
            clear_source_staging(&tx, agent, cut, now)?;
            if (source.is_some() || draining.is_some())
                && !reserved(&tx, agent)?
                && destination(&tx, agent)?.is_none()
            {
                self.reconcile_catalog_move(&tx, agent, now)?;
                crate::catalog_use::await_abort_residence(&tx, agent)?;
            }
            record_reply(&tx, cut, "agent_data.abort", request, reply)?;
            tx.commit()?;
            Ok(true)
        })
    }
}

fn clear_source_staging(
    c: &Transaction<'_>,
    agent: &str,
    cut: &str,
    now: i64,
) -> rusqlite::Result<()> {
    c.execute("DELETE FROM catalog_use_freezing WHERE cut_id=?1", [cut])?;
    c.execute(
        "DELETE FROM agent_move_prepare_checkpoint WHERE cut_id=?1",
        [cut],
    )?;
    c.execute("DELETE FROM agent_move_member WHERE cut_id=?1", [cut])?;
    waiting_messages::forget(c, cut)?;
    crate::ask::slept_countdown::settle_frozen_countdowns(c, cut)?;
    if c.execute("DELETE FROM agent_move_freeze WHERE cut_id=?1", [cut])? != 0
        && !crate::runner_head::follow_newest::holds_delivery_in(c, agent)?
    {
        clear_move_claim(c, agent, now)?;
    }
    Ok(())
}

fn clear_move_claim(tx: &Transaction<'_>, agent: &str, now: i64) -> rusqlite::Result<()> {
    crate::AlfonsoCoreStore::inbox_dnd_clear_for_tx(
        tx,
        &crate::inbox::DndLayerKey::MoveHold(agent.into()),
        now,
        crate::inbox::MoveHoldOwner::Move,
    )?;
    Ok(())
}

fn record_reply(
    tx: &Connection,
    cut: &str,
    op: &str,
    request: &Value,
    reply: &Value,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO agent_move_reply VALUES(?1,?2,?3,?4) ON CONFLICT(cut_id,op) DO NOTHING",
        params![cut, op, request.to_string(), reply.to_string()],
    )?;
    Ok(())
}
