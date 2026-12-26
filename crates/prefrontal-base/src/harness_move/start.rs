//! Starting a switch from the app: choose its kind, then open its row.
//!
//! The list of harnesses a chat can go to asks for the same choice, so it can't
//! announce another kind of switch than the start then makes.

use cortexkit_role_llm_runner::sealed::missing_format;
use prefrontal_core_store::{
    runner_head::{
        switch_harness::{StartSwitch, SwitchHistory},
        RunnerHeadBinding,
    },
    AlfonsoCoreStore, CoreStoreError,
};
use serde_json::Value;
use tokio::sync::OnceCell;

use super::{
    ports::{CallFailure, CallResult, Formats, SealedStores},
    sealed::{choose_history, HistoryFacts, HistoryRefusal},
    DriverRegistry,
};

pub struct NewSwitch<'a> {
    pub id: &'a str,
    pub source: &'a RunnerHeadBinding,
    pub harness: &'a str,
    pub model: &'a Value,
}

#[derive(Debug)]
pub enum StartRefusal {
    History(HistoryRefusal),
    /// A module didn't say whether it can seal. Unknown isn't "no": taken for
    /// one, it would start the slow copy only because a module was restarting.
    DeclarationUnread(CallFailure),
    Store(CoreStoreError),
}

impl From<CoreStoreError> for StartRefusal {
    fn from(error: CoreStoreError) -> Self {
        Self::Store(error)
    }
}

/// The module that runs a harness.
pub fn runner_module(harness: &str) -> &'static str {
    if harness == "broca" {
        "broca"
    } else {
        "thalamus-harness"
    }
}

/// The pairs whose whole chat a runner can translate into the new harness.
///
/// A copy of a Claude Code chat gives its calls new keys in Model Runner, and the
/// apps find what the Fonso said to the person by the old ones. That pair waits
/// for the move that leaves the older messages in place.
pub fn copy_can_move(source: &RunnerHeadBinding, harness: &str) -> bool {
    source.runner_module == "thalamus-harness"
        && match source.harness.as_str() {
            "opencode2" => harness != "pi",
            "claude-code" => !matches!(harness, "pi" | "broca"),
            _ => false,
        }
}

/// The name people see for a harness.
pub fn harness_title(harness: &str) -> &str {
    match harness {
        "opencode2" => "OpenCode 2",
        "claude-code" => "Claude Code",
        "antigravity" => "Antigravity",
        "pi" => "Pi",
        "broca" => "Model Runner",
        other => other,
    }
}

/// Open the row of a switch whose kind was chosen. The caller signals the
/// driver once this answers with a row.
pub fn open_switch(
    store: &AlfonsoCoreStore,
    new: &NewSwitch<'_>,
    history: SwitchHistory,
    now: i64,
) -> Result<StartSwitch, CoreStoreError> {
    let agent = &new.source.agent_id;
    let source = Some(new.source);
    match history {
        SwitchHistory::Copy => {
            store.start_app_runner_head_switch(new.id, agent, source, new.harness, new.model, now)
        }
        SwitchHistory::Sealed => store.start_sealed_runner_head_switch(
            new.id,
            agent,
            source,
            new.harness,
            new.model,
            now,
        ),
    }
}

/// What the modules around the old chat declare. It is the same for every
/// harness the chat could go to.
pub struct SourceDeclarations {
    stores: Option<SealedStores>,
    compaction_provider: bool,
    /// The record formats the chat needs. They are read when the first harness
    /// of another module asks for them, and that answer, also a failed one,
    /// serves every other harness.
    needed_formats: OnceCell<CallResult<Option<Formats>>>,
}

impl DriverRegistry {
    pub async fn source_declarations(
        &self,
        source: &RunnerHeadBinding,
    ) -> Result<SourceDeclarations, StartRefusal> {
        let shared = self.shared();
        let (stores, compaction_provider) = tokio::try_join!(
            shared
                .sealed_runner(&source.runner_module)
                .sealed_stores(&source.runner_module, &source.harness),
            shared.mc.follows_sealed_history(),
        )
        .map_err(StartRefusal::DeclarationUnread)?;
        Ok(SourceDeclarations {
            stores,
            compaction_provider,
            needed_formats: OnceCell::new(),
        })
    }

    /// Decide how the chat's history would move to `harness`. This only reads.
    pub async fn choose(
        &self,
        source: &RunnerHeadBinding,
        declared: &SourceDeclarations,
        harness: &str,
    ) -> Result<SwitchHistory, StartRefusal> {
        let shared = self.shared();
        let module = runner_module(harness);
        let to = shared
            .sealed_runner(module)
            .sealed_stores(module, harness)
            .await
            .map_err(StartRefusal::DeclarationUnread)?;
        // One module is the same program on both sides: it reads what it wrote.
        let missing = match (&declared.stores, &to) {
            (Some(_), Some(to)) if source.runner_module != module => {
                let needed = declared
                    .needed_formats
                    .get_or_init(|| {
                        shared
                            .sealed_runner(&source.runner_module)
                            .needed_formats(source)
                    })
                    .await
                    .as_ref()
                    .map_err(|failure| StartRefusal::DeclarationUnread(failure.clone()))?;
                missing_format(needed.as_ref(), to.formats.as_ref()).err()
            }
            _ => None,
        };
        if let Some(missing) = &missing {
            tracing::info!(
                agent_id = source.agent_id,
                harness,
                %missing,
                "the harness can't be shown to read this chat's messages"
            );
        }
        let stored = shared.store.runner_head_sealed_parts(&source.agent_id)?;
        choose_history(HistoryFacts {
            stored_parts: stored.as_deref(),
            runner_requires_parts: stored.as_ref().is_none_or(Vec::is_empty)
                && shared.store.runner_head_chat_depends_on_parts(source)?,
            source: declared.stores.as_ref(),
            destination: to.as_ref(),
            missing_format: missing.as_ref(),
            compaction_provider: declared.compaction_provider,
            can_copy: copy_can_move(source, harness),
        })
        .map_err(StartRefusal::History)
    }

    /// Decide how the chat's history moves, open the switch and start its
    /// driver. Nothing is frozen or held when this refuses.
    pub async fn start_switch(&self, new: NewSwitch<'_>) -> Result<StartSwitch, StartRefusal> {
        let declared = self.source_declarations(new.source).await?;
        let history = self.choose(new.source, &declared, new.harness).await?;
        let shared = self.shared();
        let started = open_switch(&shared.store, &new, history, shared.now())?;
        match &started {
            StartSwitch::Held | StartSwitch::Sealing => self.signal(new.id),
            StartSwitch::AlreadyHeld(id) => self.signal(id),
            StartSwitch::Busy(_) | StartSwitch::DependsOnParts | StartSwitch::NoSource => {}
        }
        Ok(started)
    }
}
