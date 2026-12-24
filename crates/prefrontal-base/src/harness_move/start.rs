//! Starting a switch from the app: choose its kind, then open its row.
//!
//! The list of harnesses a chat can go to asks for the same choice, so it can't
//! announce another kind of switch than the start then makes.

use prefrontal_core_store::{
    runner_head::{
        switch_harness::{StartSwitch, SwitchHistory},
        RunnerHeadBinding,
    },
    AlfonsoCoreStore, CoreStoreError,
};
use serde_json::Value;

use super::{
    ports::{CallFailure, SealedStores},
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
        let to = shared
            .sealed_runner(runner_module(harness))
            .sealed_stores(runner_module(harness), harness)
            .await
            .map_err(StartRefusal::DeclarationUnread)?;
        let stored = shared.store.runner_head_sealed_parts(&source.agent_id)?;
        choose_history(HistoryFacts {
            stored_parts: stored.as_deref(),
            runner_requires_parts: stored.as_ref().is_none_or(Vec::is_empty)
                && shared.store.runner_head_chat_depends_on_parts(source)?,
            source: declared.stores.as_ref(),
            destination: to.as_ref(),
            compaction_provider: declared.compaction_provider,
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
