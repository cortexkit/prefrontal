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
    ports::{CallFailure, CallResult, ChatSealing, SealedStores},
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
    /// A module didn't say whether it can seal. It may still be starting.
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

pub use prefrontal_core::harness::harness_title;

/// Open the row of a sealed switch. The caller signals the driver once this
/// answers with a row.
pub fn open_switch(
    store: &AlfonsoCoreStore,
    new: &NewSwitch<'_>,
    now: i64,
) -> Result<StartSwitch, CoreStoreError> {
    store.start_sealed_runner_head_switch(
        new.id,
        &new.source.agent_id,
        Some(new.source),
        new.harness,
        new.model,
        now,
    )
}

/// What the modules around the old chat declare. It is the same for every
/// harness the chat could go to.
pub struct SourceDeclarations {
    stores: Option<SealedStores>,
    compaction_provider: bool,
    /// What the chat's runner says about its older messages. It is read for the first
    /// harness, and that answer, also a failed one, serves every other harness.
    chat: OnceCell<CallResult<ChatSealing>>,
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
            chat: OnceCell::new(),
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
        let chat = if declared.stores.is_some() && to.is_some() {
            Some(
                declared
                    .chat
                    .get_or_init(|| {
                        shared
                            .sealed_runner(&source.runner_module)
                            .chat_sealing(source)
                    })
                    .await,
            )
        } else {
            None
        };
        let blocked = chat
            .and_then(|chat| chat.as_ref().ok())
            .and_then(|chat| chat.blocked.as_deref());
        // One module is the same program on both sides: it reads what it wrote.
        let missing = match (chat, &to) {
            (Some(chat), Some(to)) if source.runner_module != module => {
                let needed = chat
                    .as_ref()
                    .map_err(|failure| StartRefusal::DeclarationUnread(failure.clone()))?;
                missing_format(needed.formats.as_ref(), to.formats.as_ref()).err()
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
            source: declared.stores.as_ref(),
            destination: to.as_ref(),
            missing_format: missing.as_ref(),
            blocked,
            compaction_provider: declared.compaction_provider,
        })
        .map_err(StartRefusal::History)
    }

    /// Decide how the chat's history moves, open the switch and start its
    /// driver. Nothing is frozen or held when this refuses.
    pub async fn start_switch(&self, new: NewSwitch<'_>) -> Result<StartSwitch, StartRefusal> {
        let declared = self.source_declarations(new.source).await?;
        self.choose(new.source, &declared, new.harness).await?;
        let shared = self.shared();
        let started = open_switch(&shared.store, &new, shared.now())?;
        match &started {
            StartSwitch::Held | StartSwitch::Sealing => self.signal(new.id),
            StartSwitch::AlreadyHeld(id) => self.signal(id),
            StartSwitch::Busy(_) | StartSwitch::DependsOnParts | StartSwitch::NoSource => {}
        }
        Ok(started)
    }
}
