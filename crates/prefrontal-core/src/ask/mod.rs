//! ask: the unified escalation primitive (fourth prefrontal-core domain): one
//! durable record subsumes parent-asks (mason blocking on its task-giver) and
//! user-asks (the head escalating a structured decision, non-blocking). The store,
//! the pure default_on_silence math, AND the delivery side (answer wakes,
//! proceed-on-default, presence/idle + quiet-hours gates) all live module-side;
//! the plugin keeps only the blocking-promise coordinator for parent asks.

pub mod autonomy;
pub mod form;
pub mod silence_policy;
pub mod store;
pub mod types;

pub use autonomy::{
    parse_autonomy_preset, resolve_autonomy, validate_silence_constants, AutonomyConfig,
    AutonomyGuarantee, AutonomyPreset, SilenceConstants, DEFAULT_SILENCE_CONSTANTS, NO_AUTONOMY,
};
pub use silence_policy::{compute_silence_policy, SilenceMode, SilencePolicy, SilencePolicyInput};
pub use store::{AskStore, AskStoreError, AskStoreResult};
pub use types::{
    AskAnswerKind, AskOption, AskRecipientKind, AskRequest, AskSilencePolicy, AskUrgency,
    PersistAnswerResult, RecordAskInput, ResolveUserAskResult, SilencePolicyMode,
};
