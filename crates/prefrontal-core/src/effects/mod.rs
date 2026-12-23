//! The durable effect-intent log: at-most-once dispatch decisions, and the
//! bookkeeping that settles an intent after a reconnect or a restart.

pub mod dispatch;
pub mod reconcile;
pub mod store;
pub mod types;

pub use dispatch::{decide_settle, DispatchOutcome, EpochMirror, SettleDecision};
pub use reconcile::{
    decide_reconcile, is_wake_effect_type, ReconcileAction, ReconcileBackoff, ReconcileProbe,
    CREATE_INDETERMINATE, RECONCILE_EXHAUSTED, UNDELIVERED_RECONCILE_EXHAUSTED, WAKE_EFFECT_TYPES,
};
pub use store::{EffectStore, EffectStoreError, EffectStoreResult, RecordOutcome, SettleOutcome};
pub use types::{
    intent_routes_through_pi_plugin, is_pi_plugin_owner, EffectIntent, EffectStatus, IntentOutcome,
    RecordIntentInput, PI_PLUGIN_OWNER_PREFIX, PI_PLUGIN_TRANSPORT,
};
