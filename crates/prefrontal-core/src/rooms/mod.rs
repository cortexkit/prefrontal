//! Rooms: durable multi-agent meeting state.

pub mod cadence;
pub mod folds;
pub mod store;
pub mod types;

pub use cadence::{
    addressing, deliverable_at, flush_deadline, fold_attachment, fold_flushes_on_its_own,
    ladder_step, mentions_everyone, Addressing, CadenceMember, CadencePolicy, CadencePost,
    FoldAttachment, LadderStep, QuietWindowEvaluator,
};
pub use folds::{
    fold_board, fold_lease_generation, fold_live_blocks, fold_net_presence, fold_open_poll,
    fold_raise_queue, fold_room_state, fold_stage_holder,
};
pub use store::{
    GrantStageOutcome, RoomMutationError, RoomMutationOutcome, RoomMutationResult, RoomStore,
    RoomStoreError, RoomStoreErrorCode, RoomStoreResult,
};
pub use types::*;
