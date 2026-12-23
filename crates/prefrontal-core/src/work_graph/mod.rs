//! work-graph: the typed work-item + dependency graph (first prefrontal-core domain).
//!
//! The orchestration layer ABOVE execution: typed work-items + typed dependency
//! edges, where hierarchy/sequence/fan-out emerge from the graph. A leaf's
//! executions are background-tasks linked by id (the execution engine stays
//! separate).

pub mod store;
pub mod types;

pub use store::{ChildRollup, WorkGraphStore, WorkGraphStoreError, WorkGraphStoreResult};
pub use types::{
    ClaimResult, CreateWorkItemInput, WorkItemDepRecord, WorkItemDepType, WorkItemRecord,
    WorkItemStatus, WorkItemType,
};
