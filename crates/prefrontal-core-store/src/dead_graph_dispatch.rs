//! Narrow authority notes for the settled-work-graph recovery pass.
//!
//! The predicate remains in `work_graph.rs`, where graph revisions and item status
//! are owned. It must never infer terminality from age or caller-directory state.
