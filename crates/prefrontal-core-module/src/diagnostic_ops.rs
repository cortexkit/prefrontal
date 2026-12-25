//! Operations that drive internal state directly, for the end-to-end tests only.
//!
//! `diagnostics_enabled` decides whether they run, and only builds with the
//! `test-support` feature advertise them. So a release build neither lists nor
//! runs them.

use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

pub const OPERATIONS: [(&str, ManagementOperationKind); 10] = [
    ("manager.status", ManagementOperationKind::Query),
    ("manager.task_state", ManagementOperationKind::Query),
    ("manager.gate_eval", ManagementOperationKind::Mutate),
    ("manager.run_sweep", ManagementOperationKind::Mutate),
    ("manager.run_inbox_pass", ManagementOperationKind::Mutate),
    ("manager.force_state", ManagementOperationKind::Mutate),
    ("manager.get_intent", ManagementOperationKind::Query),
    ("evidence.open_gather", ManagementOperationKind::Mutate),
    ("evidence.close_gather", ManagementOperationKind::Mutate),
    ("evidence.get_gather", ManagementOperationKind::Query),
];

pub fn handles(method: &str) -> bool {
    OPERATIONS.iter().any(|(name, _)| *name == method)
}

pub fn advertised_operations() -> impl Iterator<Item = ManagementOperation> {
    OPERATIONS
        .into_iter()
        .filter(|_| cfg!(any(test, feature = "test-support")))
        .map(|(name, kind)| ManagementOperation {
            name: name.into(),
            kind,
            description: None,
        })
}
