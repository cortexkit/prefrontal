use super::package::CheckedRole;
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Default)]
pub(super) struct References {
    pub(super) roles: BTreeMap<String, Arc<CheckedRole>>,
}
