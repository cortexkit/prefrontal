use std::sync::{Mutex, MutexGuard};

use crate::catalog_consumer::store_error;
use crate::catalog_generation::CatalogRefusal;
use crate::persona::revision::CatalogRevisionPin;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::Deserialize;
pub(crate) const ROLLBACK_OWNED: &str =
    "These agents run a catalog persona (`detail.agents`), so rollback can't move them. Change or remove their catalog persona instead. Nothing was rolled back.";
static CATALOG_COMMIT: Mutex<()> = Mutex::new(());

/// Serializes catalog row and pointer writes, local pointer ownership checks,
/// and the reference scan and unlinks for retired objects. Never held over an await.
pub(crate) fn commit_lock() -> MutexGuard<'static, ()> {
    CATALOG_COMMIT
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub(crate) fn revision_pin(
    store: &AlfonsoCoreStore,
    hash: &str,
) -> Result<Option<CatalogRevisionPin>, CatalogRefusal> {
    #[derive(Deserialize)]
    struct PinField {
        catalog_pin: Option<CatalogRevisionPin>,
    }
    let row = store
        .persona_revision(hash)
        .map_err(store_error)?
        .ok_or_else(|| store_error("active persona revision is missing"))?;
    let field: PinField = serde_json::from_str(&row.payload_json).map_err(store_error)?;
    Ok(field.catalog_pin)
}
