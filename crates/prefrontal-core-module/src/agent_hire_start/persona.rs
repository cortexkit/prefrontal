use prefrontal_core_store::hire_request::{HireFailure, HireRequest};

use crate::manager_runtime::ManagerRuntime;

/// The persona that the hire was approved with is gone, or another version or
/// install took its place. Trying again can't bring it back, so the code isn't
/// one of the retryable ones in `HireReply::is_retryable`.
pub(super) fn persona_retracted(package: &str) -> HireFailure {
    HireFailure {
        code: "persona_retracted".into(),
        detail: Some(format!(
            "Its persona {package} was removed or changed before it could start."
        )),
    }
}

impl ManagerRuntime {
    /// Refuse to go on once the catalog replaced the hire's persona with the
    /// default one. The person approved that persona's instructions and tools,
    /// not the default's.
    pub(super) fn require_hire_persona(
        &self,
        request: &HireRequest,
        fallback: &'static str,
    ) -> Result<(), HireFailure> {
        match self.store.replaced_hire_persona(&request.request_key) {
            Ok(None) => Ok(()),
            Ok(Some(package)) => Err(persona_retracted(&package)),
            Err(error) => {
                tracing::warn!(%error, "could not check the hire's persona");
                Err(fallback.into())
            }
        }
    }
}
