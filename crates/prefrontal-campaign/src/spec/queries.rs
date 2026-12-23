//! Specification-pipeline read entry points.

use serde_json::Value;

use prefrontal_base::op_error::ManagerOpError;

use super::{Spec, SpecQuerySeam};

impl Spec {
    /// Preserve the established `athena.spec_status` response through the
    /// specification query boundary.
    pub fn status<C>(&self, context: &C, params: Value) -> Result<Value, ManagerOpError>
    where
        C: SpecQuerySeam,
    {
        context.spec_status_query(params)
    }
}
