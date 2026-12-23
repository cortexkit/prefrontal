//! Consult-owned query entry points.

use serde_json::Value;

use prefrontal_base::op_error::ManagerOpError;

use super::{Consult, ConsultQuerySeam};

impl Consult {
    /// Preserve the established list response through the consult query boundary.
    pub fn list_query(
        &self,
        context: &dyn ConsultQuerySeam,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        context.list_consults_query(params)
    }

    /// Preserve the established detail response through the consult query boundary.
    pub fn get_query(
        &self,
        context: &dyn ConsultQuerySeam,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        context.get_consult_query(params)
    }
}
