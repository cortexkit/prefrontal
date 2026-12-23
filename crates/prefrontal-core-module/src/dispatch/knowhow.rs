use super::*;

pub fn operations() -> Vec<ManagementOperation> {
    crate::knowhow::operations()
}

pub fn dispatch(
    op_name: &str,
    params: Value,
    route_project_root: Option<&Path>,
) -> Result<Value, OpError> {
    crate::knowhow::dispatch(op_name, params, route_project_root).map_err(invalid)
}
