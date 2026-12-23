//! Operator route admission for on-demand filesystem operations.

use super::{error_outcome, operator_app_authority, result_outcome, HandlerOutcome, RouteContext};
use prefrontal_base::{
    folder_browse,
    op_error::ManagerOpError,
    operator_file::{self, FileRangeError},
};
use serde_json::Value;
use subc_client_rs::RequestCtx;
use subc_protocol::manifest::ManagementOperation;

pub(super) fn handles(method: &str) -> bool {
    method == folder_browse::OP || operator_file::handles(method)
}

pub(super) fn operations() -> impl Iterator<Item = ManagementOperation> {
    operator_file::operations()
        .into_iter()
        .chain(std::iter::once(folder_browse::operation()))
}

pub(super) async fn dispatch(
    ctx: &RequestCtx,
    method: String,
    params: Value,
    route: Option<&RouteContext>,
) -> HandlerOutcome {
    if method == operator_file::OP_READ_RANGE {
        return match dispatch_operator_file_range(params, route).await {
            Ok(bytes) => {
                ctx.mark_binary_reply();
                HandlerOutcome::Response(bytes)
            }
            Err(error) => range_error_outcome(error),
        };
    }
    match dispatch_operator_file(&method, params, route).await {
        Ok(reply) => result_outcome(reply),
        Err(error) => error_outcome(error.code, error.message),
    }
}

fn range_error_outcome(error: FileRangeError) -> HandlerOutcome {
    match error.detail {
        Some(detail) => HandlerOutcome::ErrorWithDetail {
            code: error.code.to_owned(),
            message: error.message,
            detail,
        },
        None => error_outcome(error.code, error.message),
    }
}

pub(super) async fn dispatch_operator_file_range(
    params: Value,
    route: Option<&RouteContext>,
) -> Result<Vec<u8>, FileRangeError> {
    let operator = operator_app_authority::operator_app(route);
    // Hashing a file on a digest-cache miss and reading a MiB range can block the
    // async worker.
    tokio::task::spawn_blocking(move || operator_file::dispatch_read_range(params, operator))
        .await
        .map_err(|error| FileRangeError {
            code: "executor_error",
            message: format!("operator file worker failed: {error}"),
            detail: None,
        })?
}

pub(super) async fn dispatch_operator_file(
    method: &str,
    params: Value,
    route: Option<&RouteContext>,
) -> Result<Value, ManagerOpError> {
    let browse = method == folder_browse::OP;
    if browse && !operator_app_authority::desktop_app(route) {
        return Err(ManagerOpError {
            code: "operator_carrier_required",
            message:
                "Only the desktop app on this computer or a paired desktop may browse folders."
                    .into(),
        });
    }
    let operator = operator_app_authority::operator_app(route);
    let method = method.to_owned();
    // Filesystem lookups and directory scans can block the async worker.
    tokio::task::spawn_blocking(move || {
        if browse {
            folder_browse::dispatch(params)
        } else {
            operator_file::dispatch(&method, params, operator)
        }
    })
    .await
    .map_err(|error| ManagerOpError {
        code: "executor_error",
        message: if browse {
            "Prefrontal couldn't finish reading the folder; try again.".into()
        } else {
            format!("operator file worker failed: {error}")
        },
    })?
}
