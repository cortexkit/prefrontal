//! File metadata and raw-byte reads; the legacy base64 operations stay unchanged.

use super::{ask, invalid, OpError, RouteBindingSnapshot};
use crate::{
    artifact_routes, error_outcome, operator_app_authority, result_outcome, RouteContext,
    SharedStore,
};
use base64::Engine;
use prefrontal_core_module::artifacts_v2::{self, ARTIFACT_RANGE_MAX_BYTES};
use prefrontal_core_store::{ArtifactKind, ArtifactRecord, AskAttachment};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_client_rs::{HandlerOutcome, RequestCtx};
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};
use subc_protocol::Principal;

pub const OP_STAT: &str = "artifact.stat";
pub const OP_READ_RANGE: &str = "artifact.read_range";
pub const OPERATIONS: [(&str, ManagementOperationKind); 2] = [
    (OP_STAT, ManagementOperationKind::Query),
    (OP_READ_RANGE, ManagementOperationKind::Query),
];

pub fn handles(method: &str) -> bool {
    matches!(method, OP_STAT | OP_READ_RANGE)
}

pub fn operations() -> Vec<ManagementOperation> {
    OPERATIONS
        .iter()
        .map(|(name, kind)| ManagementOperation {
            name: (*name).to_string(),
            kind: kind.clone(),
            description: None,
        })
        .collect()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    artifact_id: Option<String>,
    #[serde(rename = "requestID")]
    request_id: Option<String>,
    index: Option<usize>,
    offset: Option<Value>,
    length: Option<Value>,
}

enum File {
    Artifact(ArtifactRecord),
    Inline(AskAttachment, Vec<u8>),
}

impl File {
    fn stat(&self, store: &SharedStore) -> Result<Value, OpError> {
        Ok(match self {
            Self::Artifact(record) => {
                let mut stat = json!({
                    "artifactId": record.artifact_id,
                    "size": record.byte_count.unwrap_or(0),
                    "sealed": record.sealed,
                    "mime": record.mime,
                    "title": record.title,
                });
                if record.sealed {
                    stat["sha256"] =
                        json!(artifacts_v2::sealed_sha256_cached(store, record).map_err(op_error)?);
                }
                stat
            }
            Self::Inline(attachment, bytes) => json!({
                "size": bytes.len(), "sealed": true,
                "sha256": format!("{:x}", Sha256::digest(bytes)),
                "mime": attachment.mime, "title": attachment.title,
            }),
        })
    }

    fn range(&self, offset: u64, length: u64) -> Result<Vec<u8>, OpError> {
        match self {
            Self::Artifact(record) => artifacts_v2::read_authorized_range(
                record,
                i64::try_from(offset).unwrap_or(i64::MAX),
                length as i64,
            )
            .map_err(op_error),
            Self::Inline(_, bytes) => {
                let start = usize::try_from(offset)
                    .unwrap_or(usize::MAX)
                    .min(bytes.len());
                let end = start.saturating_add(length as usize).min(bytes.len());
                Ok(bytes[start..end].to_vec())
            }
        }
    }
}

fn op_error(error: artifacts_v2::ArtifactOpError) -> OpError {
    OpError {
        detail: None,
        code: error.code,
        message: error.message,
        retry_after_ms: None,
    }
}

fn resolve(
    request: &Request,
    store: &SharedStore,
    principal: Option<&str>,
    binding: Option<&RouteBindingSnapshot>,
    caller_route: Option<&RouteContext>,
) -> Result<File, OpError> {
    let occipital = caller_route.is_some_and(|route| {
        route.scope.is_none()
            && matches!(&route.carrier, Some(Principal::Reserved { module_id }) if module_id == "occipital")
    });
    let module_reader = artifact_routes::head_module_reader(caller_route);
    let project_id = match binding {
        Some(binding) if binding.is_well_formed() => Some(binding.project_id.as_str()),
        Some(_) => {
            return Err(OpError {
                detail: None,
                code: "artifact_scope_unresolved",
                message: "the artifact route binding is malformed".into(),
                retry_after_ms: None,
            })
        }
        None => None,
    };
    let route = ask::ArtifactRoute {
        source_path: None,
        principal,
        project_id,
    };
    let record = if let Some(id) = &request.request_id {
        if occipital || module_reader.is_some() {
            return Err(OpError { detail: None, code: "artifact_identity_required",
            message: "This caller reads artifacts by artifactId only; ask attachments by requestID aren't open to it.".into(),
            retry_after_ms: None, });
        }
        // The person may read the files of a question that went to another Fonso, too. No app
        // was ever told `null` here, so unlike `ask.get` this needs no `with_recipient`.
        let operator = operator_app_authority::operator_route(caller_route);
        if request.artifact_id.is_none() {
            let index = request
                .index
                .ok_or_else(|| invalid("index must be a non-negative integer"))?;
            if let Some(attachment) = store
                .ask_attachment_content(id, index)
                .map_err(|error| super::store_err(error.to_string()))?
            {
                ask::authorize_inline_attachment(id, operator, true, Some(&route), store)?;
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(&attachment.content_b64)
                    .map_err(|error| super::store_err(error.to_string()))?;
                return Ok(File::Inline(attachment, bytes));
            }
        }
        let artifact_id =
            ask::attachment_artifact_id(id, request.artifact_id.as_deref(), request.index, store)?;
        ask::attachment_artifact_for_read(id, &artifact_id, operator, true, Some(&route), store)?.0
    } else {
        if request.index.is_some() {
            return Err(invalid("index requires requestID"));
        }
        let artifact_id = request
            .artifact_id
            .as_deref()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| invalid("artifactId or requestID and index is required"))?;
        // Occipital checks chat visibility and the say record's artifact reference.
        // Core only gives it the sealed-file subset of the cross-project read path.
        let allow_cross_project = occipital || operator_app_authority::operator_app(caller_route);
        let (caller, unresolved) = if allow_cross_project {
            (None, false)
        } else if let Some(route) = module_reader {
            let (caller, _) = artifact_routes::head_caller(store, route)
                .map_err(artifact_routes::read_refusal)?;
            (Some(caller), false)
        } else {
            let (caller, unresolved) =
                artifacts_v2::caller_from_route_for_read(store, principal, project_id)
                    .map_err(op_error)?;
            (Some(caller), unresolved)
        };
        artifacts_v2::authorized_reader_artifact(
            store,
            artifact_id,
            caller.as_ref(),
            allow_cross_project,
            unresolved,
        )
        .map_err(op_error)?
    };
    if record.kind != ArtifactKind::File {
        return Err(OpError {
            detail: None,
            code: "artifact_not_byte_backed",
            message: format!(
                "artifact {} is a link and has no readable bytes",
                record.artifact_id
            ),
            retry_after_ms: None,
        });
    }
    if occipital && !record.sealed {
        return Err(OpError { detail: None, code: "artifact_not_sealed",
        message: "This artifact isn't sealed yet, so its bytes can still change. Read it once it is sealed.".into(),
        retry_after_ms: None, });
    }
    Ok(File::Artifact(record))
}

pub fn dispatch(
    ctx: &RequestCtx,
    method: &str,
    mut params: Value,
    store: &SharedStore,
    principal: Option<&str>,
    binding: Option<&RouteBindingSnapshot>,
    caller_route: Option<&RouteContext>,
) -> HandlerOutcome {
    // Discard app identity and operator flags here. The transport already selected
    // the principal under its route policy; binding and operator flags are route-attested.
    if let Some(object) = params.as_object_mut() {
        for key in [
            "harness",
            "session",
            "sessionId",
            "callerDirectory",
            "callerSession",
            "callerOperatorAuthenticated",
        ] {
            object.remove(key);
        }
    }
    let request: Request = match serde_json::from_value(params) {
        Ok(request) => request,
        Err(error) => return error_outcome("invalid_request", error.to_string()),
    };
    let range = if method == OP_READ_RANGE {
        let (Some(offset), Some(length)) = (
            request.offset.as_ref().and_then(Value::as_u64),
            request.length.as_ref().and_then(Value::as_u64),
        ) else {
            return error_outcome(
                "artifact_range_invalid",
                "offset and length are required non-negative integers",
            );
        };
        if length > ARTIFACT_RANGE_MAX_BYTES as u64 {
            return HandlerOutcome::ErrorWithDetail {
                code: "range_too_large".into(),
                message: "length exceeds the maximum raw-byte range".into(),
                detail: json!({"maxLength": ARTIFACT_RANGE_MAX_BYTES}),
            };
        }
        if length == 0 {
            return error_outcome("artifact_range_invalid", "length must be positive");
        }
        Some((offset, length))
    } else {
        if request.offset.is_some() || request.length.is_some() {
            return error_outcome(
                "invalid_request",
                "artifact.stat does not accept offset or length",
            );
        }
        None
    };
    let result = resolve(&request, store, principal, binding, caller_route);
    match result {
        Ok(file) => match range {
            Some((offset, length)) => match file.range(offset, length) {
                Ok(bytes) => {
                    ctx.mark_binary_reply();
                    HandlerOutcome::Response(bytes)
                }
                Err(error) => error_outcome(error.code, error.message),
            },
            None => match file.stat(store) {
                Ok(stat) => result_outcome(stat),
                Err(error) => error_outcome(error.code, error.message),
            },
        },
        Err(error) => error_outcome(error.code, error.message),
    }
}
