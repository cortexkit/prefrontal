use prefrontal_core_store::mail_notice::{MailNoticeAbout, SubmitRefusal};
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};
use subc_protocol::{ErrorBody, Principal};

use super::{now_ms, HandlerOutcome, Op, Request};
use crate::{error_body_outcome, result_outcome, RouteContext, RouteSurface};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Submit {
    batch_id: String,
    assignment_id: String,
    revision: String,
    source: String,
    address: String,
    count: u16,
    checked_at_ms: i64,
    reference: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchKey {
    batch_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Withdraw {
    assignment_id: String,
    revision: String,
}

fn caller_admitted(route: Option<&RouteContext>) -> bool {
    route.is_some_and(|route| {
        route.surface == RouteSurface::Management
            && route.scope.is_none()
            && !route.fed_operator
            && matches!(&route.carrier, Some(Principal::Reserved { module_id }) if module_id == "basal")
    })
}

fn invalid() -> ErrorBody {
    ErrorBody::new(
        "invalid_params",
        "A member of this Mail notice request is missing, unknown or out of range.",
    )
}

fn decode<T: DeserializeOwned>(params: Value) -> Result<T, ErrorBody> {
    serde_json::from_value(params).map_err(|_| invalid())
}

fn batch_id_valid(id: &str) -> bool {
    (1..=200).contains(&id.len()) && !id.chars().any(char::is_control)
}

fn assignment_id_valid(id: &str) -> bool {
    (1..=256).contains(&id.len()) && !id.chars().any(char::is_control)
}

fn revision_valid(revision: &str) -> bool {
    revision
        .parse::<u64>()
        .is_ok_and(|value| value.to_string() == revision)
}

fn source_valid(source: &str) -> bool {
    source.len() <= 32
        && source
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_lowercase)
        && source
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

impl Submit {
    fn checked(self) -> Result<(String, MailNoticeAbout), ErrorBody> {
        if !batch_id_valid(&self.batch_id)
            || !assignment_id_valid(&self.assignment_id)
            || !revision_valid(&self.revision)
            || !source_valid(&self.source)
            || !(1..=254).contains(&self.address.len())
            || self
                .address
                .chars()
                .any(|c| c.is_control() || c.is_whitespace())
            || !(1..=9999).contains(&self.count)
            || !(1..=256).contains(&self.reference.len())
            || !self.reference.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(invalid());
        }
        Ok((
            self.batch_id,
            MailNoticeAbout {
                assignment_id: self.assignment_id,
                revision: self.revision,
                source: self.source,
                address: self.address,
                count: self.count,
                checked_at_ms: self.checked_at_ms,
                reference: self.reference,
            },
        ))
    }
}

fn unavailable(error: CoreStoreError) -> ErrorBody {
    tracing::warn!(%error, "mail notice store operation failed");
    let mut body = ErrorBody::new(
        "store_unavailable",
        "The Mail notice store didn't answer. Try the same call again.",
    );
    body.detail = Some(json!({"retryable":true}));
    body
}

pub(super) async fn serve(request: Request<'_>, op: Op) -> HandlerOutcome {
    if !caller_admitted(request.route_context.as_ref()) {
        return error_body_outcome(ErrorBody::new(
            "not_permitted",
            "Only the Automations module may use the Mail notice operations, on its own route.",
        ));
    }
    let store = request.state.store.clone();
    let params = request.envelope.params;
    match tokio::task::spawn_blocking(move || run(&store, op, params, now_ms() as i64)).await {
        Ok(reply) => reply.map_or_else(error_body_outcome, result_outcome),
        Err(error) => error_body_outcome(unavailable(CoreStoreError::new(error.to_string()))),
    }
}

fn run(store: &AlfonsoCoreStore, op: Op, params: Value, now: i64) -> Result<Value, ErrorBody> {
    Ok(match op {
        Op::MailNoticeSubmit => {
            let (batch_id, about) = decode::<Submit>(params)?.checked()?;
            match store
                .submit_mail_notice(&batch_id, &about, now)
                .map_err(unavailable)?
            {
                Ok(reply) => json!(reply),
                Err(SubmitRefusal::BatchConflict) => {
                    return Err(ErrorBody::new(
                        "batch_conflict",
                        "This batch_id was accepted before with other content.",
                    ))
                }
                Err(SubmitRefusal::AssignmentsUnknown) => {
                    let mut error = ErrorBody::new(
                        "assignments_unknown",
                        "The current mail assignments haven't been read yet. Try the same call again later.",
                    );
                    error.detail = Some(json!({"retryable":true}));
                    return Err(error);
                }
            }
        }
        Op::MailNoticeRead | Op::MailNoticeClose => {
            let BatchKey { batch_id } = decode(params)?;
            if !batch_id_valid(&batch_id) {
                return Err(invalid());
            }
            let reply = match op {
                Op::MailNoticeRead => store.read_mail_notice(&batch_id),
                _ => store.close_mail_notice(&batch_id, now),
            }
            .map_err(unavailable)?;
            json!(reply)
        }
        Op::MailNoticeWithdraw => {
            let Withdraw {
                assignment_id,
                revision,
            } = decode(params)?;
            if !assignment_id_valid(&assignment_id) || !revision_valid(&revision) {
                return Err(invalid());
            }
            let withdrawn = store
                .withdraw_mail_notice(&assignment_id, &revision, now)
                .map_err(unavailable)?;
            json!({"withdrawn":withdrawn})
        }
        _ => unreachable!("not a Mail notice operation"),
    })
}

#[cfg(test)]
#[path = "mail_notice/tests.rs"]
mod tests;
