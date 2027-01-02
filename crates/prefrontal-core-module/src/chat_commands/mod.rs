use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

use cortexkit_role_user_commands as wire;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use subc_protocol::ErrorBody;

use crate::management_request::Request;
use crate::operations::Op;
use crate::{error_body_outcome, CoreState, HandlerOutcome, RouteContext, RouteSurface};

mod dnd;
pub(crate) mod kept_parts;
mod stop;
#[cfg(test)]
mod tests;
mod words;

const STOP: &str = "stop_everything";
const DND: &str = "do_not_disturb";
const OUTCOME_UNKNOWN: &str = "outcome_unknown";
const NOT_APPLIED: &str = "not_applied";

// Require first-party attestation once every supported daemon attests Chat Views
// as first party and the bind handler carries that attestation to admission.
const FIRST_PARTY_REQUIRED: bool = false;

static DESCRIBE: LazyLock<wire::DescribeReply> = LazyLock::new(|| {
    let command = |id, title, summary, args, effect: &str| {
        wire::Command::new(
            id,
            title,
            summary,
            wire::SubjectKind::Session,
            args,
            vec![effect.into()],
            Some(wire::Run::new()),
        )
    };
    wire::DescribeReply::new(vec![
        command(STOP, words::STOP_TITLE, words::STOP_SUMMARY, vec![], "ends"),
        command(
            DND,
            words::DND_TITLE,
            words::DND_SUMMARY,
            vec![dnd::argument()],
            "reversible",
        ),
    ])
    .expect("chat command declarations satisfy user-commands/v1")
});

pub(in super::super) fn admit(route: Option<&RouteContext>) -> Result<(), ErrorBody> {
    let principal = route
        .filter(|route| {
            // The route's session is a name that the caller picks, never authority.
            route.surface == RouteSurface::Management && route.scope.is_none()
        })
        .and_then(|route| route.carrier.as_ref())
        .ok_or_else(caller_not_admitted)?;
    wire::check_admission(principal, false, FIRST_PARTY_REQUIRED).map_err(|_| caller_not_admitted())
}

fn caller_not_admitted() -> ErrorBody {
    ErrorBody::new(wire::CALLER_NOT_ADMITTED, words::CALLER_NOT_ADMITTED)
}

fn unavailable() -> ErrorBody {
    ErrorBody::new("unavailable", words::UNAVAILABLE)
}

fn store_error(error: prefrontal_core_store::CoreStoreError) -> ErrorBody {
    tracing::warn!(%error, "chat command store operation failed");
    unavailable()
}

fn decode<T: DeserializeOwned>(params: Value) -> Result<T, ErrorBody> {
    serde_path_to_error::deserialize(params).map_err(|error| {
        let path = error.path().to_string();
        // Serde reports a missing/unknown key at its containing object.
        let message = error.inner().to_string();
        let key = ["missing field `", "unknown field `"]
            .iter()
            .find_map(|prefix| {
                message
                    .strip_prefix(prefix)
                    .and_then(|tail| tail.split_once('`'))
                    .map(|(key, _)| key)
            });
        let path = match (path.as_str(), key) {
            ("." | "", Some(key)) => key.to_owned(),
            ("." | "", None) => "params".to_owned(),
            (_, Some(key)) if path.rsplit('.').next() != Some(key) => format!("{path}.{key}"),
            _ => path,
        };
        wire::ValidationError::new(path).refusal()
    })
}

fn command(id: &str) -> Result<&'static wire::Command, ErrorBody> {
    if !wire::validate_code(id) {
        return Err(wire::ValidationError::new("id").refusal());
    }
    DESCRIBE
        .commands
        .iter()
        .find(|command| command.id == id)
        .ok_or_else(|| ErrorBody::new(wire::UNKNOWN_COMMAND, words::UNKNOWN_COMMAND))
}

fn unknown_subject() -> ErrorBody {
    ErrorBody::new(wire::UNKNOWN_SUBJECT, words::UNKNOWN_SUBJECT)
}

fn session(subject: &wire::Subject) -> Result<&wire::SessionRef, ErrorBody> {
    match subject {
        wire::Subject::Session { session, .. } => Ok(session),
        _ => Err(unknown_subject()),
    }
}

pub(in super::super) async fn serve(request: Request<'_>, op: Op) -> HandlerOutcome {
    if let Err(error) = admit(request.route_context.as_ref()) {
        return error_body_outcome(error);
    }
    if op == Op::CommandsRun && request.state.breaker.is_some() {
        return error_body_outcome(unavailable());
    }
    // Let an admitted run finish and save the result even if the app leaves.
    if op == Op::CommandsRun {
        let state = request.state;
        let params = request.envelope.params;
        return match tokio::spawn(async move { run(&state, params, crate::now_ms() as i64).await })
            .await
        {
            Ok(Ok(reply)) => response(&reply),
            Ok(Err(error)) => error_body_outcome(error),
            Err(error) => {
                tracing::warn!(%error, "chat command did not finish");
                response(&wire::RunReply::new(OUTCOME_UNKNOWN))
            }
        };
    }
    match handle(
        &request.state,
        request.route_context.as_ref(),
        op,
        request.envelope.params,
    )
    .await
    {
        Ok(body) => response(&body),
        Err(error) => error_body_outcome(error),
    }
}

fn response(body: &impl serde::Serialize) -> HandlerOutcome {
    HandlerOutcome::Response(encoded(body).into_bytes())
}

async fn handle(
    state: &CoreState,
    route: Option<&RouteContext>,
    op: Op,
    params: Value,
) -> Result<Value, ErrorBody> {
    admit(route)?;
    let now = crate::now_ms() as i64;
    match op {
        Op::CommandsDescribe => {
            let _: wire::DescribeRequest = decode(params)?;
            Ok(value(&*DESCRIBE))
        }
        Op::CommandsPreview => {
            let request: wire::ModulePreviewRequest = decode(params)?;
            let command = command(&request.id)?;
            let session = session(&request.subject)?;
            let args = request.check(command).map_err(|error| error.refusal())?;
            let chat = resolve(state, session, &command.id)?;
            let (_, preview) =
                preview(state, session, &chat, &command.id, &args, now, true).await?;
            Ok(value(&preview))
        }
        Op::CommandsRun => run(state, params, now).await.map(|reply| value(&reply)),
        _ => unreachable!("not a chat command operation"),
    }
}

fn value(value: &impl serde::Serialize) -> Value {
    serde_json::to_value(value).expect("validated command data serializes")
}

fn encoded(value: &impl serde::Serialize) -> String {
    serde_json::to_string(value).expect("validated command data serializes")
}

fn version(value: &impl serde::Serialize) -> String {
    format!("{:x}", Sha256::digest(encoded(value)))
}

#[derive(serde::Serialize)]
enum Chat {
    Head { id: String, epoch: i64 },
    Quick { id: String, scope: String },
}

fn resolve(state: &CoreState, session: &wire::SessionRef, id: &str) -> Result<Chat, ErrorBody> {
    if let Some((id, epoch)) = state
        .store
        .chat_command_head(&session.runner, &session.harness, &session.session)
        .map_err(store_error)?
    {
        return Ok(Chat::Head { id, epoch });
    }
    if id == STOP {
        if let Some(row) = state
            .store
            .chat_command_quick_session(&session.runner, &session.harness, &session.session)
            .map_err(store_error)?
        {
            return Ok(Chat::Quick {
                id: row.id,
                scope: row.scope,
            });
        }
    }
    Err(unknown_subject())
}

enum Action {
    Stop,
    Dnd { head: String, change: dnd::Change },
}

async fn preview(
    state: &CoreState,
    session: &wire::SessionRef,
    chat: &Chat,
    id: &str,
    args: &Map<String, Value>,
    now: i64,
    check_runner: bool,
) -> Result<(Action, wire::Preview), ErrorBody> {
    let (action, mut preview, revision) = match (id, chat) {
        (STOP, _) => {
            let (preview, revision) = stop::preview(state, session, chat, check_runner).await?;
            (Action::Stop, preview, revision)
        }
        (DND, Chat::Head { id, .. }) => {
            let (change, preview, revision) = dnd::preview(&state.store, id, args, now)?;
            (
                Action::Dnd {
                    head: id.clone(),
                    change,
                },
                preview,
                revision,
            )
        }
        _ => return Err(unknown_subject()),
    };
    // Include the subject and resolved choice even when their display facts agree.
    preview.version = version(&(session, chat, id, args, revision, &preview));
    preview
        .check()
        .expect("chat command preview satisfies user-commands/v1");
    Ok((action, preview))
}

type Key = (String, String);
static IN_FLIGHT: LazyLock<Mutex<HashMap<Key, String>>> = LazyLock::new(Mutex::default);

struct InFlight(Key);

impl InFlight {
    fn take(subject: String, request_id: String, body: &str) -> Result<Option<Self>, ErrorBody> {
        let key = (subject, request_id);
        let mut active = IN_FLIGHT.lock().expect("command run lock");
        if let Some(first) = active.get(&key) {
            return if first == body {
                Err(unavailable())
            } else {
                Ok(None)
            };
        }
        active.insert(key.clone(), body.to_owned());
        Ok(Some(Self(key)))
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        IN_FLIGHT.lock().expect("command run lock").remove(&self.0);
    }
}

async fn run(state: &CoreState, params: Value, now: i64) -> Result<wire::RunReply, ErrorBody> {
    let request: wire::ModuleRunRequest = decode(params.clone())?;
    let command = command(&request.id)?;
    let session = session(&request.subject)?;
    let args = request.check(command).map_err(|error| error.refusal())?;
    let body = serde_jcs::to_string(&params).expect("validated command body serializes");
    let Some(in_flight) =
        InFlight::take(encoded(&request.subject), request.request_id.clone(), &body)?
    else {
        return Ok(wire::RunReply::new(wire::outcomes::REQUEST_CONFLICT));
    };
    let (key, request_id) = &in_flight.0;
    let outcome_unknown = || wire::RunReply::new(OUTCOME_UNKNOWN);
    let never_applied = || wire::RunReply::new(NOT_APPLIED);

    let (reply, final_reply) = if let Some(receipt) = state
        .store
        .chat_command_receipt(key, request_id)
        .map_err(store_error)?
    {
        if receipt.body != body {
            return Ok(wire::RunReply::new(wire::outcomes::REQUEST_CONFLICT));
        }
        if let Some(reply) = receipt.reply {
            return Ok(serde_json::from_str(&reply).unwrap_or_else(|_| outcome_unknown()));
        }
        if command.id != STOP {
            return Ok(outcome_unknown());
        }
        let Some(chat) = resolve(state, session, STOP)
            .ok()
            .filter(|chat| receipt.target.as_deref() == Some(encoded(chat).as_str()))
        else {
            return Ok(outcome_unknown());
        };
        stop::apply(state, session, &chat, request_id, true).await
    } else {
        let chat = resolve(state, session, &command.id)?;
        let (action, preview) =
            preview(state, session, &chat, &command.id, &args, now, false).await?;
        let stale = preview.version != request.preview_version;
        let target = (!stale && preview.available && command.id == STOP).then(|| encoded(&chat));
        let reservation = prefrontal_core_store::chat_commands::Reservation {
            subject: key,
            request_id,
            body: &body,
            args_digest: &version(&args),
            principal: wire::ADMITTED_CALLER,
            target: target.as_deref(),
            now,
        };
        if !state
            .store
            .reserve_chat_command(reservation)
            .map_err(store_error)?
        {
            return Err(unavailable());
        }
        if stale {
            (wire::RunReply::new(wire::outcomes::PREVIEW_STALE), true)
        } else if !preview.available {
            (never_applied(), true)
        } else {
            match action {
                Action::Stop => stop::apply(state, session, &chat, request_id, false).await,
                Action::Dnd { head, change } => {
                    (dnd::apply(&state.manager, &head, change).await, true)
                }
            }
        }
    };
    reply
        .check()
        .expect("chat command reply satisfies user-commands/v1");
    if final_reply {
        if let Err(error) = state.store.finish_chat_command(
            key,
            request_id,
            &encoded(&reply),
            (crate::now_ms() as i64).max(now),
        ) {
            store_error(error);
            return Ok(outcome_unknown());
        }
    }
    Ok(reply)
}
