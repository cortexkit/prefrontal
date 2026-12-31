//! Desktop operations for starting, observing and retrying an import.

mod coordinator;
mod start;
mod view;

#[cfg(test)]
mod tests;

use prefrontal_base::import_run::{retry_row, Sources, SystemSources};
use prefrontal_core_store::import_run::ImportRefusal;
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::{HandlerOutcome, RequestCtx};

use crate::{CoreHandler, CoreState, DecodedRequest, RouteContext};

pub(super) use coordinator::Wake;
use view::{row_view, run_view, MissingPersona, Watch};

#[derive(Clone, Copy)]
enum Op {
    Start,
    Status,
    List,
    Watch,
    Retry,
}

pub(super) const START: &str = "import.start";
pub(super) const STATUS: &str = "import.status";
pub(super) const LIST: &str = "import.list";
pub(super) const WATCH: &str = "import.watch";
pub(super) const RETRY: &str = "import.retry";

const OPS: [(Op, &str); 5] = [
    (Op::Start, START),
    (Op::Status, STATUS),
    (Op::List, LIST),
    (Op::Watch, WATCH),
    (Op::Retry, RETRY),
];

pub(super) struct Request<'a> {
    op: Op,
    method: &'static str,
    params: &'a Value,
}

impl<'a> Request<'a> {
    pub(super) fn from_decoded(request: &'a DecodedRequest) -> Option<Self> {
        let DecodedRequest::Management(Ok(envelope)) = request else {
            return None;
        };
        let (op, method) = OPS
            .into_iter()
            .find(|(_, method)| *method == envelope.method)?;
        Some(Self {
            op,
            method,
            params: &envelope.params,
        })
    }

    pub(super) async fn serve(
        self,
        handler: &CoreHandler,
        state: &CoreState,
        route: Option<&RouteContext>,
        ctx: RequestCtx,
        connection: u64,
    ) -> HandlerOutcome {
        if let Err(refusal) = admit(self.op, route) {
            return refusal.outcome();
        }
        if let Some(refusal) = crate::breaker_method_gate(state.breaker.as_ref(), self.method) {
            return refusal;
        }
        if matches!(self.op, Op::Start | Op::Retry) {
            if let Err(error) =
                prefrontal_base::op_error::ManagerOpError::require_current_computer(&state.store)
            {
                return crate::error_outcome(error.code, error.message);
            }
        }
        let ops = Ops {
            store: &state.store,
            sources: &SystemSources,
            kick: &|| {
                if let Some(wake) = state._background_tasks.import_runs.get() {
                    wake.signal();
                }
            },
            missing: {
                let manager = state.manager.clone();
                std::sync::Arc::new(move |package| {
                    manager.installed_packages().persona(package).is_none()
                })
            },
        };
        let params = self.params.clone();
        let reply = match self.op {
            Op::Start => ops.start(params, state.projects_consumer.enumerate()).await,
            Op::Status => ops.status(params),
            Op::List => ops.list(params),
            Op::Retry => ops.retry(params),
            Op::Watch => {
                let Ok(mut slot) = handler
                    .inner
                    .phone_watches
                    .open(connection, ctx.route_handle())
                else {
                    return Refusal::new("watch_unavailable").outcome();
                };
                match ops.watch(params) {
                    Ok(watch) => return serve_watch(&ctx, watch, &mut slot.ended).await,
                    Err(error) => Err(error),
                }
            }
        };
        reply.map_or_else(Refusal::outcome, crate::result_outcome)
    }
}

/// An import starts at the computer that has the chats. Seeing where it stands and
/// letting a stopped chat go on is the person's from every device.
fn admit(op: Op, route: Option<&RouteContext>) -> Reply<()> {
    let admitted = match op {
        Op::Status | Op::Retry => crate::operator_app_authority::operator_app(route),
        Op::Start | Op::List | Op::Watch => {
            route.is_some_and(crate::operator_app_authority::operator_desktop)
        }
    };
    if admitted {
        Ok(())
    } else {
        Err(Refusal::new("operator_required"))
    }
}

async fn serve_watch(
    ctx: &RequestCtx,
    mut watch: Watch,
    ended: &mut tokio::sync::watch::Receiver<bool>,
) -> HandlerOutcome {
    loop {
        let frame = tokio::select! {
            biased;
            _ = ctx.cancelled() => return HandlerOutcome::Streamed,
            _ = ended.wait_for(|ended| *ended) => return HandlerOutcome::Streamed,
            frame = watch.next() => frame,
        };
        let body = match frame {
            Ok(Some(frame)) => serde_json::to_vec(&frame).expect("watch frames serialize"),
            Ok(None) => return HandlerOutcome::Streamed,
            Err(error) => return error.outcome(),
        };
        tokio::select! {
            biased;
            _ = ctx.cancelled() => return HandlerOutcome::Streamed,
            _ = ended.wait_for(|ended| *ended) => return HandlerOutcome::Streamed,
            sent = ctx.emit(body) => if sent.is_err() { return HandlerOutcome::Streamed; },
        }
    }
}

#[derive(Debug)]
struct Refusal(&'static str, Value);

impl Refusal {
    fn new(code: &'static str) -> Self {
        Self(code, Value::Null)
    }

    fn invalid() -> Self {
        Self::new("invalid_params")
    }

    fn outcome(self) -> HandlerOutcome {
        let Self(code, detail) = self;
        let message = message(code).to_owned();
        if detail.is_null() {
            crate::error_outcome(code, message)
        } else {
            HandlerOutcome::ErrorWithDetail {
                code: code.into(),
                message,
                detail,
            }
        }
    }
}

type Reply<T> = Result<T, Refusal>;

/// What the person reads when an import call is refused. The code stays the
/// app's key; this text is what the desktop shows when it has no wording of its
/// own for the code.
fn message(code: &str) -> &'static str {
    match code {
        "operator_required" => "Only the desktop app on this computer can import chats.",
        "invalid_params" => "The app sent an import request that couldn't be read, so nothing was started or changed.",
        "too_many_chats" => "That's more chats than one import can take. Import them in smaller groups.",
        "projects_unavailable" => "The project list can't be read right now, so nothing was started. Try again in a moment.",
        "store_unavailable" => "The import's records can't be read or written right now. Try again in a moment.",
        "request_key_conflict" => "This import was already started with different choices. Open the import screen again.",
        "import_in_progress" => "An import is already running. Wait for it to finish, then try again.",
        "project_not_found" => "One of the chosen projects no longer exists.",
        "project_head_pending" => "A Fonso is already being set up for one of the chosen projects.",
        "chat_already_imported" => "One of the chosen chats was already imported.",
        "import_not_found" => "That import no longer exists. Open the import screen again.",
        "row_not_found" => "That chat isn't part of this import any more. Open the import screen again.",
        "row_not_failed" => "That row hasn't stopped, so there's nothing to try again.",
        "row_not_retryable" => "That row stopped for a reason trying again can't fix.",
        "name_not_allowed" => "A new name can only be given when the chat stopped because its name was taken or not accepted.",
        "tag_not_allowed" => "A new tag can only be given when the chat stopped because its name or tag was not accepted.",
        "model_not_allowed" => "Another model can only be chosen when the chat's program didn't start.",
        "watch_lagged" => "Updates came faster than they were read. Open the import again to see where it stands.",
        "watch_unavailable" => "Live updates for this import can't be opened right now. Read its status instead.",
        _ => "The import call was refused.",
    }
}

fn store_error(error: CoreStoreError) -> Refusal {
    tracing::warn!(%error, "import app store operation failed");
    Refusal::new("store_unavailable")
}

fn store_reply<T>(result: Result<Result<T, ImportRefusal>, CoreStoreError>) -> Reply<T> {
    result
        .map_err(store_error)?
        .map_err(|error| Refusal(error.code, error.detail))
}

fn parse<T: DeserializeOwned>(params: Value) -> Reply<T> {
    // Structs with no fields also decode from an array in serde's struct encoding.
    if !params.is_object() {
        return Err(Refusal::invalid());
    }
    serde_json::from_value(params).map_err(|_| Refusal::invalid())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Id {
    import_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Retry {
    import_id: String,
    row_id: String,
    name: Option<String>,
    tag: Option<String>,
    model: Option<RetryModel>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RetryModel {
    provider: String,
    model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    variant: Option<String>,
}

impl RetryModel {
    fn validate(self) -> Reply<Value> {
        if self.provider.trim().is_empty()
            || self.model.trim().is_empty()
            || self.variant.as_deref().is_some_and(|s| s.trim().is_empty())
        {
            return Err(Refusal::invalid());
        }
        Ok(json!(self))
    }
}

struct Ops<'a> {
    store: &'a AlfonsoCoreStore,
    sources: &'a dyn Sources,
    kick: &'a (dyn Fn() + Sync),
    missing: MissingPersona,
}

impl Ops<'_> {
    fn status(&self, params: Value) -> Reply<Value> {
        let Id { import_id } = parse(params)?;
        let run = self
            .store
            .import_snapshot(&import_id)
            .map_err(store_error)?
            .ok_or_else(|| Refusal::new("import_not_found"))?;
        Ok(json!({"import": run_view(&run, &self.missing)}))
    }

    fn list(&self, params: Value) -> Reply<Value> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Empty {}
        let Empty {} = parse(params)?;
        let runs = self.store.list_import_runs().map_err(store_error)?;
        Ok(
            json!({"imports": runs.iter().map(|run| run_view(run, &self.missing)).collect::<Vec<_>>()}),
        )
    }

    fn retry(&self, params: Value) -> Reply<Value> {
        let Retry {
            import_id,
            row_id,
            name,
            tag,
            model,
        } = parse(params)?;
        let model = model.map(RetryModel::validate).transpose()?;
        // The projects are fixed when an import starts. They are read before the
        // retry, so that nothing after its commit can fail and make the app
        // report a retry that went through as one that didn't.
        let projects = self
            .store
            .import_projects(&import_id)
            .map_err(store_error)?
            .ok_or_else(|| Refusal::new("import_not_found"))?;
        let row = store_reply(retry_row(
            self.store,
            &import_id,
            &row_id,
            name.as_deref(),
            tag.as_deref(),
            model.as_ref(),
            self.sources.now_ms(),
        ))?;
        (self.kick)();
        Ok(json!({"row": row_view(&projects, &(&row).into(), false, &self.missing)}))
    }

    fn watch(&self, params: Value) -> Reply<Watch> {
        let Id { import_id } = parse(params)?;
        let (run, subscription) = self
            .store
            .watch_import_run(&import_id)
            .map_err(store_error)?
            .ok_or_else(|| Refusal::new("import_not_found"))?;
        Ok(Watch::new(run, subscription, self.missing.clone()))
    }
}
