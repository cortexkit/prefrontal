//! `work run`: mint a mason leaf and launch it, retry an open leaf, or re-arm a
//! campaign slice.

use std::io::Read;

use prefrontal_base::routing_cooldown::{
    routing_refusal_summary, PROVIDER_POLICY_REFUSAL_NO_ROUTE,
};
use prefrontal_base::task_lifecycle::retry_messages::earlier_messages;
use sha2::{Digest, Sha256};

use super::*;

#[cfg(test)]
#[path = "run_tests.rs"]
mod tests;

#[path = "run_retry_render.rs"]
mod retry_render;
#[path = "run_routing_refusal.rs"]
mod routing_refusal;

fn new_run_title(work: &Work<'_>, prompt: &str) -> String {
    if let Some(title) = work
        .arg_str("title")
        .map(str::trim)
        .filter(|title| !title.is_empty())
    {
        return title.to_owned();
    }
    let words: Vec<&str> = prompt.split_whitespace().take(6).collect();
    if words.is_empty() {
        "Delegated work".into()
    } else {
        words.join(" ")
    }
}

/// Eight random bytes as hex, for a fresh work item or task id.
fn random_hex() -> String {
    let mut bytes = [0u8; 8];
    let filled = std::fs::File::open("/dev/urandom")
        .and_then(|mut entropy| entropy.read_exact(&mut bytes))
        .is_ok();
    if !filled {
        // The clock still separates two launches from one head.
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or_default();
        bytes = (nanos as u64).to_be_bytes();
    }
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// A launch's identity key: the same head, target, brief and launch settings
/// always produce the same key, so a resent call adopts the first launch.
fn work_run_launch_key(identity: &Value) -> String {
    let mut hash = Sha256::new();
    for part in ["work-run-launch-v3".to_owned(), identity.to_string()] {
        hash.update(format!("{}:", part.len()));
        hash.update(part.as_bytes());
    }
    let digest = hash.finalize();
    format!(
        "work-run-v3:{}",
        digest
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    )
}

use prefrontal_core::work_graph::types::{valid_model_pin, INVALID_MODEL_PIN_MESSAGE};

fn invalid_model_pin() -> ErrorBody {
    refused("invalid_model_pin", INVALID_MODEL_PIN_MESSAGE)
}

fn refused_pin_remedy(id: &str) -> String {
    format!("The pinned provider refused this item earlier, so routing excludes it. To try that provider again, retry with a new prompt: work(action=\"run\", id=\"{id}\", retry_refused_provider=true, prompt=\"<new prompt>\"). A retry without it can't use the pin.")
}

/// The worker's first message: the brief, then its file fence and pre-approved
/// paths, which are task-specific and so ride the brief, not the system text.
fn task_prompt(prompt: &str, fence: Option<&[String]>, allow_paths: Option<&Value>) -> String {
    let mut parts = vec![prompt.to_owned()];
    let paths: Vec<&str> = fence
        .unwrap_or_default()
        .iter()
        .map(|path| path.trim())
        .filter(|path| !path.is_empty())
        .collect();
    if !paths.is_empty() {
        parts.push(format!(
            "<file_fence>\nOnly these paths may change in this task; treat any other path as out of scope and ask before touching it. An entry ending in / covers every file under that directory, including new files and nested directories. An entry without a trailing / covers only that exact file. Reports and measurement scripts under `.cortexkit/internal-docs/` and `.cortexkit/scripts/` are always allowed and need no ask: git ignores them, and settling the task copies them to the main checkout:\n{}\n</file_fence>",
            paths.iter().map(|path| format!("- {path}")).collect::<Vec<_>>().join("\n")
        ));
    }
    if let Some(entries) = allow_paths
        .and_then(Value::as_array)
        .filter(|entries| !entries.is_empty())
    {
        let mut block = vec![
            "<preapproved_paths>".to_owned(),
            "These pre-approved absolute paths are outside the checkout. Use normal read/edit tools: read paths are readable; write paths are readable and writable.".to_owned(),
        ];
        for entry in entries {
            block.push(format!(
                "- {}: {}",
                entry["mode"].as_str().unwrap_or("read"),
                entry["path"].as_str().unwrap_or("")
            ));
        }
        block.push("</preapproved_paths>".to_owned());
        parts.push(block.join("\n"));
    }
    parts.join("\n\n")
}

/// What a saved prompt file holds, which decides its name.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum PromptKind {
    Brief,
    Rulings,
}

/// Save a brief or a refire's rulings under the project's prompts folder, so
/// the head can reuse a refused brief and core can read the rulings from disk.
/// Identical bytes may reuse a name; different bytes get a suffix.
pub(super) fn save_prompt(
    directory: &str,
    title: &str,
    content: &str,
    kind: PromptKind,
) -> Result<String, ErrorBody> {
    let parent = std::path::Path::new(directory).join(".cortexkit/prefrontal/prompts");
    std::fs::create_dir_all(&parent)
        .map_err(|error| refused("store_error", format!("saving the brief: {error}")))?;
    let slug = if kind == PromptKind::Rulings {
        let mut name = String::from("rulings-");
        let mut dash = false;
        for c in title.chars() {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                name.push(c);
                dash = false;
            } else if !dash {
                name.push('-');
                dash = true;
            }
        }
        name
    } else {
        let slug: String = title
            .to_lowercase()
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
            .collect::<String>()
            .split('-')
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join("-");
        let slug: String = slug.chars().take(80).collect();
        if slug.is_empty() {
            "brief".to_owned()
        } else {
            slug
        }
    };
    let stamp = chrono::Utc::now().format("%Y%m%dT%H%M%SZ");
    for suffix in 1.. {
        let name = if suffix == 1 {
            format!("{slug}-{stamp}.md")
        } else {
            format!("{slug}-{stamp}-{suffix}.md")
        };
        let path = parent.join(name);
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
        {
            Ok(mut file) => {
                use std::io::Write as _;
                file.write_all(content.as_bytes()).map_err(|error| {
                    refused("store_error", format!("saving the brief: {error}"))
                })?;
                return Ok(path.display().to_string());
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                if std::fs::read_to_string(&path).is_ok_and(|existing| existing == content) {
                    return Ok(path.display().to_string());
                }
            }
            Err(error) => return Err(refused("store_error", format!("saving the brief: {error}"))),
        }
    }
    unreachable!("the suffix loop only ends by returning")
}

/// The repository-relative fence entries, or the refusal text.
fn normalize_fence(entries: &Value, repository: &str) -> Result<Vec<String>, String> {
    let list = entries
        .as_array()
        .ok_or("Error: file_fence must be a list of paths.")?;
    let mut fence = Vec::new();
    for entry in list {
        let path = entry.as_str().map(str::trim).unwrap_or("");
        if path.is_empty() || path.contains('\\') || path.split('/').any(|part| part == "..") {
            return Err(
                "Error: work run file_fence must name paths without .. components or backslashes."
                    .into(),
            );
        }
        let repository = std::path::Path::new(repository);
        let local = if std::path::Path::new(path).is_absolute() {
            match std::path::Path::new(path).strip_prefix(repository) {
                Ok(local) => local.to_string_lossy().trim_end_matches('/').to_owned(),
                Err(_) => {
                    return Err("Error: work run file_fence cannot name an absolute path outside the repository.".into())
                }
            }
        } else {
            let mut parts: Vec<&str> = Vec::new();
            for part in path.split('/') {
                match part {
                    "" | "." => {}
                    other => parts.push(other),
                }
            }
            parts.join("/")
        };
        if local.is_empty() && !path.ends_with('/') {
            return Err("Error: work run file_fence directory entries must end in /.".into());
        }
        let local = if local.is_empty() {
            ".".to_owned()
        } else {
            local
        };
        fence.push(if path.ends_with('/') {
            format!("{local}/")
        } else {
            local
        });
    }
    Ok(fence)
}

/// The task row of execution `id`, read from core on first use in this call.
async fn cached_task<'rows>(
    work: &Work<'_>,
    rows: &'rows mut HashMap<String, Value>,
    id: &str,
) -> Result<&'rows Value, ErrorBody> {
    if !rows.contains_key(id) {
        let task = work.task(id).await?;
        rows.insert(id.to_owned(), task);
    }
    Ok(&rows[id])
}

pub(super) async fn run(work: &Work<'_>) -> Result<String, ErrorBody> {
    crate::op_error::ManagerOpError::require_current_computer(&work.state.store)
        .map_err(|error| ErrorBody::new(error.code, error.message))?;
    let continue_from = work.args.get("continue_from");
    let directory = work.directory();
    if continue_from.is_some() && work.id.is_none() {
        let mut detail = "continue_from refused: a new item has no earlier execution to continue; pass the item's id with continue_from.".to_owned();
        if let Some(brief) = work
            .arg_str("prompt")
            .filter(|brief| !directory.is_empty() && !brief.trim().is_empty())
        {
            let title = new_run_title(work, brief);
            let path = save_prompt(&directory, &title, brief, PromptKind::Brief)?;
            detail.push_str(&format!(
                "\nYour brief is saved at {path}; pass it again without continue_from."
            ));
        }
        return Err(refused("continue_from_refused", detail));
    }
    let session = work.session().to_owned();
    let retry = match work.id.as_deref() {
        Some(id) => match work.item(id).await? {
            Some(item) => Some(item),
            None => return Ok(format!("Error: unknown work item id {id}.")),
        },
        None => None,
    };
    let only_id = work
        .args
        .as_object()
        .is_some_and(|args| args.keys().all(|name| name == "id" || name == "action"));
    let mut queued_retry_executions: Option<Vec<String>> = None;
    // A retry reads each execution's task row up to three times (the newest
    // execution's queue state, its routing requirements, and the retry
    // addenda of never-started executions); read each from core once.
    let mut task_rows: HashMap<String, Value> = HashMap::new();
    if let Some(item) = &retry {
        let item_id = item["id"].as_str().unwrap_or_default();
        if item["type"] == "epic" {
            return Ok(format!(
                "Error: work run requires a leaf item, not epic {}.",
                work.id.as_deref().unwrap_or(item_id)
            ));
        }
        let view = work.campaign(item_id).await?;
        let row = view.as_ref().and_then(|view| {
            view["rows"]
                .as_array()?
                .iter()
                .find(|row| row["id"] == item_id)
                .cloned()
        });
        if only_id {
            let mut latest = row
                .as_ref()
                .and_then(|row| row["newestExecution"]["id"].as_str())
                .map(str::to_owned);
            if view.is_none() {
                let executions = work.executions(item_id).await?;
                latest = executions.last().cloned();
                queued_retry_executions = Some(executions);
            }
            if let Some(latest) = latest {
                let task = cached_task(work, &mut task_rows, &latest).await?;
                if !task["queue"].is_null() {
                    let queued = work
                        .call(
                            Op::ManagerRetryQueuedLaunch,
                            json!({"parentSessionId": session, "callerDirectory": directory, "workItemId": item_id}),
                        )
                        .await?;
                    if queued["retried"] == true {
                        if queued["state"] == "error" {
                            if let Some(evidence) = routing_refusal::stored_evidence(work, &latest)
                            {
                                return Ok(routing_refusal::receipt(
                                    "Retried", item_id, &evidence, None, None,
                                ));
                            }
                        }
                        return Ok(format!(
                            "Retried work {item_id}: {}\n{} Execution {}.",
                            item["title"].as_str().unwrap_or(""),
                            queued["message"].as_str().unwrap_or(""),
                            queued["backgroundTaskId"].as_str().unwrap_or("")
                        ));
                    }
                }
            }
        }
        if view.is_some() {
            if row
                .as_ref()
                .is_some_and(|row| row["campaignPaused"] == true)
            {
                let campaign = view
                    .as_ref()
                    .and_then(|view| view["campaign"]["id"].as_str())
                    .unwrap_or("this campaign");
                return Err(refused(
                    "campaign_paused",
                    &format!("Campaign {campaign} is paused, so its ready slices don't start. Resume it with work(action=\"resume\", id=\"{campaign}\"), and this slice dispatches by itself."),
                ));
            }
            let rearmable = row.as_ref().is_some_and(|row| {
                row["status"] == "cancelled"
                    || row["strikeCancelled"] == true
                    || row["infrastructureFailed"] == true
                    || row["failedExecutionRearmable"] == true
            });
            if !rearmable {
                return Ok(format!("Error: work run cannot launch campaign item id {}; re-arm requires an owner-cancelled, strike-cancelled, infrastructure-failed or failed-execution slice. Inspect work show; pending slices dispatch when their dependencies are settled.", work.id.as_deref().unwrap_or(item_id)));
            }
            let extra: Vec<&String> = work
                .args
                .as_object()
                .into_iter()
                .flat_map(|args| args.keys())
                .filter(|name| {
                    !matches!(
                        name.as_str(),
                        "id" | "action" | "prompt" | "continue_from" | "model" | "iq" | "eq"
                    ) && !(name.as_str() == "base" && continue_from.is_some())
                })
                .collect();
            if !extra.is_empty() {
                return Ok(format!(
                    "Error: work run on a re-armable slice accepts only id, prompt, continue_from, model, iq and eq; it does not accept {}.",
                    extra
                        .iter()
                        .map(|name| name.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            if work
                .arg("model")
                .is_some_and(|value| !value.as_str().is_some_and(valid_model_pin))
            {
                return Err(invalid_model_pin());
            }
            for name in ["iq", "eq"] {
                if work.arg(name).is_some_and(|value| {
                    !value
                        .as_i64()
                        .is_some_and(|score| (0..=100).contains(&score))
                }) {
                    return Ok(format!(
                        "Error: work run requires {name} as an integer 0-100."
                    ));
                }
            }
            let mut params = work.mutation(vec![
                ("id", json!(item_id)),
                ("callerSessionID", json!(session)),
                ("prompt", opt(work.arg("prompt"))),
                ("base", opt(work.arg("base"))),
                ("model", opt(work.arg("model"))),
                ("iq", opt(work.arg("iq"))),
                ("eq", opt(work.arg("eq"))),
            ]);
            if let Some(value) = continue_from {
                params["continueFrom"] = value.clone();
            }
            let value = work.call(Op::WorkRearmSlice, params).await?;
            let restored = value["restoredItemIds"]
                .as_array()
                .map(|ids| {
                    ids.iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .unwrap_or_else(|| value["itemId"].as_str().unwrap_or(item_id).to_owned());
            let warning = value["savedWorkWarning"].as_str();
            let continuation = if warning.is_some() {
                ""
            } else if value["continueBgTaskId"]
                .as_str()
                .is_some_and(|id| !id.is_empty())
            {
                "; the next dispatch continues from the failed execution's preserved tip"
            } else if continue_from.is_none() {
                "; the next dispatch starts fresh, because no failed execution has saved work to continue"
            } else {
                ""
            };
            let saved: Vec<&str> = value["savedWorkRefs"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            let saved_work = if saved.is_empty() || warning.is_some() {
                String::new()
            } else {
                format!(" Saved work: {}. The re-arm starts fresh; saved work is not applied automatically. To reuse it, tell the fresh worker in a prompt to start from one of these refs.", saved.join(", "))
            };
            let warning = warning.map_or_else(String::new, |warning| format!("\n{warning}"));
            let patches: Vec<_> = value["savedLeftoversPatches"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            let patches = if patches.is_empty() {
                String::new()
            } else {
                format!(
                    "\nUncommitted files from earlier attempts were saved as patches, which aren't applied automatically: {}",
                    patches.join(", ")
                )
            };
            return Ok(format!(
                "Re-armed {}: {} failed dispatch attempt(s) superseded; epic failure {}; next ordinal {}. Restored: {restored}. Original dependencies remain; slices dispatch when ready.{continuation}{saved_work}{warning}{patches}",
                value["itemId"].as_str().unwrap_or(item_id),
                value["attemptsSuperseded"].as_u64().unwrap_or(0),
                if value["epicFailureCleared"] == true { "cleared" } else { "already absent" },
                value["nextOrdinal"].as_u64().unwrap_or(1),
            ));
        }
        crate::authority::require_retry_owner(work.state, work.route, item_id)?;
        if let Some(status) = item["status"]
            .as_str()
            .filter(|status| matches!(*status, "done" | "cancelled"))
        {
            return Ok(format!(
                "Error: {} is {status}; mint a new leaf.",
                work.id.as_deref().unwrap_or(item_id)
            ));
        }
        if work.arg("title").is_some() {
            return Ok("Error: work run retry does not accept title.".into());
        }
    }
    let execution_ids = match (queued_retry_executions, &retry) {
        (Some(ids), _) => ids,
        (None, Some(item)) => {
            work.executions(item["id"].as_str().unwrap_or_default())
                .await?
        }
        (None, None) => Vec::new(),
    };
    // Before the first execution there is no task routing or checkout metadata
    // to inherit; the item keeps those defaults when launch admission refuses.
    let defaults = if execution_ids.is_empty() {
        retry
            .as_ref()
            .map(|item| item["runDefaults"].clone())
            .filter(Value::is_object)
    } else {
        None
    };
    let launch = |name: &str| -> Option<Value> {
        work.arg(name).cloned().or_else(|| {
            defaults
                .as_ref()
                .and_then(|defaults| defaults.get(name).filter(|v| !v.is_null()).cloned())
        })
    };
    // An admitted attempt supplies routing metadata, but never replaces the
    // leaf's chosen repository with the retrying head's directory.
    let root = work
        .arg_str("root")
        .map(|root| root.trim_end_matches('/').to_owned())
        .or_else(|| {
            retry
                .as_ref()
                .and_then(|item| item["runDefaults"]["root"].as_str().map(str::to_owned))
        });
    let stored_brief = retry
        .as_ref()
        .and_then(|item| item["description"].as_str())
        .filter(|brief| !brief.trim().is_empty())
        .map(str::to_owned);
    let mut original_brief = stored_brief.clone().unwrap_or_default();
    let mut model = work.arg("model").cloned().or_else(|| {
        retry
            .as_ref()
            .map(|item| item["modelPin"].clone())
            .filter(|pin| !pin.is_null())
    });
    let mut last_iq: Option<i64> = None;
    let inherit_iq = work.arg("iq").is_none();
    if retry.is_some() && (original_brief.is_empty() || inherit_iq || model.is_none()) {
        // Routing demand is recorded on the execution, the unmodified brief on
        // the item. Old items without a description use their earliest
        // non-empty prompt, not a short retry steer.
        for execution in execution_ids.iter().rev() {
            let task = cached_task(work, &mut task_rows, execution).await?;
            if model.is_none() || (inherit_iq && last_iq.is_none()) {
                if let Some(routing) = task["routingJson"]
                    .as_str()
                    .and_then(|text| serde_json::from_str::<Value>(text).ok())
                {
                    // Executions recorded before item pins were retained still carry
                    // the caller's exact pin, not just the model the router selected.
                    // Only an admitted launch counts: routing stamps a route key on it.
                    // A pin routing refused never reached the item, so a plain retry
                    // must not bring it back.
                    if model.is_none() && routing["routeKey"].is_string() {
                        model = routing["modelPin"]
                            .as_str()
                            .filter(|pin| valid_model_pin(pin))
                            .map(Value::from);
                    }
                    if inherit_iq && last_iq.is_none() {
                        last_iq = routing["requirements"]["iq"]
                            .as_i64()
                            .filter(|iq| (0..=100).contains(iq));
                    }
                }
            }
            if stored_brief.is_none() {
                if let Some(prompt) = task["prompt"]
                    .as_str()
                    .filter(|prompt| !prompt.trim().is_empty())
                {
                    original_brief = prompt.to_owned();
                }
            }
            if stored_brief.is_some() && (!inherit_iq || last_iq.is_some()) && model.is_some() {
                break;
            }
        }
    }
    let addendum = work.arg_str("prompt").unwrap_or("").to_owned();
    // With the brief deleted, the sent prompt is the whole brief, not an
    // addition to it. An item that never had a worker still has its defaults
    // for the other two.
    let brief_deleted = original_brief.is_empty()
        && retry
            .as_ref()
            .is_some_and(|item| !item["descriptionDeletedAt"].is_null());
    let lists_deleted = !execution_ids.is_empty()
        && (work.arg("attach").is_none() || work.arg("allow_paths").is_none());
    if brief_deleted && (addendum.trim().is_empty() || lists_deleted) {
        let deleted = execution_ids
            .last()
            .map(String::as_str)
            .or_else(|| retry.as_ref()?["id"].as_str())
            .unwrap_or_default();
        return Ok(format!(
            "Error: {}",
            prefrontal_base::task_lifecycle::deleted_texts::retry_refusal(deleted)
        ));
    }
    let retry_refused_provider = work.arg("retry_refused_provider") == Some(&json!(true));
    // A retry replaces a never-started execution (core cancels it before
    // recording this one) and carries its addenda forward, oldest first, so
    // constraints added while the item waited in the queue survive.
    let mut carried: Vec<String> = Vec::new();
    if retry.is_some() && !original_brief.is_empty() && !retry_refused_provider {
        for execution in &execution_ids {
            let task = cached_task(work, &mut task_rows, execution).await?;
            let started = !task["startedAt"].is_null()
                || task["sessionId"]
                    .as_str()
                    .is_some_and(|session| !session.is_empty());
            if task["taskState"] != "pending" || started {
                continue;
            }
            let recorded = task["initialPromptJson"]
                .as_str()
                .and_then(|text| serde_json::from_str::<Value>(text).ok())
                .map(|body| body["retryAddenda"].clone())
                .unwrap_or(Value::Null);
            for text in recorded
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
            {
                if !carried.iter().any(|known| known == text) {
                    carried.push(text.to_owned());
                }
            }
        }
    }
    let mut addenda = carried.clone();
    if !addendum.trim().is_empty() && !carried.contains(&addendum) {
        addenda.push(addendum.clone());
    }
    let prompt = if retry.is_some() && !original_brief.is_empty() && !retry_refused_provider {
        let mut prompt = original_brief.clone();
        for text in &addenda {
            prompt.push_str(&format!("\n\n## Retry addendum\n\n{text}"));
        }
        prompt
    } else {
        addendum.clone()
    };
    // A refused retry's saved file labels both halves so a reader resending
    // the file does not follow the original brief while meaning to send the
    // new prompt. The first line says what to resend for each retry shape;
    // a single-part brief saves exactly as the worker would have received it.
    let saved_prompt = if retry.is_some()
        && !original_brief.is_empty()
        && !retry_refused_provider
        && !addenda.is_empty()
    {
        format!(
            "To retry with retry_refused_provider: true, send only the text under \"## Retry addendum\": it replaces the whole brief. A plain retry needs only that text too, because the original brief is added again by itself.\n\n## Original brief\n\n{prompt}"
        )
    } else {
        prompt.clone()
    };
    if prompt.trim().is_empty() {
        return Ok("Error: work run requires prompt.".into());
    }
    let iq = match work.arg("iq") {
        Some(iq) => iq.clone(),
        None => last_iq
            .map(|iq| json!(iq))
            .or_else(|| defaults.as_ref().map(|defaults| defaults["iq"].clone()))
            .unwrap_or(Value::Null),
    };
    let eq = launch("eq").unwrap_or(json!(0));
    for (name, value) in [("iq", &iq), ("eq", &eq)] {
        if !value
            .as_i64()
            .is_some_and(|value| (0..=100).contains(&value))
            || value.as_f64().is_some_and(|v| v.fract() != 0.0)
        {
            return Ok(format!(
                "Error: work run requires {name} as an integer 0-100."
            ));
        }
    }
    let model = model.or_else(|| {
        defaults
            .as_ref()
            .map(|defaults| defaults["model"].clone())
            .filter(|pin| !pin.is_null())
    });
    let service_tier = work.arg("service_tier").cloned().or_else(|| {
        defaults
            .as_ref()
            .map(|defaults| defaults["service_tier"].clone())
            .filter(|tier| !tier.is_null())
    });
    if let Some(model) = &model {
        if !model.as_str().is_some_and(valid_model_pin) {
            return Err(invalid_model_pin());
        }
    }
    let repository = root.clone().unwrap_or_else(|| directory.clone());
    let file_fence = match launch("file_fence") {
        Some(entries) => match normalize_fence(&entries, &repository) {
            Ok(fence) => Some(fence),
            Err(error) => return Ok(error),
        },
        None => None,
    };
    let title = retry
        .as_ref()
        .and_then(|item| item["title"].as_str().map(str::to_owned))
        .unwrap_or_else(|| new_run_title(work, &prompt));
    let base = launch("base");
    let attach = launch("attach");
    let allow_paths = launch("allow_paths");
    // AFT, the repository tool provider, refuses an allow_paths entry by its
    // position in the caller's list, so the launch keeps that order; only the
    // launch key's identity sorts it.
    let identity_allow_paths = allow_paths.clone().map(|paths| {
        let mut list = paths.as_array().cloned().unwrap_or_default();
        list.sort_by(|a, b| a["path"].as_str().cmp(&b["path"].as_str()));
        Value::Array(list)
    });
    let mut sorted_fence = file_fence.clone().unwrap_or_default();
    sorted_fence.sort();
    let mut identity = json!({
        "session": session,
        "target": retry.as_ref().map(|item| item["id"].clone()).unwrap_or(json!("mint")),
        "prompt": prompt,
        "iq": iq,
        "eq": eq,
        "fileFence": sorted_fence,
        "base": base.clone().unwrap_or(json!("")),
    });
    if retry.is_none() {
        identity["title"] = json!(title);
    }
    for (name, value) in [
        ("attach", attach.clone()),
        ("allow_paths", identity_allow_paths),
        ("root", root.clone().map(Value::from)),
        ("model", model.clone()),
        ("service_tier", service_tier.clone()),
        ("continueFrom", continue_from.cloned()),
    ] {
        if let Some(value) = value {
            identity[name] = value;
        }
    }
    if retry_refused_provider {
        identity["retryRefusedProvider"] = json!(true);
    }
    let launch_key = work_run_launch_key(&identity);
    // A timed-out launch's receipt must name this launch, not an earlier one
    // under the same key (one already settled, or a retry that already failed):
    // the proposed task id, or a task recorded after this call started.
    let background_task_id = format!("bg_{}", random_hex());
    let launch_started_ms = chrono::Utc::now().timestamp_millis();
    let adopt = |resolve: bool| {
        let mut params = json!({"parentSessionId": session, "launchIdempotencyKey": launch_key});
        if resolve {
            params["resolveOutcome"] = json!(true);
            params["proposedBackgroundTaskId"] = json!(background_task_id);
            params["notBefore"] = json!(launch_started_ms);
        }
        work.call(Op::ManagerAdoptOperatorLaunch, params)
    };
    let render_adoption = |value: Value, title: String| async move {
        let Some(item_id) = value["workItemId"].as_str().map(str::to_owned) else {
            return format!(
                "Error: adopted execution {} has no owning work item.",
                value["backgroundTaskId"].as_str().unwrap_or("")
            );
        };
        let title = match work.item(&item_id).await {
            Ok(Some(item)) => item["title"].as_str().map(str::to_owned).unwrap_or(title),
            _ => title,
        };
        format!(
            "Retried work {item_id}: {title}\nAdopted existing execution {}. Read work(action=\"show\", id=\"{item_id}\").",
            value["backgroundTaskId"].as_str().unwrap_or("")
        )
    };
    let before = adopt(false).await?;
    if before["adopted"] == true {
        return Ok(render_adoption(before, title.clone()).await);
    }
    let generation = 1 + execution_ids.len();
    let run_defaults = defined(vec![
        ("iq", iq.clone()),
        ("eq", eq.clone()),
        ("model", opt(model.as_ref())),
        ("service_tier", opt(service_tier.as_ref())),
        ("root", root.clone().map(Value::from).unwrap_or(Value::Null)),
        ("base", opt(base.as_ref())),
        (
            "file_fence",
            file_fence.clone().map(Value::from).unwrap_or(Value::Null),
        ),
        ("attach", opt(attach.as_ref())),
        ("allow_paths", opt(allow_paths.as_ref())),
    ]);
    let item_id = retry
        .as_ref()
        .and_then(|item| item["id"].as_str().map(str::to_owned))
        .unwrap_or_else(|| format!("wi_{}", random_hex()));
    let work_item = defined(vec![
        ("id", json!(item_id)),
        ("type", json!("task")),
        ("title", json!(title)),
        ("description", json!(prompt)),
        ("createdBy", json!(session)),
        ("originDirectory", json!(directory)),
        ("runDefaults", run_defaults),
        (
            "fileFence",
            file_fence.clone().map(Value::from).unwrap_or(Value::Null),
        ),
    ]);
    let excluded = if retry_refused_provider {
        json!([])
    } else {
        retry
            .as_ref()
            .map(|item| item["excludedRouteKeys"].clone())
            .filter(Value::is_array)
            .unwrap_or(json!([]))
    };
    // work.get supplies these provider exclusions from the item's refusal records.
    let pin_excluded_by_item_refusal = model
        .as_ref()
        .and_then(Value::as_str)
        .and_then(|pin| pin.split_once('/'))
        .is_some_and(|(provider, _)| {
            excluded
                .as_array()
                .into_iter()
                .flatten()
                .any(|key| key.as_str() == Some(provider))
        });
    let mut required_capabilities = Value::Null;
    if model.is_some() {
        required_capabilities = json!({"minContext": prompt.len() + 8192});
    }
    let routing = defined(vec![
        ("consumer", json!(prefrontal_core::module_name!(".mason"))),
        ("targetAgent", json!("mason")),
        ("requirements", json!({"iq": iq, "eq": eq})),
        ("requiredCapabilities", required_capabilities),
        ("modelPin", opt(model.as_ref())),
        ("excludedRouteKeys", excluded),
        ("reselectAttempts", json!(0)),
    ]);
    let refusal = |code: &str, detail: &str| {
        let refused_pin = code == "pinned_route_refused" && pin_excluded_by_item_refusal;
        let policy_error = code == PROVIDER_POLICY_REFUSAL_NO_ROUTE;
        let policy_refusal = policy_error.then(|| detail.to_owned());
        let routing_evidence =
            routing_refusal::operator_evidence(work, &launch_key, launch_started_ms);
        let is_route_error = routing_refusal::is_route_error(code, detail);
        let reason = if routing_evidence.is_some() {
            String::new()
        } else if policy_error {
            format!("{code}: {detail}")
        } else if code == "broca_route_unavailable"
            && detail.starts_with("broca_route_unavailable: ")
        {
            detail.to_owned()
        } else if is_route_error {
            format!("{code}: {}", routing_refusal_summary(detail))
        } else {
            format!("{code}: {detail}")
        };
        let title = title.clone();
        let saved_prompt = saved_prompt.clone();
        let directory = directory.clone();
        let work_item = work_item.clone();
        let retry = retry.clone();
        let item_id = item_id.clone();
        async move {
            let save = save_prompt(&directory, &title, &saved_prompt, PromptKind::Brief);
            let verb = if retry.is_some() {
                "Retried"
            } else {
                "Created"
            };
            if let Some(evidence) = routing_evidence {
                let remedy = refused_pin.then(|| refused_pin_remedy(&item_id));
                let mut receipt = routing_refusal::receipt(
                    verb,
                    &item_id,
                    &evidence,
                    policy_refusal.as_deref(),
                    remedy.as_deref(),
                );
                if let Ok(path) = save {
                    receipt.push_str(&format!("\nBrief saved at {path}"));
                }
                return Ok(receipt);
            }
            let path = save?;
            let mut retention = "No work item was kept.".to_owned();
            // Admission can refuse before the atomic task and item write. Keep
            // only an open graph item, never a fabricated failed execution.
            let mut kept = retry.clone();
            if kept.is_none() {
                kept = match work.call(Op::WorkGet, json!({"id": item_id})).await {
                    Ok(item) if !item.is_null() => Some(item),
                    Ok(_) => match work.call(Op::WorkCreate, work_item).await {
                        Ok(item) => Some(item),
                        Err(error) => {
                            retention = format!(
                                "No work item was kept. Item retention refused: {}",
                                error.message
                            );
                            None
                        }
                    },
                    Err(error) => {
                        retention = format!("Work item retention could not be confirmed: {}. Inspect work(action=\"list\") before launching again.", error.message);
                        None
                    }
                };
            }
            let kept = kept.filter(|item| {
                item["id"] == item_id.as_str()
                    && !matches!(item["status"].as_str(), Some("done" | "cancelled"))
            });
            Ok::<String, ErrorBody>(match kept {
                Some(item) => {
                    let id = item["id"].as_str().unwrap_or_default();
                    let remedy = if policy_error {
                        String::new()
                    } else if reason.contains("retry_preservation_failed") {
                        format!(" Inspect work(action=\"show\", id=\"{id}\") and resolve the reported preservation failure before retrying.")
                    } else if reason.contains("execution_live") {
                        // Core's refusal already names the live execution.
                        String::new()
                    } else if refused_pin {
                        format!(" {}", refused_pin_remedy(id))
                    } else {
                        format!(" Retry with work(action=\"run\", id=\"{id}\")")
                    };
                    let end = if reason.ends_with('.') { "" } else { "." };
                    format!("{verb} work {id}; launch refused: {reason}{end}{remedy}\nBrief saved at {path}")
                }
                None if is_route_error => format!(
                    "Work {item_id}; launch refused: {reason}. {retention}\nBrief saved at {path}"
                ),
                None => format!("Launch refused: {reason}. {retention}\nBrief saved at {path}"),
            })
        }
    };
    // The launch key and the saved brief leave these messages out: a resent
    // call finds its launch without them, and core adds them again to a retry
    // from the saved brief. A new prompt after a provider's refusal replaces
    // everything the earlier worker was told.
    let earlier_messages =
        if retry.is_some() && !original_brief.is_empty() && !retry_refused_provider {
            earlier_messages(&work.state.store, &execution_ids)
                .map_err(|error| refused("store_error", error))?
        } else {
            None
        };
    let instructions = match earlier_messages {
        // `prompt` is the original brief followed by the retry addenda.
        Some(messages) => {
            let addenda = &prompt[original_brief.len()..];
            format!("{original_brief}\n\n{messages}{addenda}")
        }
        None => prompt.clone(),
    };
    let brief = task_prompt(&instructions, file_fence.as_deref(), allow_paths.as_ref());
    let mut params = defined(vec![
        ("backgroundTaskId", json!(background_task_id)),
        ("providerId", json!(format!("runner-head:{session}"))),
        ("parentSessionId", json!(session)),
        ("agent", json!("mason")),
        ("workload", json!("mason")),
        ("directory", json!(directory)),
        ("description", json!(title)),
        ("prompt", json!(brief)),
        // The body core sends as the worker's first message. `prompt` above is
        // only the task's display text: a launch without this body starts a
        // worker that is never sent anything. Core fills in the routed model.
        (
            "initialPrompt",
            json!({"agent": "mason", "parts": [{"type": "text", "text": brief}]}),
        ),
        ("workItemID", json!(item_id)),
        ("workExecutionGeneration", json!(generation)),
        ("launchIdempotencyKey", json!(launch_key)),
        ("base", opt(base.as_ref())),
        (
            "targetRoot",
            root.clone().map(Value::from).unwrap_or(Value::Null),
        ),
        (
            "fileFence",
            file_fence.clone().map(Value::from).unwrap_or(Value::Null),
        ),
        ("attach", opt(attach.as_ref())),
        ("allowPaths", opt(allow_paths.as_ref())),
        ("routing", routing),
        ("service_tier", opt(service_tier.as_ref())),
        ("parentToolCallID", json!(work.key)),
    ]);
    if let Some(value) = continue_from {
        params["continueFrom"] = value.clone();
    }
    if retry.is_none() {
        params["workItemCreate"] = work_item.clone();
    }
    if retry_refused_provider {
        params["retryRefusedProvider"] = json!(true);
    }
    if retry.is_some()
        && !addenda.is_empty()
        && !original_brief.is_empty()
        && !retry_refused_provider
    {
        params["retryAddenda"] = json!(addenda);
    }
    let reply = match work.call(Op::ManagerLaunch, params).await {
        Ok(reply) => reply,
        Err(error) if error.code == "continue_from_refused" => return Err(error),
        Err(error) if error.code == "head_not_registered" => {
            let path = save_prompt(&directory, &title, &saved_prompt, PromptKind::Brief)?;
            return Err(refused(
                "head_not_registered",
                format!(
                    "Launch refused: {}. No work item was kept.\nBrief saved at {path}",
                    error.message
                ),
            ));
        }
        Err(error) if error.code == "host_unavailable" || error.code == "timeout" => {
            // The launch may have committed. A receipt read, not adoption,
            // proves it: an already-failed execution still means it committed.
            let path = save_prompt(&directory, &title, &saved_prompt, PromptKind::Brief)?;
            if let Ok(receipt) = adopt(true).await {
                if receipt["outcome"] == "created"
                    && receipt["workItemId"].is_string()
                    && receipt["backgroundTaskId"].is_string()
                {
                    return Ok(format!(
                        "{} work {}: {title}\nBackground Task ID: {}\nStatus: {}\nRead work(action=\"show\", id=\"{}\").\nBrief saved at {path}",
                        if retry.is_some() { "Retried" } else { "Created" },
                        receipt["workItemId"].as_str().unwrap_or(""),
                        receipt["backgroundTaskId"].as_str().unwrap_or(""),
                        receipt["state"].as_str().unwrap_or(""),
                        receipt["workItemId"].as_str().unwrap_or(""),
                    ));
                }
                if receipt["outcome"] == "not_created" {
                    let reserved = if retry.is_some() {
                        String::new()
                    } else {
                        format!(
                            " Reserved id {item_id} has not committed; nothing was created for it."
                        )
                    };
                    return Ok(format!("Error: work run not created: {title}. Launch failure [{}]: {}. No execution was recorded at the follow-up read. It is safe to run again with the same brief and launch parameters; the same launch key prevents a late duplicate.{reserved}\nBrief saved at {path}", error.code, error.message));
                }
            }
            return Ok(format!("Error: work run outcome still unknown for {item_id}: {title}. The bounded follow-up read could not resolve the launch. Check work(action=\"list\") or work(action=\"show\", id=\"{item_id}\") before changing the brief or launch parameters. Do not launch a duplicate blindly.\nBrief saved at {path}"));
        }
        Err(error) => {
            let message = refusal(&error.code, &error.message).await?;
            return Err(refused(&error.code, message));
        }
    };
    if reply["ok"] == false {
        let code = reply["code"]
            .as_str()
            .unwrap_or("launch_refused")
            .to_owned();
        let detail = reply["error"]
            .as_str()
            .or_else(|| reply["message"].as_str())
            .unwrap_or("launch refused");
        if code == "continue_from_refused" {
            return Err(refused(&code, detail));
        }
        let message = refusal(&code, detail).await?;
        if matches!(
            code.as_str(),
            "catalog_roles_unavailable"
                | "catalog_role_invalid"
                | "capability_unavailable"
                | "role_template_invalid"
        ) {
            let mut detail = reply["detail"].clone();
            detail["retryable"] = reply["retryable"].clone();
            return Err(refused(&code, message).with_detail(detail));
        }
        return Err(refused(&code, message));
    }
    if let Some(notice) = reply["retryPreservationNotice"].as_str() {
        let decision = reply["retryDecisionNotice"]
            .as_str()
            .map(|notice| format!("\n{notice}"))
            .unwrap_or_default();
        let role = reply["workerRoleReselectionNotice"]
            .as_str()
            .map(|line| format!("\n{line}"))
            .unwrap_or_default();
        return Ok(format!("{notice}{decision}{role}\nThe retry launches automatically after preservation. A named failure will wake the owner; no new execution has been recorded yet."));
    }
    let after = match adopt(false).await {
        Ok(after) => after,
        Err(error) => {
            return Ok(format!("Error: work run acknowledgement failed for {item_id}: {title}; the launch returned {}. Inspect work(action=\"show\", id=\"{item_id}\") before retrying. {}", reply["backgroundTaskId"].as_str().unwrap_or(""), error.message));
        }
    };
    if after["adopted"] == true && after["workItemId"] != item_id.as_str() {
        return Ok(render_adoption(after, title.clone()).await);
    }
    let launched = render_launch(
        work,
        &reply,
        &title,
        root.as_deref().unwrap_or(&directory),
        &item_id,
    )
    .await?;
    let pinned = model
        .as_ref()
        .and_then(Value::as_str)
        .map(|model| format!("pinned: {model} [head: admission only]\n"))
        .unwrap_or_default();
    Ok(format!(
        "{} work {item_id}: {title}\n{pinned}{launched}\nRead work(action=\"show\", id=\"{item_id}\").",
        if retry.is_some() { "Retried" } else { "Created" },
    ))
}

/// The launch receipt the head reads: which execution started, where it runs
/// and how its result reaches the head.
async fn render_launch(
    work: &Work<'_>,
    reply: &Value,
    title: &str,
    repository: &str,
    handle: &str,
) -> Result<String, ErrorBody> {
    let task_id = reply["backgroundTaskId"].as_str().unwrap_or_default();
    let task = work.task(task_id).await.unwrap_or(Value::Null);
    let worktree = task["worktreeJson"]
        .as_str()
        .and_then(|text| serde_json::from_str::<Value>(text).ok())
        .or_else(|| {
            reply["worktree"]
                .as_object()
                .map(|_| reply["worktree"].clone())
        })
        .unwrap_or(Value::Null);
    let status = task["taskState"]
        .as_str()
        .map(|state| match state {
            "pending" | "starting" | "detached_pending" => "pending",
            "running" | "completing" | "detached_running" => "running",
            other => other,
        })
        .or_else(|| reply["state"].as_str())
        .unwrap_or("pending");
    let notice = if reply["state"] == "waiting" && reply["reason"] == "routing_outage" {
        "Routing is unreachable, probably restarting. The work is created and held; it starts on its own when routing answers, so you don't need to launch it again. If routing stays unreachable for 15 minutes, the launch fails and you get a notice.".to_owned()
    } else if reply["state"] == "waiting"
        && reply["reason"] == prefrontal_base::routing_wait::CATALOG_WITHDRAWN
    {
        "Work created and held: the model list isn't trusted right now, so no model can be chosen. It starts by itself when a trusted list is there. Don't launch it again.".to_owned()
    } else if reply["state"] == "waiting"
        && reply["reason"] == prefrontal_base::routing_wait::ROUTING_NOT_READY
    {
        "Work created and held: Routing is just starting. It starts by itself in a moment. Don't launch it again.".to_owned()
    } else if reply["state"] == "waiting"
        && reply["reason"] == prefrontal_base::routing_wait::PROJECT_SETTINGS
    {
        "Work created and held: the project's settings can't be read right now, so no model can be chosen. It starts by itself when they can be read again. Don't launch it again.".to_owned()
    } else if reply["adopted"] == true {
        format!("adopted existing task {task_id}\nAdoption lasts while the execution is live or unreviewed; after settlement/finalization, the same work may launch a fresh task.")
    } else if reply["state"] == "waiting" && reply["reason"] == "concurrency_full" {
        // Core created the work and holds its launch until routing frees a
        // concurrency slot; it is not a refusal and needs no second launch.
        let retry = reply["retryAt"]
            .as_i64()
            .and_then(chrono::DateTime::from_timestamp_millis)
            .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
            .unwrap_or_default();
        format!("Work created and held: every account that could run this worker is already running as many workers as its limit allows. It starts by itself when routing frees a slot, about {retry}. Don't launch it again.")
    } else if let Some(prior) = reply["priorAttemptDied"].as_object() {
        format!(
            "prior attempt {} died: {}; launched fresh.",
            prior
                .get("backgroundTaskId")
                .and_then(Value::as_str)
                .unwrap_or(""),
            prior
                .get("terminalReason")
                .and_then(Value::as_str)
                .unwrap_or("terminal without delivery"),
        )
    } else {
        "Background task launched.".to_owned()
    };
    let mut lines = vec![
        notice,
        String::new(),
        format!("Background Task ID: {task_id}"),
        format!("Description: {title}"),
        "Agent: mason".to_owned(),
    ];
    if let Some(model) = reply["selectedModel"].as_object() {
        let variant = model
            .get("variant")
            .and_then(Value::as_str)
            .map(|variant| format!(" ({variant})"))
            .unwrap_or_default();
        lines.push(format!(
            "Model: {}/{}{variant} [core selected]",
            model
                .get("providerID")
                .and_then(Value::as_str)
                .unwrap_or(""),
            model.get("modelID").and_then(Value::as_str).unwrap_or(""),
        ));
    }
    lines.push(format!("Status: {status}"));
    if let Some(path) = worktree["path"].as_str() {
        lines.push(format!("Worktree Path: {path}"));
        lines.push(format!(
            "Worktree Branch: {}",
            worktree["branch"].as_str().unwrap_or("")
        ));
        if worktree["hydrationPending"] == true {
            lines.push("Files that the brief names are being copied into the checkout now. The worker starts after that.".to_owned());
        }
    }
    lines.push(format!(
        "Repository root: {}",
        worktree["repoRoot"].as_str().unwrap_or(repository)
    ));
    let notices: Vec<&str> = [
        "upstreamBaseNotice",
        "uncommittedParentNotice",
        "hydrationNotice",
        "retryInternalDocNotice",
        "retryContinuityNotice",
        "retryDecisionNotice",
        "workerRoleReselectionNotice",
    ]
    .iter()
    .filter_map(|field| reply[*field].as_str().filter(|text| !text.is_empty()))
    .collect();
    retry_render::append_notices(&mut lines, &notices);
    if let Some(paths) = reply["retryCarriedPaths"].as_array() {
        if paths.is_empty() {
            lines.push("Carried from the earlier execution: nothing. No earlier internal docs or scripts could be found.".to_owned());
        } else {
            let carried: Vec<&str> = paths.iter().filter_map(Value::as_str).collect();
            lines.push(retry_render::carried_paths(&carried));
        }
    }
    lines.push(String::new());
    lines.push(format!("A completion notice will wake you naming {handle}; read the result with `work(\"show\", id={handle})`. Continue other work meanwhile, and if nothing else is pending, end the turn and the notice resumes it. Do not poll."));
    Ok(lines.join("\n"))
}
