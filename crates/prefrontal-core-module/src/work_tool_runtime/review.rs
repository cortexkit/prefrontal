//! `work settle`, `reject`, `discard`, `stamp`, `restamp`, `rescore`, `spec`,
//! `integrate` and `unblock`.

use super::control::render_athena_start;
use super::run::{save_prompt, PromptKind};
use super::*;

/// Ignored directories whose files settle copies into the main checkout; they
/// match `CARRIED_ROOTS` in core's `internal_docs.rs`.
const INTERNAL_DOC_ROOTS: &[&str] = &[".cortexkit/internal-docs", ".cortexkit/scripts"];

fn is_internal_doc_path(path: &str) -> bool {
    let mut normalized = path;
    while let Some(rest) = normalized.strip_prefix("./") {
        normalized = rest;
    }
    let normalized = normalized.trim_end_matches('/');
    INTERNAL_DOC_ROOTS
        .iter()
        .any(|root| normalized == *root || normalized.starts_with(&format!("{root}/")))
}

fn nonblank(work: &Work<'_>, name: &str) -> bool {
    work.arg_str(name)
        .is_some_and(|value| !value.trim().is_empty())
}

async fn render_value(work: &Work<'_>, value: Value, label: &str) -> Result<String, ErrorBody> {
    work.module_text("work.render_value", json!({"value": value, "label": label}))
        .await
}

pub(super) async fn settle(work: &Work<'_>) -> Result<String, ErrorBody> {
    let id = work.id.clone().unwrap_or_default();
    let unscored = work.arg("unscored") == Some(&json!(true));
    if unscored && work.arg("score").is_some() {
        return Ok("Error: work settle cannot combine score and unscored.".into());
    }
    // A settle without a score still reaches core: only core knows whether the
    // item is a cancelled campaign slice, which settles without one.
    let score = if unscored {
        None
    } else {
        parse_score(work.arg("score"))?
    };
    // left_out may name internal documents (ignored files under the carried
    // roots) to keep them out of the main checkout. Only committed paths make
    // the Git integration partial; core makes the same split.
    let committed_left_out = work
        .arg("left_out")
        .and_then(Value::as_array)
        .is_some_and(|paths| {
            paths
                .iter()
                .any(|path| !path.as_str().is_some_and(is_internal_doc_path))
        });
    let merged_with_changes = work
        .arg("merged_with_changes")
        .and_then(Value::as_array)
        .is_some_and(|paths| !paths.is_empty());
    let partial = committed_left_out || merged_with_changes || work.arg("comparison").is_some();
    let unintegrated = match work.arg("unintegrated") {
        None => false,
        Some(Value::Bool(value)) => *value,
        Some(_) => return Ok("Error: unintegrated must be a boolean.".into()),
    };
    if unscored && unintegrated {
        return Ok("Error: work settle cannot combine unscored with unintegrated.".into());
    }
    if partial && unintegrated {
        return Ok(
            "Error: work settle cannot mix unintegrated with left_out or merged_with_changes."
                .into(),
        );
    }
    let policy = if unintegrated {
        "accept_unintegrated"
    } else if partial {
        "partial"
    } else {
        "verify_only"
    };
    if unscored && !nonblank(work, "notes") {
        return Ok("Error: work settle requires notes for unscored acceptance.".into());
    }
    if (unintegrated || committed_left_out) && !nonblank(work, "notes") {
        return Ok(
            "Error: work settle requires notes for unintegrated or partial acceptance.".into(),
        );
    }
    let merged_ref = (!unintegrated).then(|| work.arg("merged_ref")).flatten();
    let ignored_ref = unintegrated && work.arg("merged_ref").is_some();
    if unscored && !nonblank(work, "merged_ref") {
        return Ok("Error: work settle requires merged_ref for unscored acceptance.".into());
    }
    if policy != "accept_unintegrated" && !nonblank(work, "merged_ref") {
        return Ok("Error: work settle requires merged_ref or an explicit acceptance mode.".into());
    }
    // Execution ids select an exact delivery in core; resolving them as
    // aliases would lose the reviewer's disambiguation.
    let target = if id.starts_with("bg_") {
        id.clone()
    } else {
        match work.item(&id).await? {
            Some(item) => item["id"].as_str().unwrap_or_default().to_owned(),
            None => return Ok(format!("Error: unknown work item {id}.")),
        }
    };
    let value = work
        .call(
            "work.settle",
            work.mutation(vec![
                ("id", json!(target)),
                ("workQuality", score.map(Value::from).unwrap_or(Value::Null)),
                ("unscored", if unscored { json!(true) } else { Value::Null }),
                ("merged_ref", opt(merged_ref)),
                ("replaced_by", opt(work.arg("replaced_by"))),
                ("git_effect_policy", json!(policy)),
                ("left_out", opt(work.arg("left_out"))),
                ("merged_with_changes", opt(work.arg("merged_with_changes"))),
                ("comparison", opt(work.arg("comparison"))),
                ("notes", opt(work.arg("notes"))),
                ("evaluatorSessionId", json!(work.session())),
                ("callerDirectory", json!(work.directory())),
            ]),
        )
        .await?;
    let mut reply = render_value(work, value, "settled").await?;
    if ignored_ref {
        reply.push_str(
            "\nmerged_ref was left out, because unintegrated says the work isn't merged.",
        );
    }
    Ok(reply)
}

/// Resolve the item, refuse an unknown target, then run the mutation and render it.
async fn stamp_item(
    work: &Work<'_>,
    method: &str,
    entries: impl FnOnce(&str) -> Vec<(&'static str, Value)>,
    label: &str,
) -> Result<String, ErrorBody> {
    let id = work.id.clone().unwrap_or_default();
    let Some(item) = work.item(&id).await? else {
        return Ok(format!("Error: unknown work item {id}."));
    };
    let item_id = item["id"].as_str().unwrap_or_default();
    let value = work.call(method, work.mutation(entries(item_id))).await?;
    render_value(work, value, label).await
}

pub(super) async fn stamp(work: &Work<'_>) -> Result<String, ErrorBody> {
    if !nonblank(work, "merged_ref") {
        return Ok("Error: work stamp requires merged_ref.".into());
    }
    let merged = opt(work.arg("merged_ref"));
    let session = work.session().to_owned();
    // The calling session lets core recognize a head stamping its own item.
    stamp_item(
        work,
        "work.stamp_merged",
        |item| {
            vec![
                ("itemId", json!(item)),
                ("ref", merged),
                ("callerSessionID", json!(session)),
            ]
        },
        "stamped",
    )
    .await
}

pub(super) async fn restamp(work: &Work<'_>) -> Result<String, ErrorBody> {
    if work.arg("commit_map").is_some() {
        let value = work
            .call(
                "work.restamp",
                work.mutation(vec![
                    ("root", opt(work.arg("root"))),
                    ("commit_map", opt(work.arg("commit_map"))),
                    ("notes", opt(work.arg("notes"))),
                    ("callerSessionID", json!(work.session())),
                ]),
            )
            .await?;
        return render_value(work, value, "restamped").await;
    }
    let unintegrated = match work.arg("unintegrated") {
        None => false,
        Some(Value::Bool(value)) => *value,
        Some(_) => return Ok("unintegrated must be true or false.".into()),
    };
    let partial = work.arg("merged_with_changes").is_some() || work.arg("left_out").is_some();
    if unintegrated && (work.arg("merged_ref").is_some() || partial) {
        return Ok(
            "A restamp with unintegrated=true takes no merged_ref, merged_with_changes or left_out; it records the delivery as accepted without integration."
                .into(),
        );
    }
    if !unintegrated && !nonblank(work, "merged_ref") {
        return Ok("Error: work restamp requires merged_ref.".into());
    }
    if !nonblank(work, "notes") {
        return Ok(if unintegrated || partial {
            "work restamp requires notes saying why the settlement record changes."
        } else {
            "Error: work restamp requires notes."
        }
        .into());
    }
    let merged = opt(work.arg("merged_ref"));
    let notes = opt(work.arg("notes"));
    let id = work.id.clone().unwrap_or_default();
    if id.starts_with("ct_") {
        if unintegrated {
            return Ok(
                "A campaign-wide restamp requires merged_ref; restamp each slice by its own id to record it as unintegrated.".into(),
            );
        }
        let value = work
            .call(
                "work.restamp",
                work.mutation(vec![
                    ("id", json!(id)),
                    ("merged_ref", merged),
                    ("reason", notes),
                    ("merged_with_changes", opt(work.arg("merged_with_changes"))),
                    ("left_out", opt(work.arg("left_out"))),
                    ("comparison", opt(work.arg("comparison"))),
                    ("callerSessionID", json!(work.session())),
                ]),
            )
            .await?;
        return render_value(work, value, "restamped").await;
    }
    stamp_item(
        work,
        "work.restamp",
        |item| {
            vec![
                ("id", json!(item)),
                ("merged_ref", merged),
                ("reason", notes),
                (
                    "unintegrated",
                    if unintegrated {
                        json!(true)
                    } else {
                        Value::Null
                    },
                ),
                ("merged_with_changes", opt(work.arg("merged_with_changes"))),
                ("left_out", opt(work.arg("left_out"))),
                ("comparison", opt(work.arg("comparison"))),
                ("callerSessionID", json!(work.session())),
            ]
        },
        "restamped",
    )
    .await
}

pub(super) async fn rescore(work: &Work<'_>) -> Result<String, ErrorBody> {
    let Some(score) = parse_score(work.arg("score"))? else {
        return Ok("Error: work rescore requires score.".into());
    };
    if !nonblank(work, "notes") {
        return Ok("Error: work rescore requires notes.".into());
    }
    let notes = opt(work.arg("notes"));
    let session = work.session().to_owned();
    stamp_item(
        work,
        "work.rescore",
        |item| {
            vec![
                ("id", json!(item)),
                ("score", json!(score)),
                ("notes", notes),
                ("callerSessionID", json!(session)),
            ]
        },
        "rescored",
    )
    .await
}

async fn discard_execution(
    work: &Work<'_>,
    outcome: &str,
    score: Option<u64>,
) -> Result<String, ErrorBody> {
    let id = work.id.clone().unwrap_or_default();
    let notes = work
        .arg("notes")
        .cloned()
        .unwrap_or(json!("discarded (not wanted)"));
    let tasks = if id.starts_with("bg_") {
        vec![id.clone()]
    } else {
        work.executions(&id).await?
    };
    let Some(last) = tasks.last() else {
        // An unwanted follow-up may never have run. Discard that standalone
        // leaf without inventing a delivery or using campaign authority.
        let item = if outcome == "discarded" {
            work.item(&id).await?
        } else {
            None
        };
        let Some(item) = item else {
            return Ok(format!("Error: no execution found for {id}."));
        };
        let item_id = item["id"].as_str().unwrap_or_default();
        if item["type"] == "epic"
            || item["status"] == "done"
            || work.campaign(item_id).await?.is_some()
        {
            return Ok(format!("Error: no execution found for {id}."));
        }
        work.call(
            "work.set_status",
            work.mutation(vec![
                ("id", json!(item_id)),
                ("status", json!("cancelled")),
                ("unexecutedOnly", json!(true)),
                ("notes", notes),
            ]),
        )
        .await?;
        return render_value(work, json!({"id": item_id, "status": "cancelled"}), outcome).await;
    };
    let value = work
        .call(
            "manager.discard",
            work.mutation(vec![
                ("backgroundTaskId", json!(last)),
                ("outcome", json!(outcome)),
                ("workQuality", score.map(Value::from).unwrap_or(Value::Null)),
                ("notes", notes),
                ("iq", opt(work.arg("iq"))),
                ("eq", opt(work.arg("eq"))),
                ("evaluatorSessionId", json!(work.session())),
            ]),
        )
        .await?;
    render_value(work, value, outcome).await
}

pub(super) async fn reject(work: &Work<'_>) -> Result<String, ErrorBody> {
    let Some(score) = parse_score(work.arg("score"))? else {
        return Ok("Error: work reject requires score.".into());
    };
    if score >= 50 {
        return Ok("Error: work reject score must be 0-49.".into());
    }
    if !nonblank(work, "notes") {
        return Ok("Error: work reject requires notes.".into());
    }
    discard_execution(work, "rejected", Some(score)).await
}

pub(super) async fn discard(work: &Work<'_>) -> Result<String, ErrorBody> {
    discard_execution(work, "discarded", None).await
}

pub(super) async fn integrate(work: &Work<'_>) -> Result<String, ErrorBody> {
    let id = work.id.clone().unwrap_or_default();
    if !id.starts_with("ct_") {
        return Ok("Error: work integrate requires a ct_ campaign id.".into());
    }
    let branch = work.arg_str("integration_ref").map(str::trim).unwrap_or("");
    if branch.is_empty() {
        return Ok(
            "Error: work integrate requires integration_ref, an existing branch name.".into(),
        );
    }
    let result = work
        .call(
            "work.integrate",
            work.surface(vec![("id", json!(id)), ("integration_ref", json!(branch))]),
        )
        .await?;
    Ok(format!(
        "Campaign {id} integrates on {} at {}.",
        result["integration_ref"].as_str().unwrap_or(branch),
        result["tip"].as_str().unwrap_or("")
    ))
}

/// Core composes every unblock reply, refusals included.
pub(super) async fn unblock(work: &Work<'_>) -> Result<String, ErrorBody> {
    let id = work.id.clone().unwrap_or_default();
    work.module_text("work.unblock", work.surface(vec![("id", json!(id))]))
        .await
}

pub(super) async fn spec(work: &Work<'_>) -> Result<String, ErrorBody> {
    let id = work.id.clone();
    let absolute = |path: &str| std::path::Path::new(path).is_absolute();
    let draft = work
        .arg_str("draft")
        .map(str::trim)
        .unwrap_or("")
        .to_owned();
    if work.arg("draft").is_some() && draft.is_empty() {
        return Ok("Error: work spec draft must be a non-empty absolute path.".into());
    }
    if draft.is_empty() && id.is_none() {
        return Ok("Error: work spec requires draft or id.".into());
    }
    if !draft.is_empty() && id.is_none() && work.arg("prompt").is_some() {
        return Ok("Error: work spec draft does not accept prompt.".into());
    }
    if !draft.is_empty() && id.is_none() && work.arg("prompt_file").is_some() {
        return Ok("Error: work spec draft does not accept prompt_file; refire a campaign id to rule on it.".into());
    }
    if !draft.is_empty() && !absolute(&draft) {
        return Ok("Error: work spec draft must be an absolute path.".into());
    }
    let prompt_file = work
        .arg_str("prompt_file")
        .map(str::trim)
        .unwrap_or("")
        .to_owned();
    if work.arg("prompt_file").is_some() && !absolute(&prompt_file) {
        let example = std::path::Path::new(&work.directory()).join("rulings.md");
        let example = if example.is_absolute() {
            example.to_string_lossy()
        } else if cfg!(windows) {
            r"C:\repo\rulings.md".into()
        } else {
            "/repo/rulings.md".into()
        };
        return Ok(format!("Error: work spec prompt_file must be an absolute path inside the calling session's repository, for example {example}."));
    }
    if !prompt_file.is_empty() && work.arg("prompt").is_some() {
        return Ok(
            "Error: work spec prompt_file cannot be combined with prompt; pass one rulings source."
                .into(),
        );
    }
    if let Some(id) = id.as_deref() {
        if !id.starts_with("ct_") {
            return Ok(format!("Error: work spec requires a ct_ id, got {id}."));
        }
    }
    if id.is_none() {
        return start_spec(
            work,
            json!({"prompt": format!("draft: {draft}"), "requestedKind": "spec"}),
        )
        .await;
    }
    let parsed = match refire::parse(work.arg_str("prompt").unwrap_or("")) {
        Ok(parsed) => parsed,
        Err(error) => return Ok(format!("Error: {error}")),
    };
    let id = id.unwrap_or_default();
    let rulings = if !parsed.body.is_empty()
        || parsed.evidence.is_some()
        || parsed.mint.is_some()
        || parsed.read_only.is_some()
        || parsed.fence_units.is_some()
        || !parsed.rulings_only.is_empty()
    {
        Some(save_prompt(
            &work.directory(),
            &id,
            &refire::ruling_file_content(&parsed),
            PromptKind::Rulings,
        )?)
    } else {
        None
    };
    let mut launch = defined(vec![
        ("prompt", json!("")),
        ("requestedKind", json!("spec")),
        ("refire", json!(id)),
        (
            "draft",
            if draft.is_empty() {
                Value::Null
            } else {
                json!(draft)
            },
        ),
        (
            "promptFile",
            if prompt_file.is_empty() {
                Value::Null
            } else {
                json!(prompt_file)
            },
        ),
        ("rulings", rulings.map(Value::from).unwrap_or(Value::Null)),
        (
            "integrationRef",
            parsed
                .integration_ref
                .map(Value::from)
                .unwrap_or(Value::Null),
        ),
    ]);
    match parsed.rounds {
        Some(0) => launch["mode"] = json!("mint_only"),
        Some(rounds) => launch["roundsCap"] = json!(rounds),
        None => {}
    }
    start_spec(work, launch).await
}

/// Start or refire a spec campaign through Athena, as the head. The two host
/// facts the plugin adds are filled the way the runner head's `athena` tool
/// fills them (see [`crate::runner_head_tool_runtime::athena`]).
async fn start_spec(work: &Work<'_>, mut params: Value) -> Result<String, ErrorBody> {
    let available_models = work
        .state
        .manager
        .routing_catalog_model_keys()
        .await
        .map_err(crate::runner_head_tool_runtime::athena::model_list_unavailable)?;
    params["callerKind"] = json!("primary");
    params["callerSession"] = json!(work.session());
    params["callerDirectory"] = json!(work.directory());
    params["callerHarness"] = json!(work.route.harness);
    params["callerProviderId"] = json!(
        crate::runner_head_tool_runtime::athena::caller_provider_id(work.route)
    );
    params["availableModels"] = json!(available_models);
    let mut result = work.call("athena.consult", params).await?;
    if result.is_object() {
        result["kind"] = json!("spec");
    }
    bound_spec_receipt(work.route, &result)
}

fn bound_spec_receipt(route: &RouteContext, receipt: &Value) -> Result<String, ErrorBody> {
    use prefrontal_base::tool_result_pages::result;

    let rendered = render_athena_start(receipt);
    let Some(id) = receipt["consultId"].as_str().filter(|id| !id.is_empty()) else {
        return Err(refused("invalid_tool_result", rendered));
    };
    if fits_tool_reply(&result(rendered.clone(), None, None)) {
        return Ok(rendered);
    }

    // The renderer's first line names the minted/adopted campaign and its
    // state, before any lists or paths that depend on the draft.
    let (outcome, details) = rendered.split_once('\n').unwrap_or((&rendered, ""));
    let root = route.caller_project_from_stamp_or_unstamped_route().folder;
    let saved = saved_work_reply(root, rendered.as_bytes(), ".md");
    let mut counts = String::new();
    if let Some(closed) = receipt["supersededParked"].as_array() {
        counts.push_str(&format!("{} parked campaigns superseded.\n", closed.len()));
    }
    for (field, label) in [
        ("includeEntries", "Evidence include entries"),
        ("includedFiles", "Frozen files"),
        ("skippedFiles", "Skipped files"),
        ("recordedChairRulingItems", "Recorded ruling items"),
    ] {
        if let Some(count) = receipt[field].as_u64() {
            counts.push_str(&format!("{label}: {count}.\n"));
        }
    }
    Ok(format!(
        "{outcome}\nThe rest of this reply was over the 64 KiB tool limit, so it is shortened here.\n{counts}{}{saved}\nFor campaign progress and evidence, run work(action=\"show\", id=\"{id}\").",
        work_reply_preview(details),
    ))
}

pub(super) fn bound_spec_refusal(
    route: &RouteContext,
    reply: Result<ProgramReply, ErrorBody>,
) -> Result<ProgramReply, ErrorBody> {
    let (payload, code, message, before_admission) = match &reply {
        Err(error) => (
            crate::codemode_head_runtime::refusal_payload(error),
            error.code.as_str(),
            error.message.as_str(),
            matches!(
                error.code.as_str(),
                "draft_invalid"
                    | "spec_draft_too_large"
                    | "evidence_path_refused"
                    | "spec_refire_rulings_invalid"
                    | "spec_refire_source_busy"
                    | "spec_refire_source_not_found"
                    | "spec_refire_source_not_terminal"
                    | "spec_refire_live_successor_exists"
            ),
        ),
        Ok(reply) if reply.error_code().is_some() => {
            // Prose spec refusals come from argument and rulings parsing,
            // before the call that might create a campaign.
            let payload = prefrontal_base::tool_result_pages::result(
                reply.text.clone(),
                reply.error_code(),
                reply.structured.clone(),
            );
            let code = reply
                .structured
                .as_ref()
                .and_then(|value| value["code"].as_str())
                .unwrap_or("tool_execution_failed");
            (payload, code, reply.text.as_str(), true)
        }
        Ok(_) => return reply,
    };
    if fits_tool_reply(&payload) {
        return reply;
    }
    let root = route.caller_project_from_stamp_or_unstamped_route().folder;
    let saved = saved_work_reply(root, payload.to_string().as_bytes(), ".json");
    let outcome = if before_admission {
        "No campaign was created."
    } else {
        // A store failure when assembling a refire receipt can happen after
        // the successor was committed. Don't turn that into a claim of refusal.
        "No campaign id was returned; check work(action=\"list\") before retrying."
    };
    Err(refused(
        code,
        format!(
            "{outcome} The refusal was over the 64 KiB tool limit, so only its start is shown.\n{}{saved}",
            work_reply_preview(message),
        ),
    ))
}

/// The front matter a spec refire's rulings may open with. This is a closed,
/// small language, not YAML: only the first delimited block is parsed, and
/// the ruling body's bytes are kept exactly.
mod refire {
    #[derive(Debug, Default)]
    pub(super) struct Refire {
        pub body: String,
        pub evidence: Option<Vec<String>>,
        /// `replace:` inside `evidence:`; `Some(true)` replaces the inherited
        /// list instead of adding to it. Kept as written for the rulings file.
        pub evidence_replace: Option<bool>,
        pub integration_ref: Option<String>,
        pub rounds: Option<u64>,
        pub mint: Option<String>,
        pub read_only: Option<Vec<String>>,
        pub fence_units: Option<usize>,
        /// Lines for keys that only the rulings file reader uses, kept word for
        /// word. That reader checks their values and names any mistake.
        pub rulings_only: Vec<String>,
    }

    fn scalar(value: &str, name: &str) -> Result<String, String> {
        let invalid = || format!("{name} must be a string");
        if value.starts_with('"') {
            return match serde_json::from_str::<serde_json::Value>(value) {
                Ok(serde_json::Value::String(text)) => Ok(text),
                _ => Err(invalid()),
            };
        }
        if let Some(rest) = value.strip_prefix('\'') {
            let inner = rest.strip_suffix('\'').ok_or_else(invalid)?;
            return Ok(inner.replace("''", "'"));
        }
        if value.is_empty() || value.contains(['[', ']', '{', '}']) {
            return Err(invalid());
        }
        Ok(value.to_owned())
    }

    fn flow_strings(inner: &str, name: &str) -> Result<Vec<String>, String> {
        if inner.trim().is_empty() {
            return Ok(Vec::new());
        }
        let chars: Vec<char> = inner.chars().collect();
        let mut tokens: Vec<String> = Vec::new();
        let mut start = 0;
        let mut quote: Option<char> = None;
        let mut i = 0;
        while i < chars.len() {
            let c = chars[i];
            match quote {
                Some('"') if c == '\\' => i += 1,
                Some('\'') if c == '\'' && chars.get(i + 1) == Some(&'\'') => i += 1,
                Some(q) if c == q => quote = None,
                Some(_) => {}
                None if c == '"' || c == '\'' => quote = Some(c),
                None if c == ',' => {
                    tokens.push(chars[start..i].iter().collect());
                    start = i + 1;
                }
                None => {}
            }
            i += 1;
        }
        tokens.push(chars[start.min(chars.len())..].iter().collect());
        let invalid = || format!("{name} must be a list of strings");
        if quote.is_some() || tokens.iter().any(|token| token.trim().is_empty()) {
            return Err(invalid());
        }
        let bare_literal = |token: &str| {
            !token.starts_with(['"', '\''])
                && (token == "true"
                    || token == "false"
                    || token == "null"
                    || token.split_once('.').map_or(
                        token.chars().all(|c| c.is_ascii_digit()),
                        |(whole, fraction)| {
                            !whole.is_empty()
                                && !fraction.is_empty()
                                && whole.chars().all(|c| c.is_ascii_digit())
                                && fraction.chars().all(|c| c.is_ascii_digit())
                        },
                    ))
        };
        if tokens.iter().any(|token| bare_literal(token.trim())) {
            return Err(invalid());
        }
        tokens
            .iter()
            .map(|token| scalar(token.trim(), name))
            .collect()
    }

    /// Split the inside of a one-line flow mapping (`replace: true, include:
    /// [a, b]`) at the commas between its fields, leaving commas inside a list
    /// or a quoted string alone.
    fn flow_mapping_fields(inner: &str) -> Vec<&str> {
        let mut fields = Vec::new();
        let mut depth = 0usize;
        let mut quote = None;
        let mut escaped = false;
        let mut start = 0;
        for (offset, c) in inner.char_indices() {
            match quote {
                Some('"') if escaped => escaped = false,
                Some('"') if c == '\\' => escaped = true,
                Some(q) if c == q => quote = None,
                Some(_) => {}
                None => match c {
                    '"' | '\'' => quote = Some(c),
                    '[' | '{' => depth += 1,
                    ']' | '}' => depth = depth.saturating_sub(1),
                    ',' if depth == 0 => {
                        fields.push(&inner[start..offset]);
                        start = offset + 1;
                    }
                    _ => {}
                },
            }
        }
        fields.push(&inner[start..]);
        fields
    }

    pub(super) fn parse(prompt: &str) -> Result<Refire, String> {
        let rest = match prompt
            .strip_prefix("---\n")
            .or_else(|| prompt.strip_prefix("---\r\n"))
        {
            Some(rest) => rest,
            None => {
                if prompt == "---" {
                    return Err("front matter requires a closing ---".into());
                }
                return Ok(Refire {
                    body: prompt.to_owned(),
                    ..Refire::default()
                });
            }
        };
        // The closing line is `---` at the start of a line, ending the line or the text.
        let mut offset = 0;
        let mut closing = None;
        for line in rest.split_inclusive('\n') {
            let bare = line.trim_end_matches('\n').trim_end_matches('\r');
            if bare == "---" {
                closing = Some((offset, offset + line.len()));
                break;
            }
            offset += line.len();
        }
        let (head_end, body_start) = closing.ok_or("front matter requires a closing ---")?;
        let mut result = Refire {
            body: rest[body_start..].to_owned(),
            ..Refire::default()
        };
        let mut seen = std::collections::HashSet::new();
        for line in rest[..head_end].lines() {
            if line.trim().is_empty() {
                continue;
            }
            let (key, raw) = line
                .split_once(':')
                .filter(|(key, _)| {
                    !key.is_empty() && key.chars().all(|c| c.is_ascii_lowercase() || c == '_')
                })
                .ok_or_else(|| format!("malformed front matter: {line}"))?;
            if !seen.insert(key.to_owned()) {
                return Err(format!("duplicate front matter {key}"));
            }
            let value = raw.trim();
            match key {
                "evidence" => {
                    const FORM: &str =
                        "evidence requires the one-line flow form { include: [...] }";
                    let inner = value
                        .strip_prefix('{')
                        .and_then(|value| value.strip_suffix('}'))
                        .ok_or(FORM)?;
                    let mut include = None;
                    for field in flow_mapping_fields(inner) {
                        let (name, raw) = field.split_once(':').ok_or(FORM)?;
                        let raw = raw.trim();
                        match name.trim() {
                            "include" if include.is_none() => {
                                let list = raw
                                    .strip_prefix('[')
                                    .and_then(|value| value.strip_suffix(']'))
                                    .ok_or(FORM)?;
                                include = Some(flow_strings(list, "evidence.include")?);
                            }
                            "replace" if result.evidence_replace.is_none() => {
                                result.evidence_replace = Some(match raw {
                                    "true" => true,
                                    "false" => false,
                                    other => {
                                        return Err(format!(
                                            "evidence.replace must be true or false, got {other}"
                                        ))
                                    }
                                });
                            }
                            name @ ("include" | "replace") => {
                                return Err(format!("duplicate front matter evidence.{name}"))
                            }
                            _ => return Err(FORM.into()),
                        }
                    }
                    result.evidence = Some(include.ok_or(FORM)?);
                }
                "read_only" => {
                    let inner = value
                        .strip_prefix('[')
                        .and_then(|value| value.strip_suffix(']'))
                        .ok_or("read_only requires the one-line flow form [path, dir/]")?;
                    result.read_only = Some(flow_strings(inner, "read_only")?);
                }
                "mint" => {
                    let mint = scalar(value, key)?;
                    if mint != "auto" && mint != "owner" {
                        return Err(format!("mint must be auto or owner, got {mint}"));
                    }
                    result.mint = Some(mint);
                }
                "integration_ref" => {
                    let reference = scalar(value, key)?;
                    if reference.trim().is_empty() {
                        return Err("integration_ref must be non-empty".into());
                    }
                    result.integration_ref = Some(reference);
                }
                "rounds" => {
                    let rounds = value
                        .parse::<u64>()
                        .ok()
                        .filter(|_| value.chars().all(|c| c.is_ascii_digit()) && !value.is_empty())
                        .filter(|rounds| *rounds <= 9_007_199_254_740_991)
                        .ok_or("rounds must be an integer >= 0")?;
                    result.rounds = Some(rounds);
                }
                "fence_units" => {
                    result.fence_units = Some(
                        prefrontal_core::campaign::spec::parse_spec_fence_units(value)?,
                    );
                }
                "model" | "iq" | "eq" | "withdraw" => {
                    result.rulings_only.push(line.trim_end().to_owned());
                }
                other => return Err(format!("unknown front matter {other}")),
            }
        }
        Ok(result)
    }

    pub(super) fn ruling_file_content(parsed: &Refire) -> String {
        let quoted = |values: &[String]| {
            values
                .iter()
                .map(|value| serde_json::Value::from(value.as_str()).to_string())
                .collect::<Vec<_>>()
                .join(", ")
        };
        let mut fields = Vec::new();
        if let Some(evidence) = &parsed.evidence {
            let replace = parsed
                .evidence_replace
                .map(|replace| format!("replace: {replace}, "))
                .unwrap_or_default();
            fields.push(format!(
                "evidence: {{ {replace}include: [{}] }}",
                quoted(evidence)
            ));
        }
        if let Some(mint) = &parsed.mint {
            fields.push(format!("mint: {mint}"));
        }
        if let Some(read_only) = &parsed.read_only {
            fields.push(format!("read_only: [{}]", quoted(read_only)));
        }
        if let Some(units) = parsed.fence_units {
            fields.push(format!("fence_units: {units}"));
        }
        fields.extend(parsed.rulings_only.iter().cloned());
        let head = if fields.is_empty() {
            String::new()
        } else {
            format!("---\n{}\n---\n", fields.join("\n"))
        };
        head + &parsed.body
    }
}

#[cfg(test)]
mod tests {
    use super::refire::{parse, ruling_file_content};

    #[test]
    fn refire_front_matter_parses_and_keeps_the_body_bytes() {
        let parsed = parse("---\nrounds: 0\nintegration_ref: campaign/x\nevidence: { include: [\"a.rs\", 'b c.md'] }\nread_only: [src/, \"docs/x.md\"]\nmint: owner\n---\nR1: keep it.\n").unwrap();
        assert_eq!(parsed.rounds, Some(0));
        assert_eq!(parsed.integration_ref.as_deref(), Some("campaign/x"));
        assert_eq!(
            parsed.evidence,
            Some(vec!["a.rs".to_owned(), "b c.md".to_owned()])
        );
        assert_eq!(
            parsed.read_only,
            Some(vec!["src/".to_owned(), "docs/x.md".to_owned()])
        );
        assert_eq!(parsed.mint.as_deref(), Some("owner"));
        assert_eq!(parsed.body, "R1: keep it.\n");
        assert_eq!(
            ruling_file_content(&parsed),
            "---\nevidence: { include: [\"a.rs\", \"b c.md\"] }\nmint: owner\nread_only: [\"src/\", \"docs/x.md\"]\n---\nR1: keep it.\n"
        );
        assert_eq!(parse("plain ruling").unwrap().body, "plain ruling");
    }

    /// `replace:` survives into the rulings file, where it decides whether the
    /// list replaces the inherited one; without it the list is added.
    #[test]
    fn refire_evidence_replace_flag_survives_into_the_rulings_file() {
        let parsed =
            parse("---\nevidence: { replace: true, include: [\"a, b.md\", c.md] }\n---\nR1\n")
                .unwrap();
        assert_eq!(parsed.evidence_replace, Some(true));
        assert_eq!(
            parsed.evidence,
            Some(vec!["a, b.md".to_owned(), "c.md".to_owned()])
        );
        assert_eq!(
            ruling_file_content(&parsed),
            "---\nevidence: { replace: true, include: [\"a, b.md\", \"c.md\"] }\n---\nR1\n"
        );
        let cleared = parse("---\nevidence: { include: [], replace: true }\n---\n").unwrap();
        assert_eq!(
            ruling_file_content(&cleared),
            "---\nevidence: { replace: true, include: [] }\n---\n"
        );
        let added = parse("---\nevidence: { include: [c.md] }\n---\n").unwrap();
        assert_eq!(added.evidence_replace, None);
        assert_eq!(
            ruling_file_content(&added),
            "---\nevidence: { include: [\"c.md\"] }\n---\n"
        );
        for (prompt, error) in [
            (
                "---\nevidence: { replace: yes, include: [a] }\n---\n",
                "evidence.replace must be true or false, got yes",
            ),
            (
                "---\nevidence: { replace: true, replace: false, include: [a] }\n---\n",
                "duplicate front matter evidence.replace",
            ),
            (
                "---\nevidence: { replace: true }\n---\n",
                "evidence requires the one-line flow form { include: [...] }",
            ),
        ] {
            assert_eq!(parse(prompt).unwrap_err(), error, "{prompt}");
        }
    }

    #[test]
    fn refire_fence_units_control_survives_without_ruling_prose() {
        let input = "---\nfence_units: 12\n---\n";
        let parsed = parse(input).unwrap();
        assert_eq!(parsed.fence_units, Some(12));
        assert!(parsed.body.is_empty());
        assert_eq!(ruling_file_content(&parsed), input);
        for invalid in ["0", "33", "1.5", "'12'"] {
            let error = parse(&format!("---\nfence_units: {invalid}\n---\n")).unwrap_err();
            assert!(error.contains("fence_units must be an integer from 1 to 32"));
        }
    }

    /// The slice model and scores typed inline must reach the rulings file, whose
    /// reader applies them, also when the prompt holds no ruling text.
    #[test]
    fn refire_slice_demand_and_withdraw_reach_the_rulings_file_reader() {
        let input =
            "---\nmint: owner\nmodel: example/model-a:xhigh\niq: 80\neq: 5\nwithdraw: [R1]\n---\n";
        let parsed = parse(input).unwrap();
        assert!(parsed.body.is_empty());
        let file = ruling_file_content(&parsed);
        assert_eq!(file, input);
        let read =
            prefrontal_campaign::spec::runtime::parse_spec_ruling_file_parts(&file, "rulings.md")
                .unwrap();
        assert_eq!(
            read.slice_demand.model.as_deref(),
            Some("example/model-a:xhigh")
        );
        assert_eq!(
            (read.slice_demand.iq, read.slice_demand.eq),
            (Some(80), Some(5))
        );
        assert_eq!(read.withdraw, ["R1"]);
        assert_eq!(
            parse("---\nmodel: a/b\nmodel: c/d\n---\n").unwrap_err(),
            "duplicate front matter model"
        );
        let invalid = ruling_file_content(&parse("---\niq: 101\n---\n").unwrap());
        assert!(
            prefrontal_campaign::spec::runtime::parse_spec_ruling_file_parts(
                &invalid,
                "rulings.md"
            )
            .is_err()
        );
    }

    #[test]
    fn refire_front_matter_refuses_what_it_does_not_know() {
        for (prompt, error) in [
            ("---", "front matter requires a closing ---"),
            (
                "---\nrounds: 1\nno close",
                "front matter requires a closing ---",
            ),
            ("---\ncolor: red\n---\n", "unknown front matter color"),
            (
                "---\nrounds: 1\nrounds: 2\n---\n",
                "duplicate front matter rounds",
            ),
            ("---\nrounds: -1\n---\n", "rounds must be an integer >= 0"),
            (
                "---\nmint: later\n---\n",
                "mint must be auto or owner, got later",
            ),
            (
                "---\nread_only: [1, x]\n---\n",
                "read_only must be a list of strings",
            ),
            (
                "---\nevidence: [a]\n---\n",
                "evidence requires the one-line flow form { include: [...] }",
            ),
        ] {
            assert_eq!(parse(prompt).unwrap_err(), error, "{prompt}");
        }
    }
}
