//! `athena` for a head hosted by an llm-runner: start a durable consult through
//! `athena.consult`, or use the core operations that inspect and control it.
//!
//! `athena.consult` takes two facts from hosts that a runner head does not have:
//! - `callerProviderId`, the calling process's identity. Core uses it only to
//!   find the caller's project layer (falling back to `callerDirectory`) and
//!   records it on the consult; the completion wake reaches the head through
//!   the inbox, which sends it to the runner. A runner head sends
//!   `runner-head:<agent id>`, which names no process, so core uses the caller
//!   directory.
//! - `availableModels`, the host's discovered models. Athena's classifier and
//!   panel run on Broca, whose seats routing chooses from Broca-served routes,
//!   not from this list; `athena.consult` still requires it to be non-empty.
//!   A runner head sends every model routing's live catalog knows.

use super::tool_refusal;
use super::*;

/// The provider identity a runner head's consult records. It names no plugin
/// process, so core resolves the caller's project from its directory.
pub(crate) fn caller_provider_id(route: &RouteContext) -> String {
    let agent = route
        .scope
        .as_ref()
        .and_then(|scope| scope.attributes.agent_id.as_deref())
        .unwrap_or(&route.session);
    format!("runner-head:{agent}")
}

pub(super) async fn athena(
    state: &CoreState,
    route: &RouteContext,
    args: &Value,
    now: i64,
) -> Result<ProgramReply, ErrorBody> {
    let action = args["action"].as_str().unwrap_or("start");
    if args.get("offset").is_some() && !matches!(action, "show" | "list") {
        return Err(invalid_argument(
            "offset works only with athena show or list.",
        ));
    }
    if action == "start" {
        if args.get("consult_id").is_some() {
            return Err(invalid_argument(
                "start takes prompt, with optional evidence and panel_context; consult_id is only for show, pause, resume and cancel.",
            ));
        }
        return start(state, route, args).await;
    }
    if ["prompt", "evidence", "panel_context"]
        .iter()
        .any(|field| args.get(*field).is_some())
    {
        return Err(invalid_argument(&format!(
            "{action} takes no prompt, evidence or panel_context; those are only for start."
        )));
    }
    match (action, trimmed(&args["consult_id"])) {
        ("list", None) if args.get("consult_id").is_none() => {
            view(state, route, action, None, now).await?.page_read(args)
        }
        ("show", Some(id)) => show(state, route, id, now).await?.page_read(args),
        ("pause" | "resume" | "cancel", Some(id)) => {
            view(state, route, action, Some(id), now).await
        }
        _ => Err(invalid_argument(
            "list takes no consult_id; show, pause, resume and cancel each need consult_id.",
        )),
    }
}

/// Routing couldn't list the models a consult or campaign may use. Nothing was started, and
/// a saved refire stays usable, so the call can simply be sent again.
pub(crate) fn model_list_unavailable(error: String) -> ErrorBody {
    ErrorBody::new(
        "routing_unavailable",
        format!(
            "Routing couldn't list the available models, so nothing was started: {error}. \
             Send the same call again in a minute."
        ),
    )
}

async fn start(
    state: &CoreState,
    route: &RouteContext,
    args: &Value,
) -> Result<ProgramReply, ErrorBody> {
    // The served schema already refused unknown keys and malformed values.
    // The caller is the head itself, so it is a primary session.
    let prompt = args["prompt"].as_str().map(str::trim).unwrap_or("");
    if prompt.is_empty() {
        return Ok(tool_refusal(
            "Error: athena requires prompt.",
            "invalid_argument",
        ));
    }
    let available_models = state
        .manager
        .routing_catalog_model_keys()
        .await
        .map_err(model_list_unavailable)?;
    let mut params = json!({
        "prompt": prompt,
        "callerKind": "primary",
        "callerSession": route.session,
        "callerProviderId": caller_provider_id(route),
        "callerDirectory": caller_directory(route),
        "callerHarness": route.harness,
        "availableModels": available_models,
    });
    if let Some(context) = args.get("panel_context") {
        params["panelContext"] = context.clone();
    }
    if let Some(evidence) = args.get("evidence") {
        params["evidence"] = evidence.clone();
    }
    let result = crate::core_op(state, route, crate::operations::Op::AthenaConsult, params).await?;
    let text = render_athena_start(&result);
    Ok(if text.starts_with("Error:") {
        tool_refusal(&text, "invalid_argument")
    } else {
        ProgramReply::text(text)
    })
}

/// One consult's page. A single `athena.get_consult` reply both tells a spec campaign
/// from a consult and supplies the page: building it loads the consult's whole evidence.
async fn show(
    state: &CoreState,
    route: &RouteContext,
    id: &str,
    now: i64,
) -> Result<ProgramReply, ErrorBody> {
    use prefrontal_base::athena_render;

    if !crate::authority::can_read_consult(state, route, id)? {
        return Ok(ProgramReply::text(athena_render::render_not_found(id)));
    }
    let detail = match crate::core_op(
        state,
        route,
        crate::operations::Op::AthenaGetConsult,
        json!({"consultId": id}),
    )
    .await
    {
        Ok(detail) => detail,
        Err(error)
            if error.message.contains("consult ") && error.message.contains(" was not found") =>
        {
            return Ok(ProgramReply::text(athena_render::render_not_found(id)));
        }
        Err(error) => return Err(error),
    };
    // Before its request is classified a spec's `kind` reads "unclassified", but only
    // specs carry `validationOnly`.
    if detail["kind"] == "spec" || detail["validationOnly"].is_boolean() {
        return Err(spec_not_consult(id, "show"));
    }
    athena_render::render_view(&json!({
        "operation": "detail",
        "now_ms": now,
        "consult_id": id,
        "reply": detail,
    }))
    .map(ProgramReply::text)
    .map_err(|error| ErrorBody::new(error.code, error.message))
}

fn spec_not_consult(id: &str, action: &str) -> ErrorBody {
    invalid_argument(&format!(
        "{id} is a spec campaign, not a consult; use work(action=\"{action}\", id=\"{id}\") for it."
    ))
}

/// The caller's consult list, or a pause, resume or cancel of one consult.
async fn view(
    state: &CoreState,
    route: &RouteContext,
    action: &str,
    consult_id: Option<&str>,
    now: i64,
) -> Result<ProgramReply, ErrorBody> {
    let manager = |op, params| crate::core_op(state, route, op, params);
    if let Some(id) = consult_id {
        // Specs have ct_ ids too; only the stored kind tells them apart.
        let kind = state.store.get_consult_kind(id).map_err(|error| {
            let error = op_error::ManagerOpError::store(error);
            ErrorBody::new(error.code, error.message)
        })?;
        match kind {
            Some(prefrontal_core::consult::types::ConsultKind::Spec) => {
                return Err(spec_not_consult(id, action));
            }
            Some(_) => {}
            // An id without a consult has no owner either. Say that it doesn't
            // exist, not that somebody else started it.
            None => {
                return Ok(ProgramReply::text(
                    prefrontal_base::athena_render::render_not_found(id),
                ));
            }
        }
    }
    let reply = match action {
        "cancel" => {
            manager(
                crate::operations::Op::AthenaCancelView,
                json!({"consultId": consult_id}),
            )
            .await?
        }
        "pause" | "resume" => {
            manager(
                if action == "pause" {
                    crate::operations::Op::AthenaPause
                } else {
                    crate::operations::Op::AthenaResume
                },
                json!({"consultId":consult_id,"callerSessionID":route.session}),
            )
            .await?
        }
        _ => {
            manager(
                crate::operations::Op::AthenaRenderView,
                json!({
                    "operation": "list",
                    "callerSession": route.session,
                    "nowMs": now,
                }),
            )
            .await?
        }
    };
    Ok(ProgramReply::text(codemode_head_runtime::text(reply)?))
}

/// The reply the caller reads after starting a consult: which consult
/// started, whether it joined one already running for the same request, any
/// parked campaign it closed, the evidence, mint and ruling notes a spec
/// re-run reports, and how the result arrives.
pub(crate) fn render_athena_start(result: &Value) -> String {
    let empty = serde_json::Map::new();
    let reply = result.as_object().unwrap_or(&empty);
    let text = |field: &str| {
        reply
            .get(field)
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
    };
    let Some(consult_id) = text("consultId") else {
        let keys: Vec<&str> = reply.keys().map(String::as_str).collect();
        return format!(
            "Error: athena.consult did not return a consult id (reply fields: {}).",
            if keys.is_empty() {
                "none".to_owned()
            } else {
                keys.join(", ")
            }
        );
    };
    let state = text("state").unwrap_or("running");
    let mut lines = vec![if reply.get("adopted") == Some(&Value::Bool(true)) {
        format!("Consult {consult_id} was already running for this request ({state}); this call joined it instead of starting another.")
    } else {
        format!("Consult {consult_id} started ({state}).")
    }];
    let is_spec = text("kind") == Some("spec");
    if is_spec {
        if let (Some(root), Some(commit)) = (text("specRoot"), text("specEvidenceCommit")) {
            let short = commit.get(..12).unwrap_or(commit);
            lines.push(format!("It runs in {root} at {short}."));
        }
        if let Some(line) = render_spec_attached_evidence(&result["specAttachedEvidence"]) {
            lines.push(line);
        }
        if let Some(line) = render_spec_skipped_evidence(
            &result["specSkippedEvidence"],
            text("evidenceInForce").is_some(),
        ) {
            lines.push(line);
        }
    }
    let trimmed = |field: &str| {
        reply
            .get(field)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
    };
    if let Some(notice) = trimmed("notice") {
        lines.push(notice.to_owned());
    } else if let Some(superseded) = reply
        .get("supersededParked")
        .and_then(Value::as_array)
        .filter(|ids| !ids.is_empty())
    {
        let ids: Vec<String> = superseded.iter().map(js_text).collect();
        lines.push(format!(
            "Closed parked campaign(s) {} as superseded by {consult_id}.",
            ids.join(", ")
        ));
    }
    for field in [
        "evidencePin",
        "evidenceInForce",
        "mintInForce",
        "rulingRepeats",
        "rulingRecordings",
    ] {
        if let Some(value) = trimmed(field) {
            lines.push(value.to_owned());
        }
    }
    for field in ["includeEntries", "includedFiles"] {
        if let Some(number) = reply.get(field).filter(|value| value.is_number()) {
            lines.push(format!("{field}: {}", js_text(number)));
        }
    }
    if let Some(path) = trimmed("rulingApplicationReportPath") {
        // The ruling pass runs after the refire reply, so a campaign parked
        // for seating (or any other pre-pass hold) has no report file yet.
        // Name it as pending so the calling head does not read a missing file.
        // Staging and finalization only write the file (see
        // stage_spec_ruling_application_report and
        // finalize_spec_ruling_application_report); neither posts a wake or
        // notice for the report itself, so the calling head's next signal is the
        // completion wake below (or the park ask that already woke it).
        if std::path::Path::new(path).is_file() {
            lines.push(format!(
                "Ruling application report (written before review; not a round): {path}"
            ));
        } else {
            lines.push(format!(
                "Ruling application report (written before review; not a round): not written yet. It goes to {path} when the ruling pass runs, with no separate wake when it lands."
            ));
        }
    }
    lines.push(if is_spec {
        format!("You'll be woken when it finishes; work(action=\"show\", id=\"{consult_id}\") shows progress.")
    } else {
        format!("You'll be woken when it finishes; athena(action=\"show\", consult_id=\"{consult_id}\") shows progress.")
    });
    lines.join("\n")
}

/// From here on some of the models that review campaigns can't read the attached files
/// together with the prompt and what the evidence step adds.
const LARGE_ATTACHMENT_TOKENS: u64 = 300_000;

/// The size is known before anything is asked of a model. The reviewers are chosen only after the
/// evidence step, which can wait hours for a free account, so an owner has to see it here.
fn render_spec_attached_evidence(attached: &Value) -> Option<String> {
    let files = attached["files"].as_u64()?;
    let tokens = attached["tokens"].as_u64()?;
    let plural = if files == 1 { "" } else { "s" };
    let mut line = format!("Attached: {files} file{plural}, about {tokens} tokens.");
    if tokens > LARGE_ATTACHMENT_TOKENS {
        let largest = attached["largest"]
            .as_array()?
            .iter()
            .filter_map(|file| {
                Some(format!(
                    "{} ({})",
                    file["path"].as_str()?,
                    file["tokens"].as_u64()?
                ))
            })
            .collect::<Vec<_>>()
            .join(", ");
        line.push_str(&format!(
            " Not every review model can read that much, so the campaign can wait longer for its reviewers, or fail. If they don't need all of it, cancel the campaign and fire it again with less. The largest: {largest}."
        ));
    }
    Some(line)
}

fn render_spec_skipped_evidence(skipped: &Value, refire: bool) -> Option<String> {
    let mut files = skipped["files"]
        .as_array()?
        .iter()
        .filter_map(|file| {
            let path = file["path"].as_str()?;
            let reason = file["reason"].as_str()?;
            Some(format!("{path} ({reason})"))
        })
        .collect::<Vec<_>>();
    if files.is_empty() {
        return None;
    }
    if let Some(remaining) = skipped["remaining"].as_u64().filter(|count| *count > 0) {
        files.push(format!("and {remaining} more"));
    }
    let mut line = format!("Left out of the evidence: {}.", files.join(", "));
    if refire {
        line.push_str(" The slices won't get them either.");
    }
    Some(line)
}

/// A JSON value as JavaScript's string conversion shows it: strings bare,
/// whole numbers without a fraction.
fn js_text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Number(number) => match number.as_f64() {
            Some(float) if float.fract() == 0.0 && float.abs() < 1e15 => {
                format!("{}", float as i64)
            }
            _ => number.to_string(),
        },
        other => other.to_string(),
    }
}

#[cfg(test)]
mod start_reply_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn spec_start_names_root_commit_and_skipped_evidence() {
        let mut receipt = json!({
            "consultId": "ct_selected",
            "kind": "spec",
            "specRoot": "/projects/other folder",
            "specEvidenceCommit": "0123456789abcdef0123456789abcdef01234567",
            "specSkippedEvidence": {
                "files": [
                    {"path": "references/fixture.bin", "reason": "binary"},
                    {"path": "references/screenshot.png", "reason": "too large"},
                ],
                "remaining": 3,
            },
        });
        let rendered = render_athena_start(&receipt);
        let lines = rendered.lines().collect::<Vec<_>>();
        assert_eq!(
            lines[1],
            "It runs in /projects/other folder at 0123456789ab."
        );
        assert_eq!(lines[2], "Left out of the evidence: references/fixture.bin (binary), references/screenshot.png (too large), and 3 more.");

        receipt["evidenceInForce"] = json!("evidence: inherited from ct_source");
        assert!(
            render_athena_start(&receipt).contains("and 3 more. The slices won't get them either.")
        );

        receipt["kind"] = json!("verdict");
        receipt.as_object_mut().unwrap().remove("evidenceInForce");
        assert_eq!(render_athena_start(&receipt), "Consult ct_selected started (running).\nYou'll be woken when it finishes; athena(action=\"show\", consult_id=\"ct_selected\") shows progress.");
    }

    #[test]
    fn a_campaigns_start_names_the_size_of_its_attached_files() {
        let start = |files: u64, tokens: u64| {
            render_athena_start(&json!({
                "consultId":"ct_sized", "state":"running", "kind":"spec",
                "specAttachedEvidence":{"files":files, "tokens":tokens, "largest":[
                    {"path":"src/engine.rs", "tokens":32_397},
                    {"path":"src/origin.rs", "tokens":26_228}]},
            }))
        };
        assert!(start(1, 900).contains("Attached: 1 file, about 900 tokens.\n"));
        let large = start(66, 427_815);
        assert!(large.contains("Attached: 66 files, about 427815 tokens. Not every review model"));
        assert!(large.contains("The largest: src/engine.rs (32397), src/origin.rs (26228)."));
    }

    /// A parked refire names a ruling report that does not exist yet (both the
    /// file and its parent directory are missing while parked for seating).
    /// The reply must say pending instead of naming it as written.
    #[test]
    fn missing_ruling_report_renders_pending() {
        let dir = prefrontal_core_store::ScratchDir::new("refire-ruling-report-pending");
        let missing = dir
            .join("task-outputs")
            .join("consult-ct_pending")
            .join("ruling-application.md");
        let missing = missing.to_string_lossy().into_owned();
        assert!(!std::path::Path::new(&missing).is_file());
        let rendered = render_athena_start(&json!({
            "consultId": "ct_pending",
            "kind": "spec",
            "rulingApplicationReportPath": missing,
        }));
        assert!(
            rendered.contains(&format!(
                "not written yet. It goes to {missing} when the ruling pass runs"
            )),
            "{rendered}"
        );
        assert!(
            rendered.contains("with no separate wake when it lands"),
            "{rendered}"
        );
        assert!(
            !rendered.contains(&format!(
                "Ruling application report (written before review; not a round): {missing}"
            )),
            "{rendered}"
        );
    }

    #[test]
    fn existing_ruling_report_keeps_current_line() {
        let dir = prefrontal_core_store::ScratchDir::new("refire-ruling-report-present");
        let path = dir.join("ruling-application.md");
        std::fs::write(&path, "# report\n").unwrap();
        let path = path.to_string_lossy().into_owned();
        let rendered = render_athena_start(&json!({
            "consultId": "ct_present",
            "kind": "spec",
            "rulingApplicationReportPath": path,
        }));
        assert!(
            rendered.contains(&format!(
                "Ruling application report (written before review; not a round): {path}"
            )),
            "{rendered}"
        );
        assert!(!rendered.contains("not written yet"), "{rendered}");
    }
}
