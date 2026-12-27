//! Store-backed management operations and their reply hooks.

use super::{runtime::prepare_data, *};

mod handlers;
pub(crate) use handlers::{call, review_error, StoreContext};

fn project_root(route: Option<&RouteContext>) -> Option<PathBuf> {
    route
        .and_then(|route| route.caller_project_from_stamp_or_unstamped_route().folder)
        .map(Path::to_path_buf)
}

async fn verified_words(
    request: &Request<'_>,
) -> Result<Vec<prefrontal_core::attestation::VerifiedWords>, HandlerOutcome> {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    Ok(
        if let Some(refs) = attestation_runtime::send_references(&envelope.method, &envelope.params)
        {
            let Some(route) = route_context.as_ref() else {
                let error = prefrontal_core_module::attestation::refusal("attest_sender_missing");
                return Err(error_outcome(error.code, error.message));
            };
            match attestation_runtime::resolve(&state, route, &route.session, Some(refs), None)
                .await
            {
                Ok(words) => words,
                Err(error) => return Err(error_outcome(error.code, error.message)),
            }
        } else {
            Vec::new()
        },
    )
}

pub(super) async fn rooms(mut request: Request<'_>, op: Op) -> HandlerOutcome {
    if let Err(refusal) = prepare_data(&mut request).await {
        return refusal;
    }
    let _live = request.track_data();
    let verified_words = match verified_words(&request).await {
        Ok(words) => words,
        Err(refusal) => return refusal,
    };
    let Request {
        state,
        route_context,
        ctx,
        envelope,
        ..
    } = request;
    let route_project_root = project_root(route_context.as_ref());
    let caller_directory = envelope
        .params
        .get("callerDirectory")
        .and_then(Value::as_str)
        .unwrap_or("");
    let last_route = if caller_directory.is_empty() {
        None
    } else {
        Some(encode_room_last_route(
            ctx.route_handle().channel,
            caller_directory,
        ))
    };
    let signal_seq = room_signal_seq(&envelope.method, &envelope.params);
    match dispatch::dispatch_room_with_attestation(
        op,
        envelope.params,
        &state.store,
        route_project_root.as_deref(),
        last_route,
        &verified_words,
    ) {
        Ok(result) => {
            // Room ops return here, before the generic dispatch's push hooks.
            // A room's mention pushes are queued by the store in the
            // transaction that commits the post, never planned from a reply.
            if let Some(retire) = result.retire_hint {
                if let Err(error) = state.manager.rooms.retire_room_hint(
                    &retire.member,
                    &retire.room_id,
                    retire.watermark_seq,
                ) {
                    eprintln!("[rooms] room hint retirement failed: {error}");
                }
            }
            result_outcome(result.value)
        }
        Err(op_err) => {
            let op_err = if operator_app_authority::operator_app(route_context.as_ref()) {
                op_err
            } else {
                dispatch::room_ids::without_app_facts(op_err)
            };
            room_op_error_outcome(op_err, signal_seq)
        }
    }
}

pub(super) async fn board_read(mut request: Request<'_>, op: Op) -> HandlerOutcome {
    if let Err(refusal) = prepare_data(&mut request).await {
        return refusal;
    }
    let _live = request.track_data();
    let _verified_words = match verified_words(&request).await {
        Ok(words) => words,
        Err(refusal) => return refusal,
    };
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    let route_project_root = project_root(route_context.as_ref());
    let verified_root = if ask_method_needs_verified_root(&envelope.method) {
        route_context
            .as_ref()
            .and_then(|route| knowhow_route_root(route, &state.store))
    } else {
        None
    };
    let route_identity_context = if ask_method_needs_verified_root(&envelope.method) {
        verified_root.as_deref()
    } else {
        route_project_root.as_deref()
    };
    // Compatibility dispatch receives the stamped binding snapshot selected
    // by this route handle. It never recovers a scope from request fields.
    let route_binding_snapshot = route_context
        .as_ref()
        .and_then(RouteContext::binding_snapshot);
    fleet_share::board::refresh_read(&state, &envelope);
    // A board read can render a board whose counter moved (tens of
    // milliseconds each) or wait for another reader's render of the
    // same board. Both block a thread, so they run on the blocking
    // pool rather than on an async worker.
    let store = Arc::clone(&state.store);
    let method = envelope.method.clone();
    let params = envelope.params;
    let root = route_identity_context.map(Path::to_path_buf);
    let principal = bound_session(route_context.as_ref()).map(str::to_owned);
    let paired_app = paired_app_caller(route_context.as_ref());
    match tokio::task::spawn_blocking(move || {
        prefrontal_core::write_ledger::with_store_label(method.clone(), || {
            call(
                op,
                params,
                &store,
                StoreContext {
                    route_project_root: root.as_deref(),
                    principal: principal.as_deref(),
                    route_binding: route_binding_snapshot.as_ref(),
                    operator_app: paired_app,
                    ..StoreContext::default()
                },
            )
        })
    })
    .await
    {
        Ok(Ok(result)) => result_outcome(result),
        Ok(Err(op_err)) => op_error_outcome(op_err),
        Err(error) => error_outcome(
            "executor_error",
            format!("board read worker failed: {error}"),
        ),
    }
}

pub(super) async fn artifact_range(mut request: Request<'_>, op: Op) -> HandlerOutcome {
    if let Err(refusal) = prepare_data(&mut request).await {
        return refusal;
    }
    let _live = request.track_data();
    let _verified_words = match verified_words(&request).await {
        Ok(words) => words,
        Err(refusal) => return refusal,
    };
    let Request {
        state,
        route_context,
        ctx,
        envelope,
        ..
    } = request;
    let route_binding_snapshot = route_context
        .as_ref()
        .and_then(RouteContext::binding_snapshot);
    let artifact_principal = bound_session(route_context.as_ref());
    // Module and operator grants read the daemon-stamped route context, not the agent principal.
    let read = dispatch::artifact_range::ReadContext {
        store: &state.store,
        principal: artifact_principal,
        binding: route_binding_snapshot.as_ref(),
        caller_route: route_context.as_ref(),
    };
    match op {
        Op::ArtifactStat => dispatch::artifact_range::stat(envelope.params, read),
        Op::ArtifactReadRange => dispatch::artifact_range::read_range(&ctx, envelope.params, read),
        _ => unreachable!("artifact range route accepts only stat and read range"),
    }
}

#[derive(Clone, Copy)]
pub(super) enum StoreOp {
    Compatibility,
    Peer,
    Upload,
    BoardUpdate,
}

pub(super) async fn serve(mut request: Request<'_>, op: Op, kind: StoreOp) -> HandlerOutcome {
    let filing_head = match prepare_data(&mut request).await {
        Ok(filing_head) => filing_head,
        Err(refusal) => return refusal,
    };
    let _live = request.track_data();
    let verified_words = match verified_words(&request).await {
        Ok(words) => words,
        Err(refusal) => return refusal,
    };
    let Request {
        handler,
        state,
        route_context,
        envelope,
        ..
    } = request;
    let route_project_root = project_root(route_context.as_ref());
    if matches!(kind, StoreOp::Peer) {
        if let Some(route) = route_context.as_ref() {
            if let Some(result) = dispatch::dispatch_workspace_peer(
                &state,
                route,
                op,
                &envelope.params,
                &verified_words,
            )
            .await
            {
                return match result {
                    Ok(value) => result_outcome(value),
                    Err(error) => op_error_outcome(error),
                };
            }
        }
    }
    let verified_root = if ask_method_needs_verified_root(&envelope.method) {
        route_context
            .as_ref()
            .and_then(|route| knowhow_route_root(route, &state.store))
    } else {
        None
    };
    let route_identity_context = if ask_method_needs_verified_root(&envelope.method) {
        verified_root.as_deref()
    } else {
        route_project_root.as_deref()
    };
    // Compatibility dispatch receives the stamped binding snapshot selected
    // by this route handle. It never recovers a scope from request fields.
    let route_binding_snapshot = route_context
        .as_ref()
        .and_then(RouteContext::binding_snapshot);
    let push_params = if envelope.method == prefrontal_base::attachments::commands::APPEND {
        Value::Null
    } else {
        envelope.params.clone()
    };
    let mut artifact_principal = bound_session(route_context.as_ref()).map(str::to_owned);
    let artifact_seal_was_open = envelope.method == prefrontal_core_module::artifacts_v2::OP_SEAL
        && envelope
            .params
            .get("artifact_id")
            .and_then(Value::as_str)
            .and_then(|artifact_id| state.store.artifact(artifact_id).ok().flatten())
            .is_some_and(|record| !record.sealed);
    let mut clock = if envelope.method == "ask.list_pending_for_user" {
        Some(handler.inner.phone_watches.snapshot_clock().await)
    } else {
        None
    };
    // A head outside an operator route gets excerpts. Operator reads and
    // watches serve full records within the app's bounded window.
    let head_ask_session = (envelope.method == "ask.list_pending_for_user"
        && !operator_app_authority::operator_route(route_context.as_ref())
        && envelope.params["callerIsHead"].as_bool() == Some(true))
    .then(|| envelope.params["callerSession"].as_str())
    .flatten();
    let ask_settings = managed_settings::ask_settings(
        &state,
        &envelope.method,
        &envelope.params,
        route_binding_snapshot
            .as_ref()
            .map(|binding| binding.origin_path.as_path())
            .or(route_identity_context),
    )
    .await;
    let dispatched = if matches!(kind, StoreOp::Upload) {
        let store = Arc::clone(&state.store);
        let method = envelope.method.clone();
        let operator_app = operator_app_authority::operator_app(route_context.as_ref());
        // Each of these waits for its upload's lock, and a commit holds that lock while it
        // reads the whole file back. Keep the entire operation on the blocking pool: the
        // lock spans both the spool file and the row that describes it.
        match tokio::task::spawn_blocking(move || {
            prefrontal_core::write_ledger::with_store_label(method.clone(), || {
                call(
                    op,
                    envelope.params,
                    &store,
                    StoreContext {
                        attachment_payload: envelope.payload.as_deref(),
                        operator_app,
                        ..StoreContext::default()
                    },
                )
            })
        })
        .await
        {
            Ok(result) => result,
            Err(error) => {
                // A caller of `attachment.begin` has no id yet to ask the status of. Sent
                // again for the same file, it goes on with the upload it started.
                let next = if envelope.method == "attachment.begin" {
                    "Send it again"
                } else {
                    "Check attachment.status before retrying"
                };
                return error_outcome(
                    "executor_error",
                    format!("{} did not finish: {error}. {next}.", envelope.method),
                );
            }
        }
    } else if let Some(session) = head_ask_session {
        dispatch::list_head_asks(
            &state.store,
            prefrontal_core_store::AskListScope::Session {
                session,
                is_head: true,
            },
            envelope.params["state"].as_str().unwrap_or("open"),
            None,
        )
        .map(|page| Value::Array(page.into_summaries()))
    } else if let Some((route, module_id)) =
        artifact_routes::module_caller(route_context.as_ref(), &envelope.method)
    {
        artifact_routes::dispatch(&state.store, route, module_id, op, envelope.params).map(
            |(result, owner_session)| {
                artifact_principal = Some(owner_session);
                result
            },
        )
    } else if matches!(kind, StoreOp::BoardUpdate) {
        let admissions = prefrontal_base::heap_future::heap_future(|| {
            fleet_share::board::admissions(&state, &envelope.params["ops"])
        })
        .await;
        call(
            op,
            envelope.params,
            &state.store,
            StoreContext {
                board_admissions: Some(&admissions),
                ..StoreContext::default()
            },
        )
    } else {
        let ask_caller_head = crate::ask_route_identity::ask_owner_on_route(
            &envelope.method,
            route_context.as_ref(),
            &state,
        )
        .await;
        call(
            op,
            envelope.params,
            &state.store,
            StoreContext {
                route_project_root: route_identity_context,
                principal: artifact_principal.as_deref(),
                route_binding: route_binding_snapshot.as_ref(),
                operator_app: operator_app_authority::operator_app(route_context.as_ref()),
                verified: &verified_words,
                ask: Some(dispatch::ask::AskDispatchContext {
                    observed: None,
                    caller_head_agent: ask_caller_head.as_deref(),
                    filing_head: filing_head.as_ref(),
                    settings: ask_settings.as_ref(),
                }),
                ..StoreContext::default()
            },
        )
    };
    match dispatched {
        Ok(mut result) => {
            if envelope.method.starts_with("ask.")
                && operator_app_authority::operator_app(route_context.as_ref())
                && matches!(
                    result["code"].as_str(),
                    Some("already_answered" | "conflict")
                )
            {
                if let Some(answer) = result["request"]["answer"].as_str() {
                    // This is the previous answer, which the refusal already
                    // returns, not the English text describing the conflict.
                    if !answer.is_empty() && !answer.chars().any(char::is_control) {
                        let quote: String = answer.chars().take(300).collect();
                        result["answer"] = json!({"text": quote});
                    }
                }
            }
            if let Some(clock) = clock.as_mut() {
                let version = phone_watch::snapshot_version(clock, &state.store);
                phone_watch::stamp_ask_read(&mut result, &version);
            }
            match envelope.method.as_str() {
                "attachment.begin" => state
                    .manager
                    .rearm_recovery(RecoveryRearmSite::AttachmentsBegin),
                "attachment.commit" => state
                    .manager
                    .rearm_recovery(RecoveryRearmSite::AttachmentsCommit),
                _ => {}
            }
            if envelope.method == "ask.persist_answer"
                && result.get("ok").and_then(Value::as_bool) == Some(true)
            {
                let manager = Arc::clone(&state.manager);
                {
                    // Consult-owned clarification and owner-loop asks must re-enter the
                    // campaign drive instead of the ordinary worker-answer delivery sweep.
                    let consult_woken = serde_json::from_value::<AskRequest>(
                        result.get("request").cloned().unwrap_or(Value::Null),
                    )
                    .ok()
                    .is_some_and(|ask| {
                        manager
                            .campaign()
                            .wake_consult_answer(manager.owned_campaign_ports(), &ask)
                    });
                    if !consult_woken {
                        tokio::spawn(async move {
                            manager
                                .work
                                .deliver_answered_llm_runner_parent_asks(
                                    &manager.work_context(),
                                    now_ms() as i64,
                                )
                                .await;
                        });
                    }
                }
            }
            // The lifecycle event goes to the authenticated session, if any.
            emit_artifact_lifecycle_from_result(
                state.as_ref(),
                artifact_principal.as_deref(),
                &envelope.method,
                &result,
                artifact_seal_was_open,
            );
            state
                .manager
                .recheck_queued_notices_after_mutation(&envelope.method, None)
                .await;
            maybe_push_ask_transition(&state, &envelope.method, &push_params, &result);
            result_outcome(result)
        }
        Err(op_err) => op_error_outcome(op_err),
    }
}
