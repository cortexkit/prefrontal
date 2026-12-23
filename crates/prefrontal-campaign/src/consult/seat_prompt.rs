//! Append-only prompt layout for panel seats that run more than one round.
//!
//! Anthropic caches a prompt prefix: a later request whose prompt begins with
//! the same bytes reads that prefix at a fraction of the input price. A panel
//! seat (an Athena panel member, a spec campaign reviewer) is sent one prompt
//! per round, so the layout keeps every round's prompt a byte-for-byte prefix of
//! the next one:
//!
//! - the first round is the stable material (request or specification, then
//!   evidence) followed by a round block that holds everything that changes per
//!   round;
//! - a later round is the previous round's prompt exactly as it was stored for
//!   that seat, followed by new evidence, corrections and this round's round
//!   block. Nothing earlier is ever edited: a correction appends a new version
//!   that names what it replaces, and the role text tells the model that a later
//!   version of a section supersedes an earlier one.
//!
//! The appended archive grows every round. When the appended prompt would no
//! longer fit the seat's context budget, the round falls back to a full rebuild
//! of the current state, logs `append_only_fallback`, and records the sizes on
//! the attempt so the fallback can be counted.
//!
//! A prompt that grows by appending is only half of what the cache needs. The
//! provider matches the whole request in order (system text, tools, then every
//! message), so a new session whose single first message is the longer prompt
//! misses the earlier round's cached transcript. A seat therefore keeps one Broca
//! session across rounds: a later round is sent as the next turn of the session the
//! previous round answered in, carrying only what the round adds, and the request
//! becomes the previous round's whole transcript plus that turn. The append-only
//! prompt stays the seat's fresh-session form, used whenever the session cannot be
//! continued (see [`plan_seat_session`]).

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::{json, Value};

use prefrontal_base::routing_cooldown::PanelMember;

/// The Athena member instruction for one round. It is the last block of every
/// round's prompt, so a forced-final round only appends its instruction and never
/// rewrites anything a previous round sent.
pub fn athena_round_block(round: i64, forced_final: bool) -> String {
    let instruction = if forced_final {
        "This is the forced-final round: verdict_status must be final or abstain; the module stamps forced_final."
    } else {
        "verdict_status is final, abstain, or need_more_context (with typed requests[])."
    };
    format!("{}\n{instruction}", round_heading(round))
}

/// The heading that opens every round block. It also tells the model that only the
/// newest round block is in force once later rounds have appended theirs.
pub fn round_heading(round: i64) -> String {
    format!("ROUND {round} (the last ROUND block in this prompt is the one in force)")
}

/// The whole Athena member prompt built from the current state: used for a seat's
/// first round, and as the fallback when an appended prompt cannot be used.
pub fn athena_full_prompt(
    request: &str,
    package: &str,
    correction_digest: &str,
    round: i64,
    forced_final: bool,
) -> String {
    format!(
        "REQUEST\n{request}\n\nEVIDENCE PACKAGE\n{package}\n\nCORRECTION DIGEST\n{correction_digest}\n\n{}",
        athena_round_block(round, forced_final)
    )
}

/// A later Athena round: the seat's previous prompt, unchanged, then the evidence
/// gathered since that round, this round's corrections and the round block.
pub fn athena_appended_prompt(
    previous: &str,
    increment: &str,
    correction_digest: &str,
    round: i64,
    forced_final: bool,
) -> String {
    let mut prompt = previous.to_string();
    append_evidence_increment(&mut prompt, increment);
    prompt.push_str(&format!(
        "\n\nCORRECTION DIGEST (round {round})\n{correction_digest}\n\n"
    ));
    prompt.push_str(&athena_round_block(round, forced_final));
    prompt
}

/// Append newly gathered evidence under its own heading; nothing is appended when
/// the round gathered nothing new.
pub fn append_evidence_increment(prompt: &mut String, increment: &str) {
    if increment.trim().is_empty() {
        return;
    }
    prompt.push_str("\n\nEVIDENCE INCREMENT\n");
    prompt.push_str(increment);
}

/// What the seat sent last round, as far as the store still holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreviousSeatPrompt {
    /// The seat's first round: there is nothing to append to.
    FirstRound,
    /// A later round, but no earlier prompt for this seat is stored (the seat is
    /// new this round, or the stored payload has aged out).
    Unavailable,
    /// The previous round's prompt for this seat, exactly as it was stored.
    Found(String),
}

/// The prompt chosen for one seat round and the layout record kept on its attempt.
#[derive(Debug, Clone, PartialEq)]
pub struct SeatPrompt {
    pub text: String,
    pub layout: Value,
}

/// The token count used to compare a prompt against a budget. It uses the same
/// bytes-to-token estimate as the evidence package ceiling.
pub fn estimate_prompt_tokens(text: &str) -> usize {
    crate::consult::named_paths::estimated_tokens(text.len() as u64) as usize
}

/// The most prompt text this seat is sized for today. The evidence package ceiling
/// splits what the seat's window leaves after output and role material evenly
/// between the package and the panel's discussion, so the per-round prompt the
/// seat was built to hold is twice its own package ceiling.
pub fn seat_prompt_budget_tokens(member: &PanelMember) -> usize {
    crate::consult::budget::member(member)
        .tokens
        .saturating_mul(2)
}

/// Choose between appending to the seat's previous prompt and rebuilding it.
///
/// `append` receives the previous prompt and must return it extended, never
/// edited. `rebuild` renders the whole current state. The appended prompt is used
/// unless it would exceed `budget_tokens`, in which case the round falls back to
/// the rebuild and the fallback is logged with its sizes.
pub fn choose_seat_prompt<E>(
    consult_id: &str,
    round: i64,
    subject_key: &str,
    previous: PreviousSeatPrompt,
    budget_tokens: usize,
    append: impl FnOnce(&str) -> Result<String, E>,
    rebuild: impl FnOnce() -> Result<String, E>,
) -> Result<SeatPrompt, E> {
    let previous = match previous {
        PreviousSeatPrompt::FirstRound => {
            let text = rebuild()?;
            return Ok(SeatPrompt {
                layout: json!({ "mode": "full", "reason": "first_round", "prompt_bytes": text.len() }),
                text,
            });
        }
        PreviousSeatPrompt::Unavailable => {
            let text = rebuild()?;
            return Ok(SeatPrompt {
                layout: json!({
                    "mode": "full",
                    "reason": "no_previous_prompt",
                    "prompt_bytes": text.len(),
                }),
                text,
            });
        }
        PreviousSeatPrompt::Found(previous) => previous,
    };
    let appended = append(&previous)?;
    let appended_tokens = estimate_prompt_tokens(&appended);
    if appended_tokens <= budget_tokens {
        debug_assert!(
            appended.starts_with(&previous),
            "an appended seat prompt must start with the previous round's prompt"
        );
        return Ok(SeatPrompt {
            layout: json!({
                "mode": "append_only",
                "previous_prompt_bytes": previous.len(),
                "prompt_bytes": appended.len(),
            }),
            text: appended,
        });
    }
    let text = rebuild()?;
    eprintln!(
        "[{PREFRONTAL_MODULE_ID}] append_only_fallback consult={consult_id} round={round} subject={subject_key} previous_prompt_bytes={} append_prompt_bytes={} append_prompt_tokens={appended_tokens} budget_tokens={budget_tokens} rebuild_prompt_bytes={}",
        previous.len(),
        appended.len(),
        text.len()
    );
    Ok(SeatPrompt {
        layout: json!({
            "mode": "append_only_fallback",
            "reason": "over_context_budget",
            "previous_prompt_bytes": previous.len(),
            "append_prompt_bytes": appended.len(),
            "append_prompt_tokens": appended_tokens,
            "budget_tokens": budget_tokens,
            "prompt_bytes": text.len(),
        }),
        text,
    })
}

pub use prefrontal_base::llm_runner_consumer::service_items::SEAT_FRESH_SESSION_KEY;

/// What a seat round would send to a fresh Broca session: the append-only prompt
/// and the system text and tools the session is opened with.
#[derive(Debug, Clone, PartialEq)]
pub struct SeatSurface {
    pub prompt: String,
    pub system: Option<String>,
    pub tools: Value,
    /// The `structured_output` member the session's sends carry (the seat's reply
    /// schema), or null. Every send of a session must carry the same schema bytes: the
    /// schema is part of the provider's request, so a changed one moves the cached prefix,
    /// and a seat that changed contract between rounds must not answer in a session whose
    /// earlier turns were shaped by the old one.
    pub structured_output: Value,
    /// Output tokens the seat's earlier rounds left in the session before this
    /// round, as Broca reported them. `Some(0)` for a round that opened its
    /// session; `None` when the stored send predates reply-token accounting
    /// and the earlier answers are unmeasured.
    pub prior_reply_tokens: Option<u64>,
}

/// The fresh-session form of a stored seat send: the stored copy for a round that
/// continued its session, the send itself otherwise.
pub fn seat_surface(payload: &Value) -> Option<SeatSurface> {
    let source = payload.get(SEAT_FRESH_SESSION_KEY).unwrap_or(payload);
    Some(SeatSurface {
        prompt: source.get("prompt")?.as_str()?.to_string(),
        system: source
            .get("system")
            .and_then(Value::as_str)
            .map(str::to_string),
        tools: source.get("tools").cloned().unwrap_or(Value::Null),
        // A continuation send keeps the member on the send itself (Broca needs it on every
        // run), so it is read from the send rather than the stored fresh-session copy.
        structured_output: payload
            .get(prefrontal_base::structured_output::SEND_FIELD)
            .cloned()
            .unwrap_or(Value::Null),
        prior_reply_tokens: source.get("prior_reply_tokens").and_then(Value::as_u64).or(
            if payload.get(SEAT_FRESH_SESSION_KEY).is_none() {
                // A round sent to a fresh session has no earlier answers.
                Some(0)
            } else {
                // Older continuation metadata stored only the prompt, system
                // and tools; its earlier answers are unmeasured.
                None
            },
        ),
    })
}

/// The previous round of this seat that answered, and the Broca session it answered in.
#[derive(Debug, Clone, PartialEq)]
pub struct PreviousSeatSession {
    pub attempt_id: String,
    pub session_id: String,
    /// Stable ID of the previous round's send, used to resolve its delivery
    /// before reusing the session.
    pub send_id: String,
    /// The model object that round was sent with (provider, model, variant).
    pub model: Value,
    /// Account affinity established by the session's first send, not this round's fresh form.
    pub conversation_key: String,
    pub surface: SeatSurface,
    /// Output tokens every round in the session has left in it so far, when
    /// every leg reported usage. `None` (an unreported or unparseable reply,
    /// or unmeasured earlier answers) counts as zero in the budget gate below:
    /// runners that never report usage would otherwise open a fresh session
    /// every round, losing the cached prefix and churning the conversation.
    pub reply_tokens: Option<u64>,
}

/// Where one seat round goes.
#[derive(Debug, Clone, PartialEq)]
pub enum SeatSessionPlan {
    /// Open a new session with the round's fresh-session form; `rule` names why.
    Fresh { rule: &'static str },
    /// Send `message`, only what the round adds, as the next turn of `session_id`.
    Continue { session_id: String, message: String },
}

impl SeatSessionPlan {
    /// The record kept on the attempt's prompt layout.
    pub fn layout(&self, previous: Option<&PreviousSeatSession>) -> Value {
        match self {
            Self::Fresh { rule } => json!({ "mode": "fresh", "rule": rule }),
            Self::Continue {
                session_id,
                message,
            } => json!({
                "mode": "continue",
                "rule": "continue_previous_session",
                "session_id": session_id,
                "continues_attempt_id": previous.map(|previous| previous.attempt_id.as_str()),
                "message_bytes": message.len(),
            }),
        }
    }
}

/// Decide whether a seat round continues the session its previous round answered
/// in, and log one line naming the rule that decided.
///
/// `prompt` and `layout` are the round's fresh-session prompt and the layout
/// [`choose_seat_prompt`] recorded for it; `fresh_payload` is the send the round
/// would make to a new session. The round continues only when the previous round's
/// session is usable, the seat kept its model and variant, the prompt was appended
/// to that session's prompt within budget, and the system text, tools and reply
/// schema are byte-identical to the ones the session was opened with: Broca refuses a
/// changed system text on a session, and a different tool list or schema would move the
/// cached prefix.
#[allow(clippy::too_many_arguments)]
pub fn plan_seat_session(
    consult_id: &str,
    round: i64,
    subject_key: &str,
    prompt: &str,
    layout: &Value,
    previous: Result<&PreviousSeatSession, &'static str>,
    fresh_payload: &Value,
    budget_tokens: usize,
) -> SeatSessionPlan {
    let plan = (|| {
        let previous = previous.map_err(|rule| (rule, String::new()))?;
        if previous.model != fresh_payload["model"] {
            return Err(("replacement_seat", String::new()));
        }
        match layout["mode"].as_str() {
            Some("append_only") => {}
            Some("append_only_fallback") => return Err(("over_context_budget", String::new())),
            _ => return Err(("no_previous_prompt", String::new())),
        }
        let message = prompt
            .strip_prefix(previous.surface.prompt.as_str())
            .and_then(|added| added.strip_prefix("\n\n"))
            .filter(|message| !message.trim().is_empty())
            .ok_or(("prompt_not_appendable", String::new()))?;
        if fresh_payload.get("system").and_then(Value::as_str) != previous.surface.system.as_deref()
        {
            return Err(("system_text_changed", String::new()));
        }
        if fresh_payload.get("tools").unwrap_or(&Value::Null) != &previous.surface.tools {
            return Err(("tool_set_changed", String::new()));
        }
        if fresh_payload
            .get(prefrontal_base::structured_output::SEND_FIELD)
            .unwrap_or(&Value::Null)
            != &previous.surface.structured_output
        {
            return Err(("structured_output_changed", String::new()));
        }
        // The session also holds every earlier answer, so those count against the
        // budget the appended prompt was checked against. An unmeasured size
        // counts as zero here rather than failing closed: some runners never
        // report usage, and failing closed would strand their seats on a fresh
        // session every round, throwing away the cached prefix and churning the
        // conversation. A continuation that is actually over budget fails at the
        // provider with a context-ceiling error instead, which fails the attempt
        // and sends the next round to a fresh session through the normal
        // previous-round-unanswered recovery. The known part of the size — this
        // round's prompt — is still gated.
        let context_tokens = estimate_prompt_tokens(prompt).saturating_add(
            usize::try_from(previous.reply_tokens.unwrap_or(0)).unwrap_or(usize::MAX),
        );
        if context_tokens > budget_tokens {
            return Err((
                "over_context_budget",
                format!(" context_tokens={context_tokens} budget_tokens={budget_tokens}"),
            ));
        }
        Ok(SeatSessionPlan::Continue {
            session_id: previous.session_id.clone(),
            message: message.to_string(),
        })
    })();
    match plan {
        Ok(plan) => {
            if let SeatSessionPlan::Continue {
                session_id,
                message,
            } = &plan
            {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] seat_session consult={consult_id} round={round} subject={subject_key} session=continue rule=continue_previous_session session_id={session_id} message_bytes={} prompt_bytes={}",
                    message.len(),
                    prompt.len()
                );
            }
            plan
        }
        Err((rule, detail)) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] seat_session consult={consult_id} round={round} subject={subject_key} session=fresh rule={rule}{detail} prompt_bytes={}",
                prompt.len()
            );
            SeatSessionPlan::Fresh { rule }
        }
    }
}

/// The send for a round that continues its seat's session: the fresh send with
/// only `message` as its prompt, without the system text and tools (Broca keeps the
/// ones the session was opened with), and with the fresh-session form stored beside
/// it under [`SEAT_FRESH_SESSION_KEY`]. The `structured_output` member stays on the send:
/// it applies per run, so every leg of the session carries the same schema.
pub fn continuation_payload(
    fresh_payload: &Value,
    message: &str,
    previous: &PreviousSeatSession,
) -> Value {
    let mut payload = fresh_payload.clone();
    let Some(object) = payload.as_object_mut() else {
        return payload;
    };
    let system = object.remove("system").unwrap_or(Value::Null);
    let tools = object.remove("tools").unwrap_or(Value::Null);
    let prompt = object
        .insert("prompt".to_string(), json!(message))
        .unwrap_or(Value::Null);
    let conversation_key = object
        .insert(
            "conversation_key".to_string(),
            json!(previous.conversation_key),
        )
        .unwrap_or(Value::Null);
    object.insert(
        SEAT_FRESH_SESSION_KEY.to_string(),
        json!({
            "prompt": prompt,
            "system": system,
            "tools": tools,
            "conversation_key": conversation_key,
            "prior_reply_tokens": previous.reply_tokens,
            "continues_attempt_id": previous.attempt_id,
            "continues_send_id": previous.send_id,
        }),
    );
    payload
}

/// The previous attempt whose send must have reached the continued seat session.
pub fn continued_attempt_id(payload: &Value) -> Option<&str> {
    payload
        .get(SEAT_FRESH_SESSION_KEY)?
        .get("continues_attempt_id")?
        .as_str()
}

/// Turn a stored continuation send back into its fresh-session form, in place:
/// the whole append-only prompt with the session's system text and tools. Returns
/// false, changing nothing, when `payload` is not a continuation send.
pub fn restore_fresh_session_form(payload: &mut Value) -> bool {
    let Some(object) = payload.as_object_mut() else {
        return false;
    };
    let Some(fresh) = object.remove(SEAT_FRESH_SESSION_KEY) else {
        return false;
    };
    object.insert(
        "prompt".to_string(),
        fresh.get("prompt").cloned().unwrap_or(Value::Null),
    );
    for key in ["system", "tools", "conversation_key"] {
        // Older continuation metadata stored only the prompt, system and tools.
        // Its outer send already has the seat's key; do not discard it on retry.
        if key == "conversation_key" && fresh.get(key).is_none() {
            continue;
        }
        match fresh.get(key).filter(|value| !value.is_null()) {
            Some(value) => {
                object.insert(key.to_string(), value.clone());
            }
            None => {
                object.remove(key);
            }
        }
    }
    true
}

/// Rewrite a successor's prompt layout when its predecessor's continuation send was
/// turned back into the fresh-session form, so the record says which session it used.
pub fn fresh_session_registry_context(
    registry_context_json: Option<String>,
    rule: &str,
) -> Option<String> {
    let Some(mut context) = registry_context_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
    else {
        return registry_context_json;
    };
    if let Some(layout) = context
        .get_mut("prompt_layout")
        .filter(|layout| layout.is_object())
    {
        layout["session"] = json!({ "mode": "fresh", "rule": rule });
    }
    Some(context.to_string())
}

/// Whether an attempt is a panel seat round (an Athena panel member or a spec
/// reviewer). Only seat rounds record a prompt layout, and only they can share a
/// Broca session with their seat's earlier rounds.
pub fn is_panel_seat_attempt(registry_context_json: Option<&str>) -> bool {
    registry_context_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .is_some_and(|context| context.get("prompt_layout").is_some_and(Value::is_object))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn choose(previous: PreviousSeatPrompt, budget: usize) -> SeatPrompt {
        choose_seat_prompt::<()>(
            "ct_test",
            1,
            "slot0:a/b",
            previous,
            budget,
            |previous| Ok(format!("{previous}\n\nAPPENDED")),
            || Ok("REBUILT".to_string()),
        )
        .unwrap()
    }

    #[test]
    fn seat_prompt_token_estimate_matches_the_package_ceiling() {
        let prompt = "x".repeat(10);
        assert_eq!(estimate_prompt_tokens(&prompt), 4);
        assert_eq!(
            estimate_prompt_tokens(&prompt),
            crate::consult::named_paths::estimated_tokens(prompt.len() as u64) as usize
        );
    }

    #[test]
    fn seat_prompt_appends_to_the_previous_round_when_it_fits() {
        let chosen = choose(PreviousSeatPrompt::Found("ROUND ZERO".to_string()), 1_000);
        assert_eq!(chosen.text, "ROUND ZERO\n\nAPPENDED");
        assert_eq!(chosen.layout["mode"], "append_only");
        assert_eq!(chosen.layout["previous_prompt_bytes"], 10);
    }

    #[test]
    fn seat_prompt_over_budget_falls_back_to_a_rebuild_and_records_the_sizes() {
        let previous = "x".repeat(400);
        let chosen = choose(PreviousSeatPrompt::Found(previous), 100);
        assert_eq!(chosen.text, "REBUILT");
        assert_eq!(chosen.layout["mode"], "append_only_fallback");
        assert_eq!(chosen.layout["reason"], "over_context_budget");
        assert_eq!(chosen.layout["append_prompt_bytes"], 410);
        assert_eq!(chosen.layout["append_prompt_tokens"], 137);
        assert_eq!(chosen.layout["budget_tokens"], 100);
        assert_eq!(chosen.layout["prompt_bytes"], 7);
    }

    #[test]
    fn seat_prompt_without_a_previous_round_rebuilds() {
        assert_eq!(
            choose(PreviousSeatPrompt::FirstRound, 0).layout["reason"],
            "first_round"
        );
        assert_eq!(
            choose(PreviousSeatPrompt::Unavailable, 0).layout["reason"],
            "no_previous_prompt"
        );
    }

    fn previous_session() -> PreviousSeatSession {
        PreviousSeatSession {
            attempt_id: "a0".to_string(),
            session_id: "consult-a0".to_string(),
            send_id: "send-a0".to_string(),
            model: json!({ "provider": "p", "model": "m" }),
            conversation_key: "first-send-key".to_string(),
            surface: SeatSurface {
                prompt: "ROUND ZERO".to_string(),
                system: Some("ROLE".to_string()),
                tools: json!([]),
                structured_output: Value::Null,
                prior_reply_tokens: Some(0),
            },
            reply_tokens: Some(10),
        }
    }

    fn fresh_payload() -> Value {
        json!({
            "prompt": "ROUND ZERO\n\nROUND ONE",
            "system": "ROLE",
            "tools": [],
            "model": { "provider": "p", "model": "m" },
            "send_id": "send-a1",
            "conversation_key": "fresh-session-key",
        })
    }

    fn plan(previous: &PreviousSeatSession, payload: &Value, budget: usize) -> SeatSessionPlan {
        plan_seat_session(
            "ct_test",
            1,
            "slot0:p/m",
            payload["prompt"].as_str().unwrap(),
            &json!({ "mode": "append_only" }),
            Ok(previous),
            payload,
            budget,
        )
    }

    #[test]
    fn seat_session_continues_only_with_an_unchanged_surface() {
        let previous = previous_session();
        assert_eq!(
            plan(&previous, &fresh_payload(), 1_000),
            SeatSessionPlan::Continue {
                session_id: "consult-a0".to_string(),
                message: "ROUND ONE".to_string(),
            }
        );
        let mut changed = fresh_payload();
        changed["system"] = json!("ROLE v2");
        assert_eq!(
            plan(&previous, &changed, 1_000),
            SeatSessionPlan::Fresh {
                rule: "system_text_changed"
            }
        );
        let mut changed = fresh_payload();
        changed["tools"] = json!([{ "name": "read" }]);
        assert_eq!(
            plan(&previous, &changed, 1_000),
            SeatSessionPlan::Fresh {
                rule: "tool_set_changed"
            }
        );
        let mut changed = fresh_payload();
        changed["model"]["variant"] = json!("max");
        assert_eq!(
            plan(&previous, &changed, 1_000),
            SeatSessionPlan::Fresh {
                rule: "replacement_seat"
            }
        );
        // The earlier answers held in the session count against the budget.
        assert_eq!(
            plan(&previous, &fresh_payload(), 15),
            SeatSessionPlan::Fresh {
                rule: "over_context_budget"
            }
        );
        assert_eq!(
            plan_seat_session(
                "ct_test",
                1,
                "slot0:p/m",
                "REBUILT",
                &json!({ "mode": "append_only_fallback" }),
                Ok(&previous),
                &fresh_payload(),
                1_000
            ),
            SeatSessionPlan::Fresh {
                rule: "over_context_budget"
            }
        );
        assert_eq!(
            plan_seat_session(
                "ct_test",
                1,
                "slot0:p/m",
                "X",
                &json!({ "mode": "full" }),
                Err("first_round"),
                &fresh_payload(),
                1_000
            ),
            SeatSessionPlan::Fresh {
                rule: "first_round"
            }
        );
    }

    /// Every leg of a seat's session carries the same reply schema bytes: the
    /// continuation keeps the fresh send's member, its stored surface reads it back, a
    /// restore keeps it, and a round whose schema differs from the session's opens a
    /// fresh session instead of answering under a changed contract.
    #[test]
    fn seat_session_keeps_one_reply_schema_across_continuation_legs() {
        let contract = crate::consult::reply_contracts::ATHENA_PANEL_MEMBER_CONTRACT;
        let mut fresh = fresh_payload();
        prefrontal_base::structured_output::attach_to_send(&contract, &mut fresh).unwrap();
        let schema_bytes =
            serde_json::to_string(&fresh[prefrontal_base::structured_output::SEND_FIELD]).unwrap();
        let mut previous = previous_session();
        previous.surface.structured_output =
            fresh[prefrontal_base::structured_output::SEND_FIELD].clone();
        let SeatSessionPlan::Continue { message, .. } = plan(&previous, &fresh, 1_000) else {
            panic!("an unchanged schema continues the session")
        };
        let mut continued = continuation_payload(&fresh, &message, &previous);
        assert_eq!(
            serde_json::to_string(&continued[prefrontal_base::structured_output::SEND_FIELD])
                .unwrap(),
            schema_bytes,
            "the continuation leg carries the same schema bytes"
        );
        assert_eq!(
            serde_json::to_string(&seat_surface(&continued).unwrap().structured_output).unwrap(),
            schema_bytes
        );
        assert!(restore_fresh_session_form(&mut continued));
        assert_eq!(continued, fresh);

        // A session opened under another schema, or under none, is not continued.
        let mut changed = previous.clone();
        changed.surface.structured_output["schema"]["title"] = json!("an earlier revision");
        assert_eq!(
            plan(&changed, &fresh, 1_000),
            SeatSessionPlan::Fresh {
                rule: "structured_output_changed"
            }
        );
        assert_eq!(
            plan(&previous_session(), &fresh, 1_000),
            SeatSessionPlan::Fresh {
                rule: "structured_output_changed"
            }
        );
    }

    #[test]
    fn seat_session_with_unknown_reply_size_keeps_the_session() {
        // Runners without usage reporting leave no usage on replied attempts.
        // Failing closed would strand their seats on a fresh session every
        // round, throwing away the cached prefix and churning the
        // conversation, so an unmeasured size counts as zero in the budget
        // gate and the session continues. A continuation that is actually
        // over budget fails at the provider, which fails the attempt and
        // recovers fresh on the next round.
        let mut previous = previous_session();
        previous.reply_tokens = None;
        assert_eq!(
            plan(&previous, &fresh_payload(), 1_000),
            SeatSessionPlan::Continue {
                session_id: "consult-a0".to_string(),
                message: "ROUND ONE".to_string(),
            }
        );
    }

    #[test]
    fn seat_surface_reads_a_missing_prior_reply_count_as_unknown() {
        // A fresh send never continued a session: it has no earlier answers.
        assert_eq!(
            seat_surface(&json!({ "prompt": "ROUND ZERO" }))
                .unwrap()
                .prior_reply_tokens,
            Some(0)
        );
        // Older continuation metadata stored only the prompt, system and
        // tools; its earlier answers are unmeasured, not zero.
        let legacy = json!({
            "prompt": "ROUND ONE",
            SEAT_FRESH_SESSION_KEY: {
                "prompt": "ROUND ZERO\n\nROUND ONE",
                "system": "ROLE",
                "tools": [],
            },
        });
        assert_eq!(seat_surface(&legacy).unwrap().prior_reply_tokens, None);
    }

    #[test]
    fn continuation_payload_restores_to_its_fresh_session_form() {
        let previous = previous_session();
        let fresh = fresh_payload();
        let mut continued = continuation_payload(&fresh, "ROUND ONE", &previous);
        assert_eq!(continued["prompt"], "ROUND ONE");
        assert_eq!(continued["conversation_key"], "first-send-key");
        assert!(continued.get("system").is_none() && continued.get("tools").is_none());
        assert_eq!(continued_attempt_id(&continued), Some("a0"));
        assert_eq!(
            seat_surface(&continued).unwrap().prompt,
            "ROUND ZERO\n\nROUND ONE"
        );
        assert_eq!(
            seat_surface(&continued).unwrap().prior_reply_tokens,
            Some(10)
        );
        assert!(restore_fresh_session_form(&mut continued));
        assert_eq!(continued, fresh);
        assert!(!restore_fresh_session_form(&mut continued));
    }

    #[test]
    fn legacy_continuation_restore_keeps_its_existing_conversation_key() {
        let mut continued =
            continuation_payload(&fresh_payload(), "ROUND ONE", &previous_session());
        continued[SEAT_FRESH_SESSION_KEY]
            .as_object_mut()
            .unwrap()
            .remove("conversation_key");
        assert!(restore_fresh_session_form(&mut continued));
        assert_eq!(continued["conversation_key"], "first-send-key");
    }

    #[test]
    fn athena_forced_final_round_only_appends_its_instruction() {
        let round_zero = athena_full_prompt("request", "PACKAGE", "DIGEST", 0, false);
        let forced = athena_appended_prompt(&round_zero, "", "DIGEST 2", 2, true);
        assert!(forced.starts_with(&round_zero));
        assert!(forced.ends_with(&athena_round_block(2, true)));
        assert!(round_zero.starts_with("REQUEST\nrequest\n\nEVIDENCE PACKAGE\nPACKAGE"));
    }
}
