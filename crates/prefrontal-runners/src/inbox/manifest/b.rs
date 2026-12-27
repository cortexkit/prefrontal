//! Group (b) rows: ask wakes, parent-question reminders, user answers and
//! clarifications.
//! Question wakes and reminders address the stored parent, including a parent
//! worker. Broca workers receive them; other worker residences remain pending
//! and parent-readable rather than redirecting the question to another agent.

use super::*;

pub const ROWS: &[FamilyRow] = &[
    FamilyRow {
        family: "ask_auto_resolved",
        group: Some(Group::B),
        status: Status::Moved,
        producers: &["ask::forms::AlfonsoCoreStore::mark_auto_proceeded_at_revision", "ask::AlfonsoCoreStore::mark_pending_canceled_for_task", "ask::AlfonsoCoreStore::mark_pending_canceled_by_request_id"],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[],
        identity: "{ask_id, resolution_kind, revision, round}",
        currentness: "store: the same revision still has the recorded automatic resolution",
        principal: "core",
        delegated_source: "ask_auto_resolved",
        dnd: Dnd::Held,
        target: Target::HeadOrWorker,
        attention: Attention::Wake,
        replace_key: "none",
        idempotency_key: "ask_auto_resolved:{resolution_kind}:{ask_id}:{revision}:{round}:{resolution_at}",
        residences: &[Residence::Broca, Residence::OpenCode, Residence::Pi],
        templates: &["ask_auto_resolved.notice.v1"],
        peer: &[],
        carries: "Shared ask dispatcher: silence defaults and parent-question timeouts are core-authored, not user answers",
    },
    FamilyRow {
        family: "ask_wake",
        group: Some(Group::B),
        status: Status::Moved,
        producers: &[
            "task_lifecycle::runtime::task_lifecycle_wake_parent_for_ask_op",
            "prefrontal_core_store::ask::record_campaign_ask_wake_conn",
            "prefrontal_core_store::ask::AlfonsoCoreStore::reopen_campaign_ask (a reopened ask's new wake, keyed by its new revision)",
            "prefrontal_core_store::ask::ask_spec_owner_about_plan_conn (the wake of a question reopened for another plan, keyed by its new revision)",
        ],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site(
                "crates/prefrontal-base/src/task_lifecycle/runtime.rs",
                "prepare_parent_ask_wake",
                "\"renudge_parent\"",
            ),
            site(
                "crates/prefrontal-base/src/task_lifecycle/runtime.rs",
                "task_lifecycle_wake_parent_for_ask_op",
                "\"renudge_parent\"",
            ),
            site(
                "crates/prefrontal-core-store/src/ask.rs",
                "record_campaign_ask_wake_as_conn",
                "'renudge_parent'",
            ),
        ],
        identity: "{ask_id, thread_revision}",
        currentness: "store: the ask is still open and unanswered at that revision",
        principal: "core",
        delegated_source: "ask_wake",
        dnd: Dnd::ExemptBlockingQuestion,
        target: Target::HeadOrWorker,
        attention: Attention::Wake,
        replace_key: "ask:{ask_id}",
        idempotency_key: "ask_wake:{ask_id}:{revision}:{thread_revision}:{framing_key}",
        residences: &[Residence::Broca, Residence::OpenCode, Residence::Pi],
        templates: &["ask_wake.question.v1"],
        peer: &[],
        carries: "New worker/consult blocking question to its parent head; Consent: Cingulate session.notice opening worker permission request",
    },
    FamilyRow {
        family: "parent_question_reminder",
        group: Some(Group::B),
        status: Status::Moved,
        producers: &[
            "task_lifecycle::service_session_recovery::WorkService::run_parent_renudge",
            "manager_runtime::ManagerRuntime::recheck_due_ask_reminder",
            "prefrontal_core_store::effects::AlfonsoCoreStore::bundle_held_parent_asks (recovered-parent catch-up)",
        ],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site(
                "crates/prefrontal-core-module/src/manager_runtime/ask_reminder_recheck.rs",
                "ManagerRuntime::recheck_due_ask_reminder",
                "\"renudge_parent\"",
            ),
            site(
                "crates/prefrontal-core-module/src/task_lifecycle/service_session_recovery.rs",
                "WorkService::run_parent_renudge",
                "\"renudge_parent\"",
            ),
            site(
                "crates/prefrontal-core-store/src/ask.rs",
                "ask_wire_projection_in",
                "'renudge_parent'",
            ),
            site(
                "crates/prefrontal-core-store/src/campaign.rs",
                "AlfonsoCoreStore::retire_spec_resume_reminder_if_stale",
                "'renudge_parent'",
            ),
            site(
                "crates/prefrontal-core-store/src/campaign.rs",
                "spec_resume_reminder_match_sql",
                "'renudge_parent'",
            ),
            site(
                "crates/prefrontal-core-store/src/effects.rs",
                "AlfonsoCoreStore::recheck_ask_reminder_inner",
                "\"renudge_parent\"",
            ),
            site(
                "crates/prefrontal-core-store/src/effects.rs",
                "AlfonsoCoreStore::remint_held_plugin_ask_intent",
                "'renudge_parent'",
            ),
            site(
                "crates/prefrontal-core-store/src/effects.rs",
                "UNSETTLED_ASK_REMINDER_PREDICATE",
                "'renudge_parent'",
            ),
            site(
                "crates/prefrontal-core-store/src/effects.rs",
                "AlfonsoCoreStore::bundle_held_parent_asks",
                "'renudge_parent'",
            ),
        ],
        identity: "{ask_id, reminder_revision}",
        currentness: "store: the ask is still open and the reminder revision is current (legacy recheck: effects::recheck_ask_reminder_inner)",
        principal: "core",
        delegated_source: "parent_question_reminder",
        dnd: Dnd::Held,
        target: Target::HeadOrWorker,
        attention: Attention::Wake,
        replace_key: "ask_reminder:{ask_id}",
        idempotency_key: "parent_question_reminder:{ask_id}:{revision}:{thread_revision}:{framing_key}:{attempt_time}",
        residences: &[Residence::Broca, Residence::OpenCode, Residence::Pi],
        templates: &["parent_question_reminder.reminder.v1"],
        peer: &[],
        carries: "Periodic parent-question reminders and recovered-parent catch-up, spec resume reminders included",
    },
    FamilyRow {
        family: "user_answer",
        group: Some(Group::B),
        status: Status::Moved,
        producers: &[
            "task_lifecycle::runtime::dispatch_ask_wake_at_revision",
        ],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site(
                "crates/prefrontal-base/src/task_lifecycle/runtime.rs",
                "dispatch_ask_wake_at_revision",
                "\"prompt_session\"",
            ),
        ],
        identity: "{ask_id, form_revision, round}",
        currentness: "store: the ask is answered at that revision and not yet consumed",
        principal: "user",
        delegated_source: "user_answer",
        dnd: Dnd::ExemptAnswerToOwnAsk,
        target: Target::HeadOrWorker,
        attention: Attention::Wake,
        replace_key: "none",
        idempotency_key: "user_answer:{ask_id}:{revision}:{round}:{run}",
        residences: &[Residence::Broca, Residence::OpenCode, Residence::Pi],
        templates: &["user_answer.answer.v1"],
        peer: &[],
        carries: "User answer to a head's ask; Consent: permission settlement and consent_answered notices, consent-outcome recovery",
    },
    FamilyRow {
        family: prefrontal_core_store::ASK_KEPT_FOR_LATER_FAMILY,
        group: Some(Group::B),
        // Native to the inbox: written by the store with the keep-for-later mark.
        status: Status::Moved,
        producers: &[
            "prefrontal_core_store::ask::keep_for_later::AlfonsoCoreStore::set_ask_keep_for_later_at",
        ],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[],
        identity: "{ask_id, note}",
        currentness: "store: the question is still open and kept for later with the note the notice names (prefrontal_core_store::ask::keep_for_later::notice_current)",
        principal: "core",
        delegated_source: prefrontal_core_store::ASK_KEPT_FOR_LATER_FAMILY,
        // Like an answer, each item is recorded dnd_exempt rather than joining DND_PASSING_FAMILIES.
        dnd: Dnd::ExemptAnswerToOwnAsk,
        target: Target::Head,
        // Maximum attention: an item with a note wakes the Fonso; one without a note
        // is delivered with other notices without waking the Fonso.
        attention: Attention::Wake,
        replace_key: "ask_kept_for_later:{ask_id}",
        idempotency_key: "minted per keep or note change (crate::mint_id)",
        residences: HEADS,
        templates: &[],
        peer: &[],
        carries: "The user keeps an open question for later, with or without a note; a newer note replaces a waiting notice",
    },
    FamilyRow {
        family: "user_clarification",
        group: Some(Group::B),
        status: Status::Moved,
        producers: &[
            "task_lifecycle::runtime::mint_user_clarification_wake",
        ],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site(
                "crates/prefrontal-base/src/task_lifecycle/runtime.rs",
                "mint_user_clarification_wake",
                "\"prompt_session\"",
            ),
        ],
        identity: "{request_id, thread_index}",
        currentness: "store: the thread entry exists and the asking head still owns the ask",
        principal: "user",
        delegated_source: "user_clarification",
        dnd: Dnd::ExemptAnswerToOwnAsk,
        target: Target::Head,
        attention: Attention::Wake,
        replace_key: "none",
        idempotency_key: "user_clarification:{request_id}:{thread_index}",
        residences: HEADS,
        templates: &["user_clarification.update.v1"],
        peer: &[],
        carries: "User clarification / ask-thread update to the asking head",
    },
    FamilyRow {
        family: "parent_answer_to_worker",
        group: Some(Group::B),
        status: Status::Moved,
        producers: &[
            "task_lifecycle::service_session_recovery::WorkService::deliver_answered_llm_runner_parent_asks",
        ],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site(
                "crates/prefrontal-core-module/src/task_lifecycle/service_session_recovery.rs",
                "WorkService::deliver_answered_llm_runner_parent_asks",
                "\"prompt_session\"",
            ),
        ],
        identity: "{ask_id, round, task_id, run_id}",
        currentness: "store: the ask is answered and the worker task is still the asker's live run",
        principal: "the attested parent agent",
        delegated_source: "parent_answer_to_worker",
        dnd: Dnd::NotApplicable,
        target: Target::Worker,
        attention: Attention::Wake,
        replace_key: "none",
        idempotency_key: "parent_answer_to_worker:{ask_id}:{revision}:{round}:{run_id}",
        residences: WORKERS,
        templates: &["parent_answer_to_worker.answer.v1"],
        peer: &[],
        carries: "A parent's answer back to its worker",
    },
    FamilyRow {
        family: "user_message",
        group: Some(Group::B),
        status: Status::Moved,
        producers: &[],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[],
        identity: "{agent_id, client_message_id}",
        currentness: "store: the phone message is still pending for that head",
        principal: "user",
        delegated_source: "user_message",
        dnd: Dnd::ExemptUserInput,
        target: Target::HeadOrWorker,
        attention: Attention::Wake,
        replace_key: "none",
        idempotency_key: "user_message:{client_message_id}",
        residences: &[Residence::Broca, Residence::OpenCode, Residence::Pi],
        templates: &["user_message.input.v1"],
        peer: &[],
        carries: "Previously accepted remote user turns remain recoverable from the store; core no longer accepts new ones on the management wire.",
    },
    FamilyRow {
        family: "review",
        group: Some(Group::B),
        // Reviews were built on the inbox: there is no legacy path to delete
        // and no legacy row to adopt.
        status: Status::Moved,
        producers: &[
            "prefrontal_core_store::reviews::create_tx (review.create)",
            "prefrontal_core_store::reviews::round_tx (review.round)",
            "prefrontal_core_store::reviews::round_send::round_send_tx (review.round with replies or states)",
            "prefrontal_core_store::reviews::respond_tx (review.respond)",
            "prefrontal_core_store::reviews::set_state_tx (review.set_state)",
        ],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[],
        identity: "{review_id, round | reply_id | state event seq}",
        currentness: "none: each send keeps its own message, even if a note changes again",
        principal: "core",
        delegated_source: "review",
        dnd: Dnd::ExemptPersonAct,
        target: Target::Head,
        attention: Attention::Wake,
        replace_key: "none",
        idempotency_key: "review:{review_id}:round:{n} | review:{review_id}:{reply or state}:{id} | review:{review_id}:send:{reply or state}:{id}",
        residences: HEADS,
        templates: &[
            "review.round.v1",
            "review.reply.v1",
            "review.state.v1",
            "review.send.v1",
        ],
        peer: &[],
        carries: "The user's review rounds, replies and state changes for the review's agent",
    },
];
