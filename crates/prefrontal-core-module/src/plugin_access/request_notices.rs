//! The inbox notice a Fonso gets when the person answers its request for more
//! access at a plugin's service.

use cortexkit_role_agent_inbox::post::Attention;
use prefrontal_base::bus::event_readers::{PluginAccessChange, PluginAccessRequest, ReadFailure};
use prefrontal_core_store::inbox::{CoreNotice, CoreNoticeOutcome, InboxTarget};
use serde_json::json;

use super::notices::{digest_key, present, store_retry};
use super::State;
use crate::manager_runtime::ManagerRuntime;

/// The family of these answers. The on and off notices keep a family of their
/// own, because their producer reads its latest item for a plugin to decide what
/// it already announced.
pub(super) const FAMILY: &str = "plugin_access_request_notice";

fn answer_text(title: &str, permissions: &[String], added: bool) -> String {
    let names = permissions
        .iter()
        .map(|name| format!("`{name}`"))
        .collect::<Vec<_>>()
        .join(", ");
    match (added, names.is_empty()) {
        (true, false) => format!("{title} now has the access you asked for: {names}. Repeat the refused call if you still need it."),
        (true, true) => format!("{title} now has the access you asked for. Repeat the refused call if you still need it."),
        (false, false) => format!("The person decided not to add this access to {title}: {names}. Go on without it, and say so if your task can't be done without it."),
        (false, true) => format!("The person decided not to add the access you asked for to {title}. Go on without it, and say so if your task can't be done without it."),
    }
}

impl ManagerRuntime {
    /// Post the person's answer to one request, once for each answer.
    pub(super) async fn notify_access_answer(
        &self,
        change: &PluginAccessChange,
        request: &PluginAccessRequest,
        added: bool,
    ) -> Result<(), ReadFailure> {
        let agent = change.agent_id.as_str();
        let package = change.package.as_str();
        let cause = |added| {
            if added {
                "access_added"
            } else {
                "access_declined"
            }
        };
        let key = |added| {
            digest_key(
                "plugin-access-answer",
                &json!([agent, package, request.id, cause(added)]).to_string(),
            )
        };
        let recorded = |added| {
            self.store
                .inbox_core_notice_recorded(FAMILY, &key(added))
                .map_err(store_retry)
        };
        // Added access is final for its request, so a decline that arrives after
        // it, for example on a retry, is out of date.
        if recorded(true)? || (!added && recorded(false)?) {
            return Ok(());
        }
        // The grant instance may differ: a Fonso whose plugin was turned off and
        // on again still waits for this answer.
        let current = self
            .plugin_access()
            .current_access(agent, package)
            .await
            .map_err(ReadFailure::Retry)?;
        if current.state != State::Granted {
            return Ok(());
        }
        let notice = CoreNotice {
            family: FAMILY,
            idempotency_key: key(added),
            text: answer_text(
                present(change.title.as_deref()).unwrap_or(package),
                &request.permissions,
                added,
            ),
            read_more: "inbox(action=\"read\")".into(),
            source: json!({"agent_id": agent, "package": package, "request_id": request.id,
                           "cause": cause(added)}),
            template: None,
            slots: Default::default(),
            // An undelivered decline gives way to the access being added after all.
            replace_key: Some(digest_key(
                "plugin-access-request",
                &json!([agent, package, request.id]).to_string(),
            )),
            // The Fonso can repeat its call at once when the access was added; a
            // decline waits for its next turn.
            attention: if added {
                Attention::Wake
            } else {
                Attention::Ride
            },
        };
        match self
            .store
            .inbox_insert_core_notice(
                &InboxTarget::Head(agent.into()),
                &notice,
                crate::clock::now_ms(),
            )
            .map_err(store_retry)?
        {
            CoreNoticeOutcome::Inserted { .. } => {
                self.inbox.kick_runner_head_inbox(agent);
                Ok(())
            }
            other => Err(ReadFailure::Retry(format!(
                "plugin access answer was not inserted: {other:?}"
            ))),
        }
    }
}
