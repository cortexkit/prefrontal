use super::{now_ms, ManagerRuntime};
use crate::core_config::applied::{
    process_delivered, process_effective, process_settings, RegisteredRoots,
};
use crate::push_sender::{DeviceFilter, PushKind, PushResult};
use futures_util::FutureExt;
use prefrontal_core_store::{user_notice::UserNoticePush, CoreStoreError};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::Arc,
};

/// How many times one push seals again because its notice changed while it
/// was being sealed, before leaving it to a later pass.
const PREPARE_ATTEMPTS: usize = 3;

/// What one minute's notice pass leaves for the next.
#[derive(Default)]
pub(super) struct PassState {
    last_at: Option<i64>,
    /// The settings that a pass couldn't read without waiting, by project folder.
    /// `None` when the answer was that they aren't known.
    slow_settings: HashMap<String, Option<Value>>,
}

/// The folder `root` with its project's settings, or `None` while they aren't known.
/// A settings file that was refused is a known answer: the person's own settings
/// apply until it is corrected. Otherwise the project's reminders would stay away
/// for as long as that takes, and nobody would hear why.
async fn project_settings(root: String) -> (String, Option<Value>) {
    let folder = Path::new(&root);
    let settings = process_delivered(folder, &mut RegisteredRoots::default())
        .await
        .or_else(|| {
            let applied = process_settings()?;
            let project = applied.project_id(folder)?;
            let refused = applied.refused_projects();
            let refused = refused.iter().any(|file| file.project == project);
            refused.then(|| process_effective(None).ok()).flatten()
        });
    (root, settings)
}

/// How long a question has waited, for the decision-wait title: whole hours
/// when the setting is a whole number of hours, otherwise minutes.
fn wait_phrase(delay_ms: i64) -> String {
    let minutes = delay_ms / 60_000;
    match (minutes % 60, minutes / 60) {
        (0, 1) => "an hour".into(),
        (0, hours) if hours > 1 => format!("{hours} hours"),
        _ if minutes == 1 => "a minute".into(),
        _ => format!("{minutes} minutes"),
    }
}

#[cfg(test)]
mod wait_phrase_tests {
    #[test]
    fn whole_hours_read_as_hours_and_the_rest_as_minutes() {
        for (minutes, phrase) in [
            (180, "3 hours"),
            (60, "an hour"),
            (90, "90 minutes"),
            (1, "a minute"),
            (5, "5 minutes"),
        ] {
            assert_eq!(super::wait_phrase(minutes * 60_000), phrase);
        }
    }
}

pub fn plaintext(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    push: &UserNoticePush,
    now: i64,
) -> Value {
    // The phone shows this name beside the notice. A system notice comes from
    // the product itself, so it carries the product's name, not a store id.
    let name = |row: &prefrontal_core_store::user_notice::UserNotice| {
        if row.sender_kind == "system" {
            return "Alfonso".to_owned();
        }
        if row.sender_kind == "module" {
            return crate::module_notice::sender_label(&row.sender_id).into();
        }
        if row.sender_kind == "flow" {
            return crate::flow_notice::sender_label(
                &store,
                &row.sender_id,
                row.subject_agent_id.as_deref(),
            )
            .unwrap_or_else(|_| row.sender_id.clone());
        }
        store
            .get_agent_row(&row.sender_id)
            .ok()
            .flatten()
            .map(|agent| agent.name)
            .unwrap_or_else(|| row.sender_id.clone())
    };
    if push.summary {
        let mut names = Vec::new();
        for row in &push.notices {
            let sender = name(row);
            if !names.contains(&sender) {
                names.push(sender);
            }
        }
        json!({"kind":"notice_summary", "count":push.notices.len(),"senderNames":names,
                "noticeIds":push.notices.iter().map(|n|n.id).collect::<Vec<_>>(),"eventAtMs":now})
    } else {
        let row = &push.notices[0];
        let mut value = json!({"kind":"notice","noticeId":row.id,"title":row.title,
                "sender":{"kind":row.sender_kind,"name":name(row),"id":row.sender_id},"severity":row.delivered_severity,"eventAtMs":now});
        if let Some(body) = &row.body {
            value["body"] = json!(body);
        }
        if row.sender_kind == "flow" {
            value["sender"]["subject"] = json!(row.subject_agent_id);
        }
        value
    }
}

impl ManagerRuntime {
    pub async fn notify_call_controlled(
        &self,
        scope: Option<&subc_protocol::scope::ScopeStamp>,
        args: &Value,
        clock: impl Fn() -> i64,
        keepalive: Option<std::sync::Arc<dyn crate::call_keepalive::Keepalive>>,
    ) -> Result<Value, subc_protocol::ErrorBody> {
        crate::call_keepalive::with_work_sender(keepalive, self.notify_call(scope, args, clock))
            .await
    }

    pub async fn notify_call(
        &self,
        scope: Option<&subc_protocol::scope::ScopeStamp>,
        args: &Value,
        clock: impl Fn() -> i64,
    ) -> Result<Value, subc_protocol::ErrorBody> {
        let reply = crate::notify::call(&self.store, scope, args, &clock)?;
        if args["action"] == "send" {
            if let Some(id) = reply["id"].as_i64() {
                self.after_user_notice_send(id, clock()).await;
            }
        }
        Ok(reply)
    }

    pub async fn dispatch_module_notice(
        &self,
        principal: Option<&str>,
        method: &str,
        params: Value,
    ) -> Result<Value, subc_protocol::ErrorBody> {
        let reply =
            crate::module_notice::dispatch(&self.store, principal, method, params, now_ms())?;
        if method == crate::module_notice::POST {
            if let Some(id) = reply["id"].as_i64() {
                self.after_user_notice_send(id, now_ms()).await;
            }
        }
        Ok(reply)
    }

    fn user_notice_plaintext(&self, push: &UserNoticePush, now: i64) -> Value {
        plaintext(&self.store, push, now)
    }

    /// Called after a send commits. Only a newly reserved urgent update submits;
    /// attention wakes the same minute gate the recovery cadence uses.
    pub async fn after_user_notice_send(&self, id: i64, now: i64) {
        let Ok(Some(row)) = self.store.get_user_notice(id) else {
            return;
        };
        if row.delivered_severity == "attention" {
            let runtime = self.clone();
            tokio::spawn(async move {
                runtime.run_user_notice_push_pass_when_due(|| now).await;
            });
        } else if row.delivered_severity == "urgent"
            && row.pushed_update_count == Some(row.update_count)
        {
            let key = format!("notice-{id}:update:{}", row.update_count);
            self.push_user_notice_key(&key, now, None).await;
        }
    }

    /// Wake and cadence share a single-flight, clock-injectable minute gate.
    pub async fn run_user_notice_push_pass_when_due(&self, clock: impl Fn() -> i64) -> usize {
        let mut pass = self.user_notice_attention_gate.lock().await;
        let now = clock();
        if pass
            .last_at
            .is_some_and(|at| now.saturating_sub(at) < 60_000)
        {
            return 0;
        }
        pass.last_at = Some(now);
        let delay = self.core_ctx.core_config.decision_wait_delay_ms();
        // The store fills {agent} and {question} for each question.
        let decision_content = prefrontal_core_store::user_notice::UserNoticeContent {
            title: format!(
                "{{agent}} has waited {} for your answer",
                wait_phrase(delay)
            ),
            body: Some("{question}".into()),
            severity: "attention".into(),
            key: None,
            attachments: None,
        };
        let scan = match self.heads_in_quiet_hours(now, delay, &pass.slow_settings) {
            Ok(quiet) => {
                self.store
                    .scan_user_notice_decision_wait(now, delay, &quiet, &decision_content)
            }
            Err(error) => Err(error),
        };
        if let Err(error) = scan {
            eprintln!("[notice] decision-wait scan failed: {error}");
        }
        if let Err(error) = self.scan_user_notice_outages(now) {
            eprintln!("[notice] outage scan failed: {error}");
        }
        // The store fills {agent}, {work}, {execution_id} and {stuck_for}.
        let stall_content = prefrontal_core_store::user_notice::UserNoticeContent {
            title: "{agent}'s {work} is stuck".into(),
            body: Some(
                "It has made no progress for {stuck_for}, and {agent} hasn't fixed it after two alerts. \
                 It is {execution_id}."
                    .into(),
            ),
            severity: "attention".into(),
            key: None,
            attachments: None,
        };
        if let Err(error) = self.store.scan_user_notice_stalls(now, &stall_content) {
            eprintln!("[notice] stall scan failed: {error}");
        }
        if let Err(error) = self.store.scan_user_notice_delivery_refusals(
            now,
            &crate::inbox::runner_head::delivery_refusal_notices(),
        ) {
            eprintln!("[notice] delivery-refusal scan failed: {error}");
        }
        if let Err(error) = super::quota_wait_notice::scan(
            &self.store,
            now,
            self.work
                .non_terminal_tasks_off_runtime("user_notice.quota_wait"),
        )
        .await
        {
            eprintln!("[notice] quota-wait scan failed: {error}");
        }
        if let Err(error) = self.store.resolve_reset_spend_limit_notices(now) {
            eprintln!("[notice] spend-limit reset scan failed: {error}");
        }
        if let Err(error) = self.store.resolve_settled_import_end_notices(now) {
            eprintln!("[notice] import summary scan failed: {error}");
        }
        if let Err(error) = self.store.expire_user_notices(now) {
            eprintln!("[notice] expiry failed: {error}");
        }
        if let Err(error) = self.store.delete_expired_user_notices(now) {
            eprintln!("[notice] retention cleanup failed: {error}");
        }
        let mut count = 0;
        match self.store.missing_user_notice_push_keys(now) {
            Ok(keys) => {
                for key in keys {
                    if self
                        .push_user_notice_key(&key, now, None)
                        .await
                        .is_some_and(|r| !r.is_empty())
                    {
                        count += 1;
                    }
                }
            }
            Err(error) => eprintln!("[push] notice recovery failed: {error}"),
        }
        match self.store.schedule_user_notice_attention(&clock) {
            Ok(Some(push)) => {
                self.push_user_notice_key(&push.delivery_key, now, None)
                    .await;
                count += 1;
            }
            Ok(None) => {}
            Err(error) => eprintln!("[push] attention scheduler failed: {error}"),
        }
        if let Err(error) = self.store.prune_user_notice_summary_pushes(now) {
            eprintln!("[push] notice summary cleanup failed: {error}");
        }
        count
    }

    pub(crate) async fn recover_user_notice_pushes(&self, now: i64) -> usize {
        self.run_user_notice_push_pass_when_due(|| now).await
    }

    /// The heads with an overdue question whose project has quiet hours at `now`.
    /// A project whose settings aren't known counts as quiet until they are.
    ///
    /// The caller holds the gate of all notice passes, so this never waits. It asks for
    /// missing settings in a task of its own, and a later pass reads what that task
    /// left in `slow_settings`.
    fn heads_in_quiet_hours(
        &self,
        now: i64,
        delay: i64,
        slow_settings: &HashMap<String, Option<Value>>,
    ) -> Result<HashSet<String>, CoreStoreError> {
        let mut quiet = HashSet::new();
        let mut asked = Vec::new();
        for (head, project_root) in self.store.heads_with_overdue_questions(now, delay)? {
            let settings = match project_root.filter(|root| !root.is_empty()) {
                // Without a project folder, only the person's own settings apply.
                None => process_effective(None).ok(),
                Some(root) => {
                    let mut answer = Box::pin(project_settings(root.clone()));
                    match answer.as_mut().now_or_never() {
                        Some((_, settings)) => settings,
                        None => {
                            asked.push(answer);
                            slow_settings.get(&root).cloned().flatten()
                        }
                    }
                }
            };
            let Some(settings) = settings else {
                quiet.insert(head);
                continue;
            };
            let held = super::quiet_hours_in(&settings)
                .and_then(|hours| super::quiet_hours_contains_now(now, hours.as_ref()))
                .unwrap_or_else(|error| {
                    eprintln!("[notice] reminders for {head} wait: {error}");
                    true
                });
            if held {
                quiet.insert(head);
            }
        }
        if !asked.is_empty() {
            let gate = Arc::clone(&self.user_notice_attention_gate);
            tokio::spawn(async move {
                let answers = futures_util::future::join_all(asked).await;
                gate.lock().await.slow_settings = answers.into_iter().collect();
            });
        }
        Ok(quiet)
    }

    fn scan_user_notice_outages(
        &self,
        now: i64,
    ) -> Result<Vec<i64>, crate::inbox::scheduler::InboxError> {
        use crate::inbox::{
            family_a::CoreTemplates, family_f::OperationalReadiness, scheduler::InboxScheduler,
        };
        let scheduler = InboxScheduler::new(
            self.store.clone(),
            std::sync::Arc::new(self.inbox_observer()),
            std::sync::Arc::new(CoreTemplates::new(self.store.clone())),
            std::sync::Arc::new(OperationalReadiness::new(
                self.store.clone(),
                self.core_ctx.session_activity.clone(),
            )),
        );
        let mut requests = Vec::new();
        for head in self.store.user_notice_outage_heads()? {
            if let Ok(request) = scheduler
                .preview_target(&prefrontal_core_store::inbox::InboxTarget::Head(head), now)?
            {
                requests.push(request);
            }
        }
        // The store fills {host}, {agents} and {minutes} for each host.
        let content = prefrontal_core_store::user_notice::UserNoticeContent {
            title: "Messages aren't reaching {host}".into(),
            body: Some(
                "No message has reached {agents} for {minutes} minutes. \
                 They wait and arrive once delivery resumes."
                    .into(),
            ),
            severity: "urgent".into(),
            key: None,
            attachments: None,
        };
        Ok(self
            .store
            .scan_user_notice_outages(&requests, now, &content)?)
    }

    /// None means storage was unavailable; an empty set means the key settled.
    pub(crate) async fn push_user_notice_key(
        &self,
        key: &str,
        now: i64,
        only: Option<&HashSet<String>>,
    ) -> Option<HashSet<String>> {
        self.push_user_notice_key_with_lookup_retry(key, now, only, false)
            .await
    }

    pub(crate) async fn push_user_notice_key_with_lookup_retry(
        &self,
        key: &str,
        now: i64,
        only: Option<&HashSet<String>>,
        lookup_retry: bool,
    ) -> Option<HashSet<String>> {
        // A failed lookup must not bring back a notice the user has since read.
        // A retry after a failed push submission still allows read notices,
        // preserving its existing eligibility rule.
        let read_push = || {
            self.store
                .user_notice_push_for_key(key, now)
                .ok()
                .map(|push| {
                    push.filter(|push| {
                        !lookup_retry || push.notices.iter().all(|notice| notice.state == "unread")
                    })
                })
        };
        // Wait before acquiring the push gate: a keyed update must not delay
        // unrelated asks or urgent notices. Read the current row again after
        // the quiet window so it is the new message, not the first, that seals.
        let started = tokio::time::Instant::now();
        loop {
            let Some(push) = read_push()? else {
                return Some(HashSet::new());
            };
            let row = &push.notices[0];
            if push.summary
                || row.key.is_none()
                || self
                    .store
                    .say_notice_for_update(row.id, row.update_count)
                    .ok()?
                    .is_none()
            {
                break;
            }
            let passed = i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX);
            let quiet = crate::say::push::KEY_QUIET;
            let wait = row
                .updated_at
                .saturating_add(quiet.as_millis() as i64)
                .saturating_sub(now.saturating_add(passed));
            if wait <= 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(wait as u64).min(quiet)).await;
            let Some(latest) = read_push()? else {
                return Some(HashSet::new());
            };
            if latest.notices[0].update_count == row.update_count {
                break;
            }
        }
        // Presence and sealing can wait on the network and the vault, so they
        // run before the delivery gate. Under the gate the row and receipts
        // are read again, so concurrent delivery paths cannot submit the same
        // send and a send never carries text that changed while it was sealed.
        for _ in 0..PREPARE_ATTEMPTS {
            let Some(push) = read_push()? else {
                return Some(HashSet::new());
            };
            if only.is_none()
                && self
                    .store
                    .user_notice_push_has_receipt(&push.record_id, key)
                    .ok()?
            {
                return Some(HashSet::new());
            }
            let accepted = self
                .store
                .ask_accepted_push_devices_for_key(&push.record_id, key)
                .ok()?;
            let row = &push.notices[0];
            let say = if push.summary {
                None
            } else {
                self.store
                    .say_notice_for_update(row.id, row.update_count)
                    .ok()?
            };
            let kind = if push.summary {
                PushKind::NoticeSummary
            } else if say.is_some() {
                PushKind::AgentMessage
            } else {
                PushKind::Notice
            };
            let agent = push.notices[0].subject_agent_id.as_deref().unwrap_or("");
            let push_to_phone = if let Some(say) = &say {
                say.deliver == prefrontal_core_store::user_notice::SayNoticeDelivery::Phone
            } else {
                self.presence_push_decision(&push.record_id, kind.as_str(), agent, now, None)
                    .await
                    .1
            };
            if !push_to_phone {
                // Nothing is submitted, so this doesn't wait for the gate. Two
                // passes at once leave at worst a second desktop receipt.
                if only.is_none()
                    && self
                        .store
                        .user_notice_push_has_receipt(&push.record_id, key)
                        .ok()?
                {
                    return Some(HashSet::new());
                }
                self.record_push_results(
                    &push.record_id,
                    now,
                    Some(key),
                    vec![PushResult {
                        device: "desktop".into(),
                        fingerprint: None,
                        device_name: "desktop".into(),
                        kind,
                        accounting_kind: if kind == PushKind::AgentMessage {
                            "notice"
                        } else {
                            kind.as_str()
                        }
                        .into(),
                        apns_status: "200".into(),
                        retry_policy: prefrontal_core_store::PushRetryPolicy::Status,
                    }],
                );
                return Some(HashSet::new());
            }
            let filter = DeviceFilter {
                accepted: Some(&accepted),
                only,
            };
            let prepared = if let Some(say) = &say {
                let name = self
                    .store
                    .get_agent_row(&row.sender_id)
                    .ok()?
                    .map(|agent| agent.name)
                    .unwrap_or_else(|| row.sender_id.clone());
                let collapse_id = row.key.as_deref().map_or_else(
                    || say.collapse_id.clone(),
                    |key| crate::say::push::keyed_collapse_id(&row.sender_id, key),
                );
                self.push_sender
                    .prepare_agent_message(
                        &collapse_id,
                        crate::say::push::plaintext(row, say, &name),
                        now,
                        filter,
                    )
                    .await
            } else {
                self.push_sender
                    .prepare_user_notice(&push, self.user_notice_plaintext(&push, now), now, filter)
                    .await
            };
            if prepared.roster_unavailable() {
                // No phone was tried, so record no receipt: the notice remains
                // eligible for recovery and its pending retries stay due.
                return None;
            }
            let _guard = self.push_gates.notices.lock().await;
            // Sealing can wait on the vault. Recheck lifecycle, severity and
            // mutes before submitting, and seal again if a send changed the text.
            let Some(current) = read_push()? else {
                return Some(HashSet::new());
            };
            if current.notices != push.notices {
                // A keyed say update pushes on its own once its quiet window ends.
                if say.is_some()
                    || (!current.summary
                        && self
                            .store
                            .say_notice_for_update(
                                current.notices[0].id,
                                current.notices[0].update_count,
                            )
                            .ok()?
                            .is_some())
                {
                    return None;
                }
                continue;
            }
            if only.is_none()
                && self
                    .store
                    .user_notice_push_has_receipt(&current.record_id, key)
                    .ok()?
            {
                return Some(HashSet::new());
            }
            let accepted = self
                .store
                .ask_accepted_push_devices_for_key(&push.record_id, key)
                .ok()?;
            let reached = prepared.devices().map(str::to_owned).collect();
            let mut results = self.push_sender.deliver(prepared, now, &accepted).await;
            // Agent messages use the notice scheduler's receipts.
            for result in &mut results {
                if result.accounting_kind == PushKind::AgentMessage.as_str() {
                    result.accounting_kind = "notice".into();
                }
            }
            self.record_push_results(&push.record_id, now, Some(key), results);
            return Some(reached);
        }
        // The notice kept changing while it was sealed; a later pass sends it.
        None
    }
}
