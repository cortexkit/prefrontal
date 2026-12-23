//! Poll delayed provider results. Save each settlement, its head wake and the
//! provider cursor together before acknowledging receipt to the provider.

use super::*;
use crate::bus::event_readers::EventCadence;
use cortexkit_role_tool_provider::late_results::{
    Cursor, LateResultsReply, CURSOR_INCARNATION_CHANGED,
};
use cortexkit_role_tool_provider::result::{validate, HeldReply, ToolResult};
#[cfg(test)]
mod tests;

// Cerebellum's legacy held replies, from before held-reply/v1: a top-level
// `outcome` naming one of these means the action has not finished, so poll for
// its later result and never resend the action. Other providers mark a
// held reply with the shared held-reply/v1 `held` member instead.
pub const HELD_OUTCOMES: &[&str] = &[
    "consent_pending",
    "decision_pending",
    "approved_waiting",
    "login_pending",
];

/// How often core drains a provider's late-results feed when it holds no call
/// there. Entries for calls already answered inline are recorded and dropped;
/// this only keeps the feed from filling, so it need not be frequent.
pub const IDLE_DRAIN_INTERVAL: Duration = Duration::from_secs(5 * 60);

pub fn held_body(bytes: &[u8]) -> bool {
    let Ok(body) = serde_json::from_slice::<Value>(bytes) else {
        return false;
    };
    body.get("outcome")
        .or_else(|| body.pointer("/result/outcome"))
        .or_else(|| body.pointer("/structuredContent/outcome"))
        .and_then(Value::as_str)
        .is_some_and(|outcome| HELD_OUTCOMES.contains(&outcome))
}

/// The `held` member of a valid held-reply/v1 body. Any reason counts,
/// including `running` and reasons core does not know: the call's answer
/// still arrives later through `late_results`, so intake must pull it. Only
/// the reason says whether a person must act (`consent`, `login_handoff`,
/// `login_capture`); a held relay record by itself never means that.
pub fn held_reply_v1(bytes: &[u8]) -> Option<HeldReply> {
    let result = serde_json::from_slice::<ToolResult>(bytes).ok()?;
    validate(&result).ok()?;
    result.held().cloned()
}

pub(super) fn is_held(answer: &Value) -> bool {
    answer["outcome"] == "reply"
        && answer["replyJson"].as_str().is_some_and(|body| {
            held_reply_v1(body.as_bytes()).is_some() || held_body(body.as_bytes())
        })
}

pub(super) fn declared(description: &Value) -> bool {
    description["majors"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|major| {
            major["version"] == cortexkit_role_tool_provider::PROVIDES
                && major["ops"].as_array().is_some_and(|ops| {
                    ops.iter().any(|op| op == "late_results")
                        && ops.iter().any(|op| op == "late_results.ack")
                })
        })
}

fn is_head_route(context: &RelayContext) -> bool {
    crate::relay_custody::scope_kind(context) == Some(subc_protocol::scope::ScopeKind::Head)
}

impl HeadTools {
    fn late_result_route(&self, provider: &str) -> Result<Option<RelayContext>, String> {
        // Prefrontal serves its own results directly. A saved cursor or relay
        // record for either self identity is not a remote feed to drain.
        if prefrontal_core::is_self(provider) {
            return Ok(None);
        }
        // A saved Cerebellum cursor is provider-wide. A live head can ack it
        // after its scope epoch advances or after the last caller's scope ends.
        if provider == "cerebellum" {
            return self
                .store
                .cerebellum_late_result_route()
                .map(|route| route.map(|(_, context)| context))
                .map_err(|error| error.to_string());
        }
        self.store
            .late_result_route_record(provider)
            .map(|record| record.map(|record| record.context))
            .map_err(|error| error.to_string())
    }

    /// Poll providers with a held call or a pending ack. Every
    /// [`IDLE_DRAIN_INTERVAL`] it also drains every declared late provider and
    /// every provider core has a cursor for: providers record late entries for
    /// each keyed call, including calls answered inline (the entry is the only
    /// copy if the reply frame is lost), so without a drain those entries sit
    /// unacknowledged until they expire.
    pub async fn poll_late_results(&self) -> Result<(), String> {
        self.poll_late_results_with_cadence(None).await
    }

    pub async fn poll_late_results_with_cadence(
        &self,
        cadence: Option<&EventCadence>,
    ) -> Result<(), String> {
        let Ok(mut last_idle_drain) = self.late_pull.try_lock() else {
            return Ok(());
        };
        let (providers, drain) = self.late_poll_providers(&mut last_idle_drain, cadence)?;
        self.poll_late_providers(&providers, drain, cadence).await
    }

    fn late_poll_providers(
        &self,
        last_idle_drain: &mut tokio::time::Instant,
        cadence: Option<&EventCadence>,
    ) -> Result<(Vec<String>, bool), String> {
        let mut providers = self
            .store
            .late_result_providers()
            .map_err(|e| e.to_string())?;
        let drain = last_idle_drain.elapsed() >= IDLE_DRAIN_INTERVAL;
        if drain {
            *last_idle_drain = tokio::time::Instant::now();
            let mut drain_providers = self
                .store
                .late_result_cursor_providers()
                .map_err(|e| e.to_string())?;
            drain_providers.extend(self.catalogs.lock().unwrap().late_providers.iter().cloned());
            for provider in drain_providers {
                if !providers.contains(&provider) {
                    providers.push(provider);
                }
            }
        }
        if let Some(cadence) = cadence {
            for provider in ["aft", "basal", "cerebellum"] {
                if cadence.has_handled(provider) && !providers.iter().any(|p| p == provider) {
                    providers.push(provider.into());
                }
            }
        }
        Ok((providers, drain))
    }

    async fn poll_late_providers(
        &self,
        providers: &[String],
        drain: bool,
        cadence: Option<&EventCadence>,
    ) -> Result<(), String> {
        for provider in providers {
            if cadence.is_some_and(|cadence| !cadence.backstop_due(provider, IDLE_DRAIN_INTERVAL)) {
                continue;
            }
            let Some(context) = self.late_result_route(provider)? else {
                continue;
            };
            if !self.discover_late_provider(provider, &context).await
                || !is_head_route(&context)
                || cadence.is_some_and(|cadence| !cadence.poll_due(provider, IDLE_DRAIN_INTERVAL))
            {
                continue;
            }
            let idle = drain || cadence.is_some_and(|cadence| cadence.has_handled(provider));
            if let Err(error) = self
                .pull_late_results(provider, &context, idle, false)
                .await
            {
                eprintln!("[head-tools] {provider} late-results intake: {error}");
            }
        }
        Ok(())
    }

    fn late_provider_declared(&self, provider: &str) -> bool {
        self.catalogs
            .lock()
            .unwrap()
            .late_providers
            .contains(provider)
    }

    async fn discover_late_provider(&self, provider: &str, context: &RelayContext) -> bool {
        if self.late_provider_declared(provider) {
            return true;
        }
        let description = match self
            .port
            .describe(provider, Path::new(&context.project_root))
            .await
        {
            Ok(description) => description,
            Err(error) => {
                if self
                    .catalogs
                    .lock()
                    .unwrap()
                    .late_discovery_errors_logged
                    .insert(provider.into())
                {
                    tracing::warn!(%provider, %error, op = "role.describe", "late-result provider discovery failed");
                }
                return false;
            }
        };
        if !declared(&description) {
            return false;
        }
        self.catalogs
            .lock()
            .unwrap()
            .late_providers
            .insert(provider.into());
        true
    }

    pub async fn drain_late_results(&self, provider: &str) -> Result<Option<&'static str>, String> {
        let _pull = self.late_pull.lock().await;
        let Some(context) = self.late_result_route(provider)? else {
            return Ok(Some("no saved late-result route"));
        };
        if crate::relay_custody::scope_kind(&context) != Some(subc_protocol::scope::ScopeKind::Head)
        {
            return Ok(Some("saved late-result route is not a head route"));
        }
        if !self
            .catalogs
            .lock()
            .unwrap()
            .late_providers
            .contains(provider)
        {
            let description = self
                .port
                .describe(provider, Path::new(&context.project_root))
                .await?;
            if !declared(&description) {
                return Ok(Some("provider does not declare late results"));
            }
            self.catalogs
                .lock()
                .unwrap()
                .late_providers
                .insert(provider.into());
        }
        self.pull_late_results(provider, &context, true, true)
            .await?;
        Ok(None)
    }

    async fn control(
        &self,
        provider: &str,
        context: &RelayContext,
        name: &str,
        arguments: Value,
    ) -> Result<Value, ErrorBody> {
        let progress = AtomicBool::new(false);
        let answer = tokio::time::timeout(
            Duration::from_secs(4),
            self.port.call_projected(
                provider,
                context,
                serde_json::to_vec(&json!({"name":name,"arguments":arguments})).unwrap(),
                &progress,
            ),
        )
        .await
        .map_err(|_| error("module_timeout", name))?
        .map_err(|failure| match failure {
            CallFailure::NotSent(message) | CallFailure::Unknown(message) => {
                error("module_timeout", message)
            }
        })?;
        if answer["outcome"] == "provider_error" {
            return Err(serde_json::from_value(answer["error"].clone())
                .map_err(|e| error("invalid_response", e.to_string()))?);
        }
        serde_json::from_str(answer["replyJson"].as_str().unwrap_or(""))
            .map_err(|e| error("invalid_response", e.to_string()))
    }

    async fn ack_late(
        &self,
        provider: &str,
        context: &RelayContext,
        cursor: &Cursor,
    ) -> Result<(), ErrorBody> {
        if self
            .control(
                provider,
                context,
                "late_results.ack",
                json!({"through":cursor}),
            )
            .await?
            != json!({})
        {
            return Err(error(
                "invalid_response",
                "late_results.ack requires an empty object",
            ));
        }
        Ok(())
    }

    async fn pull_late_results(
        &self,
        provider: &str,
        context: &RelayContext,
        drain: bool,
        event: bool,
    ) -> Result<(), String> {
        let stored = self
            .store
            .late_result_cursor(provider)
            .map_err(|e| e.to_string())?;
        let mut since = stored.as_ref().map(|(cursor, _)| cursor.clone());
        let has_held = !self
            .store
            .open_held_relays(provider)
            .map_err(|e| e.to_string())?
            .is_empty();
        if event
            && !has_held
            && self
                .store
                .has_open_relay(provider)
                .map_err(|e| e.to_string())?
        {
            return Err(format!(
                "a {provider} call is still in flight; the late-result pull waits for its reply"
            ));
        }
        let mut first_idle_drain = stored.is_none() && drain && !has_held;
        if let Some((cursor, true)) = stored {
            match self.ack_late(provider, context, &cursor).await {
                Ok(()) => self
                    .store
                    .mark_late_results_acked(provider, &cursor)
                    .map_err(|e| e.to_string())?,
                Err(error) if error.code == CURSOR_INCARNATION_CHANGED => {
                    since = None;
                    if !has_held {
                        self.store
                            .mark_late_results_acked(provider, &cursor)
                            .map_err(|e| e.to_string())?;
                    }
                }
                Err(error) => return Err(error.message),
            }
        }
        // With nothing held, pull only on an idle drain, and not while a call
        // is still in flight: its late entry could arrive before its inline
        // reply and be filed as a held result too.
        if !has_held
            && (!drain
                || self
                    .store
                    .has_open_relay(provider)
                    .map_err(|e| e.to_string())?)
        {
            return if event {
                Err(format!("no late result is held for {provider}, and an idle pull isn't safe while a call is in flight"))
            } else {
                Ok(())
            };
        }
        let mut reset = since.is_none();
        loop {
            let body = match self
                .control(
                    provider,
                    context,
                    "late_results",
                    json!({"since":since,"limit":100}),
                )
                .await
            {
                Ok(body) => body,
                Err(error) if error.code == CURSOR_INCARNATION_CHANGED && !reset => {
                    since = None;
                    reset = true;
                    continue;
                }
                Err(error) => return Err(error.message),
            };
            let reply: LateResultsReply =
                serde_json::from_value(body).map_err(|e| e.to_string())?;
            if reply.more && since.as_ref() == Some(&reply.cursor) {
                return Err("late_results cursor made no progress".into());
            }
            if self
                .store
                .late_results_need_apply(provider, &reply)
                .map_err(|e| e.to_string())?
            {
                self.store
                    .apply_late_results(provider, &reply, crate::relay_custody::now_ms())
                    .map_err(|e| e.to_string())?;
                if first_idle_drain {
                    eprintln!(
                        "[head-tools] started draining {provider}'s late results: core held no call there, so its entries had never been acknowledged"
                    );
                    first_idle_drain = false;
                }
                self.ack_late(provider, context, &reply.cursor)
                    .await
                    .map_err(|e| e.message)?;
                self.store
                    .mark_late_results_acked(provider, &reply.cursor)
                    .map_err(|e| e.to_string())?;
            }
            if !reply.more {
                break;
            }
            since = Some(reply.cursor);
        }
        Ok(())
    }
}
