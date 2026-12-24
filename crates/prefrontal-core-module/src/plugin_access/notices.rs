//! The inbox notice a Fonso gets when the person turns a catalog plugin on
//! or off for it, from Service Connections' `plugin_access_changed` event.

use std::collections::BTreeSet;
use std::path::Path;

use cortexkit_role_agent_inbox::post::Attention;
use cortexkit_role_tool_provider::plugin_package_for_tag;
use prefrontal_base::bus::event_readers::{PluginAccessCause, PluginAccessChange, ReadFailure};
use prefrontal_base::fetch_plan::head_selection::capability_knowhow_id;
use prefrontal_base::knowhow::tool_skills::{granted_plugin_skills, has_plugin_program_tool};
use prefrontal_core_store::inbox::{CoreNotice, CoreNoticeOutcome, InboxTarget};
use serde_json::json;

use super::{mark_access_changed, State};
use crate::manager_runtime::ManagerRuntime;

/// The inbox family of plugin on and off notices.
pub(crate) const FAMILY: &str = "plugin_access_notice";

enum PluginOffer {
    NoTools,
    Tools { guide: Option<String> },
}

fn on_text(title: &str, summary: Option<&str>, guide: Option<&str>) -> String {
    let mut text = format!("{title} is now on for you: the person turned it on.");
    if let Some(summary) = summary {
        text.push_str(&format!("\nWhat it does: {summary}"));
    }
    match guide {
        Some(guide) => text.push_str(&format!(
            "\nRead knowhow(id=\"{guide}\") before using it, then call its tools from a code program."
        )),
        None => text.push_str("\nCall its tools from a code program."),
    }
    text.push_str("\nTell the person it's ready and ask what they'd like done with it.");
    text
}

/// An update of the plugin or its removal ends the access too, and the event
/// doesn't say which it was, so the text doesn't name a reason.
fn off_text(title: &str) -> String {
    format!("{title} is now off for you. Its tools no longer work for you, so don't call them. If you need it, ask the person to turn it on in the Catalog.")
}

pub(super) fn present(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|value| !value.is_empty())
}

/// Service Connections' recorded event bodies, checked against their sums:
/// a grant naming the plugin's title and summary, and one naming neither.
#[cfg(test)]
pub(crate) fn sample_bodies() -> (&'static [u8], &'static [u8]) {
    use sha2::{Digest, Sha256};
    const SUMS: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/plugin-access-changed-v1/SHA256SUMS"
    ));
    let titled: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/plugin-access-changed-v1/body-titled.json"
    ));
    let bare: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/plugin-access-changed-v1/body-bare.json"
    ));
    for (name, bytes) in [("body-titled.json", titled), ("body-bare.json", bare)] {
        let line = format!("{:x}  {name}", Sha256::digest(bytes));
        assert!(SUMS.lines().any(|sum| sum == line), "{name} changed");
    }
    (titled, bare)
}

impl ManagerRuntime {
    /// Invalidate configuration for every valid delivery. Only changes that
    /// Plexus recorded with a grant instance may produce a notice.
    pub(crate) async fn notify_plugin_access_changed(
        &self,
        change: PluginAccessChange,
    ) -> Result<(), ReadFailure> {
        let agent = change.agent_id.as_str();
        let package = change.package.as_str();
        mark_access_changed(agent);
        self.core_ctx.head_tools.forget_run_catalogs(agent);
        crate::agent_configuration::plugin_delivery::access_changed(&self.store, agent, package)?;

        let Some((cause, instance)) = change.cause.zip(change.grant_instance.as_deref()) else {
            return Ok(());
        };
        if !self.store.inbox_is_live_head(agent).map_err(store_retry)? {
            return Ok(());
        }
        if let Some(request) = &change.request {
            return self
                .notify_access_answer(&change, request, cause == PluginAccessCause::AccessAdded)
                .await;
        }
        let deferred = self
            .store
            .deferred_plugin_notice(agent, package)
            .map_err(store_retry)?
            .filter(|note| note.grant_instance == instance);
        if deferred.as_ref().is_some_and(|note| note.cancelled) {
            return Ok(());
        }
        let state = match cause {
            PluginAccessCause::ToolsChanged if deferred.is_none() => return Ok(()),
            PluginAccessCause::Granted | PluginAccessCause::ToolsChanged => State::Granted,
            PluginAccessCause::Revoked if deferred.is_some() => {
                if self
                    .plugin_access_is_current(agent, package, State::None, instance)
                    .await?
                {
                    self.store
                        .cancel_deferred_plugin_notice(agent, package, instance)
                        .map_err(store_retry)?;
                }
                return Ok(());
            }
            PluginAccessCause::Revoked => State::None,
            // The person's answer to a request was posted above.
            PluginAccessCause::AccessAdded | PluginAccessCause::AccessDeclined => return Ok(()),
        };
        let key = transition_key(agent, package, state, instance);
        if self
            .store
            .inbox_core_notice_recorded(FAMILY, &key)
            .map_err(store_retry)?
        {
            return Ok(());
        }
        let last = self
            .store
            .inbox_latest_head_core_source(FAMILY, agent, "package", package)
            .map_err(store_retry)?;
        if last.as_ref().is_some_and(|last| {
            last["state"] == state.switch()
                && (state == State::None || last["grant_instance"] == instance)
        }) {
            return Ok(());
        }
        // If a later grant was announced, an off event for an earlier announced
        // grant is stale. An unseen instance may be a rotation, so verify its
        // withdrawal with Plexus instead of inferring it from notice history.
        if state == State::None
            && last.as_ref().is_some_and(|last| {
                last["state"] == State::Granted.switch()
                    && last["grant_instance"]
                        .as_str()
                        .is_some_and(|last| last != instance)
            })
            && self
                .store
                .inbox_core_notice_recorded(
                    FAMILY,
                    &transition_key(agent, package, State::Granted, instance),
                )
                .map_err(store_retry)?
        {
            return Ok(());
        }
        let (title, summary) = match &deferred {
            Some(note) => (note.title.as_deref(), note.summary.as_deref()),
            None => (
                present(change.title.as_deref()),
                present(change.summary.as_deref()),
            ),
        };
        let offer = match state {
            State::Granted => self.plugin_offer(agent, package).await?,
            State::None => PluginOffer::NoTools,
        };
        // The catalog read can take several calls. Verify current access after
        // it, just before recording a wait or announcing a change.
        if !self
            .plugin_access_is_current(agent, package, state, instance)
            .await?
        {
            return Ok(());
        }
        let title_or_package = title.unwrap_or(package);
        let text = match state {
            State::Granted => match offer {
                PluginOffer::Tools { guide } => {
                    on_text(title_or_package, summary, guide.as_deref())
                }
                PluginOffer::NoTools => {
                    if cause == PluginAccessCause::Granted {
                        self.store
                            .defer_plugin_notice(agent, package, instance, title, summary)
                            .map_err(store_retry)?;
                    }
                    return Ok(());
                }
            },
            State::None => off_text(title_or_package),
        };
        let notice = CoreNotice {
            family: FAMILY,
            idempotency_key: key,
            text,
            read_more: "knowhow".into(),
            source: json!({"agent_id": agent, "package": package, "state": state.switch(),
                           "grant_instance": instance}),
            template: None,
            slots: Default::default(),
            replace_key: None,
            // Turning a plugin on is news the Fonso can act on at once; off
            // waits for its next turn.
            attention: match state {
                State::Granted => Attention::Wake,
                State::None => Attention::Ride,
            },
        };
        let now = crate::clock::now_ms();
        let outcome = match state {
            State::Granted => self.store.insert_plugin_on_notice(
                agent,
                package,
                (cause == PluginAccessCause::ToolsChanged).then_some(instance),
                &notice,
                now,
            ),
            State::None => self
                .store
                .inbox_insert_core_notice(&InboxTarget::Head(agent.into()), &notice, now)
                .map(Some),
        }
        .map_err(store_retry)?;
        match outcome {
            None => (),
            Some(CoreNoticeOutcome::Inserted { .. }) => self.inbox.kick_runner_head_inbox(agent),
            Some(other) => {
                return Err(ReadFailure::Retry(format!(
                    "plugin access notice was not inserted: {other:?}"
                )))
            }
        }
        Ok(())
    }

    async fn plugin_access_is_current(
        &self,
        agent: &str,
        package: &str,
        state: State,
        instance: &str,
    ) -> Result<bool, ReadFailure> {
        let current = self
            .plugin_access()
            .current_access(agent, package)
            .await
            .map_err(ReadFailure::Retry)?;
        Ok(current.state == state
            && (state == State::None || current.grant_instance.as_deref() == Some(instance)))
    }

    /// Read readiness and guide availability from the same head-scoped catalog.
    /// A failed read is not evidence that the plugin offered no tools.
    async fn plugin_offer(&self, agent: &str, package: &str) -> Result<PluginOffer, ReadFailure> {
        let plugins = self
            .plugin_access()
            .list(agent)
            .await
            .map_err(ReadFailure::Retry)?;
        let Some(tag) = plugins
            .into_iter()
            .filter(|plugin| plugin.package == package && plugin.state == State::Granted)
            .filter_map(|plugin| plugin.tag)
            .find(|tag| plugin_package_for_tag(tag).as_deref() == Some(package))
        else {
            return Ok(PluginOffer::NoTools);
        };
        let binding = self
            .store
            .runner_head_binding(agent)
            .map_err(store_retry)?
            .ok_or_else(|| {
                ReadFailure::Retry(
                    "cannot read plugin catalog without a runner head binding".into(),
                )
            })?;
        let scope = prefrontal_base::codemode_scope::head_preflight_scope(&self.store, agent)
            .map_err(ReadFailure::Retry)?;
        let tags = BTreeSet::from([tag.clone()]);
        let manifest = self
            .core_ctx
            .head_tools
            .plugin_catalog(Path::new(&binding.project_root), &scope, &tags)
            .await
            .map_err(|error| ReadFailure::Retry(error.message))?;
        if !has_plugin_program_tool(&manifest, &tag) {
            return Ok(PluginOffer::NoTools);
        }
        let (skills, _) = granted_plugin_skills(&manifest, &tags);
        let id = capability_knowhow_id(&tag);
        let guide = skills.iter().any(|skill| skill.id == id).then_some(id);
        Ok(PluginOffer::Tools { guide })
    }
}

fn transition_key(agent: &str, package: &str, state: State, instance: &str) -> String {
    let cause = match state {
        State::Granted => "granted",
        State::None => "revoked",
    };
    digest_key(
        "plugin-access",
        &json!([agent, package, cause, instance]).to_string(),
    )
}

pub(super) fn digest_key(prefix: &str, identity: &str) -> String {
    let digest = cortexkit_bus_trait::ContentDigest::of_bytes(identity.as_bytes());
    format!("{prefix}:{digest}")
}

pub(super) fn store_retry(error: prefrontal_core_store::CoreStoreError) -> ReadFailure {
    ReadFailure::Retry(error.to_string())
}
