use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

use cortexkit_role_tool_provider::plugin_package_for_tag;
use futures_util::stream::{self, StreamExt, TryStreamExt};
use prefrontal_base::fetch_plan::preflight::Manifest;
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};
use subc_client_rs::CallOptions;
use subc_protocol::{BindIdentity, RouteTarget};

use crate::{catalog_follower::CatalogSlot, manager_runtime::ManagerRuntime, BoxFuture};

pub(crate) const MODULE: &str = "plexus";
const TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Default)]
struct AgentChanges {
    plugin: u64,
    access: u64,
    local: u64,
    local_revision: Option<String>,
}
prefrontal_core::held_bytes!(AgentChanges { local_revision });

static CHANGES: std::sync::LazyLock<Mutex<BTreeMap<String, AgentChanges>>> =
    std::sync::LazyLock::new(|| {
        prefrontal_core::held_memory::lazy("plugin_access.changes", &CHANGES)
    });
// The wake is shared, but watches only recheck when their own counters move.
static WATCH_WAKE: std::sync::LazyLock<tokio::sync::watch::Sender<u64>> =
    std::sync::LazyLock::new(|| tokio::sync::watch::Sender::new(0));

pub(crate) fn mark_changed(agent: &str) {
    change(agent, |state| state.plugin += 1);
}

fn mark_access_changed(agent: &str) {
    change(agent, |state| {
        state.plugin += 1;
        state.access += 1;
    });
}

pub(crate) fn observe_local_skills(agent: &str, revision: &str) {
    let changed = {
        let mut agents = CHANGES.lock().unwrap();
        let state = agents.entry(agent.to_owned()).or_default();
        match state.local_revision.as_deref() {
            None => {
                // The first observation establishes a baseline, not a change.
                state.local_revision = Some(revision.to_owned());
                false
            }
            Some(previous) if previous != revision => {
                state.local_revision = Some(revision.to_owned());
                state.local += 1;
                true
            }
            Some(_) => false,
        }
    };
    if changed {
        wake_watches();
    }
}

fn change(agent: &str, update: impl FnOnce(&mut AgentChanges)) {
    update(CHANGES.lock().unwrap().entry(agent.to_owned()).or_default());
    wake_watches();
}

fn wake_watches() {
    WATCH_WAKE.send_modify(|wake| *wake = wake.wrapping_add(1));
}

pub(crate) fn generation(agent: &str) -> u64 {
    CHANGES
        .lock()
        .unwrap()
        .get(agent)
        .map_or(0, |state| state.plugin)
}

pub(crate) fn watch_counters(agent: &str) -> (u64, u64, u64) {
    CHANGES
        .lock()
        .unwrap()
        .get(agent)
        .map_or((0, 0, 0), |state| (state.plugin, state.local, state.access))
}

/// Changes after a plugin invalidation or a new local skill observation.
pub(crate) fn watch_wake() -> tokio::sync::watch::Receiver<u64> {
    WATCH_WAKE.subscribe()
}

#[derive(Clone, Copy, Deserialize, Debug, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum State {
    Granted,
    None,
}

impl State {
    pub(crate) fn switch(self) -> &'static str {
        match self {
            Self::Granted => "on",
            Self::None => "off",
        }
    }
}

#[derive(Clone, Deserialize)]
pub(crate) struct Plugin {
    pub(crate) package: String,
    pub(crate) state: State,
    tag: Option<String>,
    pub(crate) title: Option<String>,
}

#[derive(Deserialize)]
struct Plugins {
    plugins: Vec<Plugin>,
}

#[derive(Deserialize)]
struct Access {
    state: State,
}

#[derive(Deserialize)]
struct CurrentAccess {
    state: State,
    grant_instance: Option<String>,
}

/// A plugin `plugin_access.list` shows granted that grants no capability tag.
#[derive(Debug, PartialEq)]
pub(crate) struct LeftOut {
    pub(crate) package: String,
    pub(crate) tag: Option<String>,
    pub(crate) reason: &'static str,
}

pub(crate) struct Client<'a> {
    connection_file: &'a Path,
    catalog_consumer: CatalogSlot,
}

impl ManagerRuntime {
    pub(crate) fn plugin_access(&self) -> Client<'_> {
        Client {
            connection_file: self.connection_file(),
            catalog_consumer: self.catalog_consumer(),
        }
    }

    /// The tools and guides that Service Connections serves `agent` for its
    /// plugins `tags`, read on the Fonso's own head scope.
    pub(crate) async fn plugin_tool_catalog(
        &self,
        agent: &str,
        tags: &BTreeSet<String>,
    ) -> Result<Manifest, String> {
        let binding = self
            .store
            .runner_head_binding(agent)
            .map_err(|error| error.to_string())?
            .ok_or("cannot read plugin catalog without a runner head binding")?;
        let scope = prefrontal_base::codemode_scope::head_preflight_scope(&self.store, agent)?;
        self.core_ctx
            .head_tools
            .plugin_catalog(Path::new(&binding.project_root), &scope, tags)
            .await
            .map_err(|error| error.message)
    }
}

pub(crate) fn granted_tags<'a>(
    connection_file: &'a Path,
    catalog_consumer: &'a CatalogSlot,
    agent: &'a str,
) -> BoxFuture<'a, Result<BTreeSet<String>, String>> {
    Box::pin(async move {
        Client {
            connection_file,
            catalog_consumer: catalog_consumer.clone(),
        }
        .granted_tags(agent)
        .await
    })
}

impl Client<'_> {
    pub(crate) async fn list(&self, agent: &str) -> Result<Vec<Plugin>, String> {
        self.call::<Plugins>("plugin_access.list", json!({"agent_id": agent}))
            .await
            .map(|reply| reply.plugins)
    }

    async fn get(&self, agent: &str, package: &str) -> Result<State, String> {
        self.access("plugin_access.get", agent, package).await
    }

    async fn current_access(&self, agent: &str, package: &str) -> Result<CurrentAccess, String> {
        self.call(
            "plugin_access.get",
            json!({"agent_id": agent, "package": package}),
        )
        .await
    }

    pub(crate) async fn granted_tags(&self, agent: &str) -> Result<BTreeSet<String>, String> {
        self.granted_tags_explained(agent)
            .await
            .map(|(tags, _)| tags)
    }

    /// The capability tags of `agent`'s granted plugins, and each plugin the
    /// list shows granted that has no usable tag, with the reason.
    pub(crate) async fn granted_tags_explained(
        &self,
        agent: &str,
    ) -> Result<(BTreeSet<String>, Vec<LeftOut>), String> {
        let plugins = self.list(agent).await?;
        self.listed_tags_explained(agent, plugins).await
    }

    /// [`Self::granted_tags`] for a list the caller has already read, warning
    /// for each granted plugin whose guide this leaves out.
    pub(crate) async fn listed_tags(
        &self,
        agent: &str,
        plugins: Vec<Plugin>,
    ) -> Result<BTreeSet<String>, String> {
        let (tags, left_out) = self.listed_tags_explained(agent, plugins).await?;
        for LeftOut {
            package,
            tag,
            reason,
        } in left_out
        {
            tracing::warn!(
                agent,
                provider = MODULE,
                package,
                tag = tag.as_deref().unwrap_or("none"),
                reason,
                "knowhow left out a granted plugin's skill: its grant has no usable capability tag"
            );
        }
        Ok(tags)
    }

    async fn listed_tags_explained(
        &self,
        agent: &str,
        plugins: Vec<Plugin>,
    ) -> Result<(BTreeSet<String>, Vec<LeftOut>), String> {
        let mut left_out = Vec::new();
        let mut tagged = BTreeMap::new();
        for plugin in plugins {
            if plugin.state != State::Granted {
                continue;
            }
            match plugin.tag {
                Some(tag)
                    if plugin_package_for_tag(&tag).as_deref() == Some(plugin.package.as_str()) =>
                {
                    tagged.insert(plugin.package, tag);
                }
                tag => {
                    let reason = if tag.is_some() {
                        "the list row's capability tag names another package"
                    } else {
                        "the list row has no capability tag"
                    };
                    left_out.push(LeftOut {
                        package: plugin.package,
                        tag,
                        reason,
                    });
                }
            }
        }
        let answers: Vec<_> = stream::iter(tagged)
            .map(|(package, tag)| async move {
                self.get(agent, &package)
                    .await
                    .map(|state| (package, tag, state))
            })
            .buffer_unordered(8)
            .try_collect()
            .await?;
        let mut tags = BTreeSet::new();
        for (package, tag, state) in answers {
            if state == State::Granted {
                tags.insert(tag);
            } else {
                left_out.push(LeftOut {
                    package,
                    tag: Some(tag),
                    reason: "plugin_access.get does not answer granted",
                });
            }
        }
        Ok((tags, left_out))
    }

    async fn access(&self, method: &str, agent: &str, package: &str) -> Result<State, String> {
        self.call::<Access>(method, json!({"agent_id": agent, "package": package}))
            .await
            .map(|reply| reply.state)
    }

    async fn call<T: DeserializeOwned>(&self, method: &str, params: Value) -> Result<T, String> {
        let request = json!({"method": method, "params": params});
        #[cfg(any(test, feature = "test-support"))]
        if let Some(reply) = crate::agent_configuration::test_support::plugin_reply(&request) {
            return decode(&reply?);
        }
        let reply = tokio::time::timeout(TIMEOUT, async {
            let consumer = crate::catalog_follower::shared_daemon_catalog_consumer(
                self.connection_file,
                &self.catalog_consumer,
            )
            .await
            .map_err(|error| error.message)?;
            prefrontal_base::route_open::call(
                &consumer,
                RouteTarget::ManagementSurface {
                    module_id: MODULE.into(),
                },
                BindIdentity::new(prefrontal_core::MODULE_ID, "plugin-access"),
                request.to_string().into_bytes(),
                CallOptions {
                    timeout: TIMEOUT,
                    ..Default::default()
                },
            )
            .await
            .map_err(|error| error.to_string())
        })
        .await
        .map_err(|error| error.to_string())??;
        decode(&reply)
    }
}

fn decode<T: DeserializeOwned>(reply: &[u8]) -> Result<T, String> {
    #[derive(Deserialize)]
    struct Envelope<T> {
        result: T,
    }
    serde_json::from_slice::<Envelope<T>>(reply)
        .map(|reply| reply.result)
        .map_err(|error| error.to_string())
}

#[cfg(test)]
mod knowhow_tests;
#[cfg(test)]
mod notice_tests;
pub(crate) mod notices;
mod request_notices;

#[cfg(test)]
mod added_server_tests {
    use sha2::{Digest, Sha256};

    const VECTOR: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/connections-app-v1/mcp-access.json"
    ));
    const SUMS: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/connections-app-v1/SHA256SUMS"
    ));
    const PACKAGE: &str = "@local/plugin-teamdocs";
    const TAG: &str = "plugin:local.teamdocs/v1";
    const TITLE: &str = "Team docs";

    fn pinned() -> serde_json::Value {
        assert!(SUMS
            .lines()
            .any(|line| line == format!("{:x}  mcp-access.json", Sha256::digest(VECTOR))));
        serde_json::from_slice(VECTOR).expect("pinned connections-app vector decodes")
    }

    #[test]
    fn added_server_row_decodes_with_title_and_tag() {
        let sample = pinned();
        let body = &sample["list"]["reply"]["body"]["result"];
        let decoded: super::Plugins =
            serde_json::from_value(body.clone()).expect("list body decodes as Plugins");
        assert_eq!(decoded.plugins.len(), 1);
        let row = &decoded.plugins[0];
        assert_eq!(row.package, PACKAGE);
        assert_eq!(row.state, super::State::None);
        assert_eq!(row.tag.as_deref(), Some(TAG));
        // The person's name for the server survives the reader instead of
        // being dropped with the unknown-field default.
        assert_eq!(row.title.as_deref(), Some(TITLE));
        // The capability-tag grammar accepts the local tag, and it maps back
        // to the added-server package.
        assert_eq!(
            cortexkit_role_tool_provider::check_capability_tag(TAG),
            Ok(())
        );
        assert_eq!(
            cortexkit_role_tool_provider::plugin_package_for_tag(TAG).as_deref(),
            Some(PACKAGE)
        );
    }

    #[test]
    fn added_server_delivery_request_uses_the_package_not_the_tag() {
        let request = serde_json::json!({
            "agentId": "agent",
            "expectedRevision": 0,
            "requestKey": "key",
            "changes": [{"kind": "plugin", "id": PACKAGE, "delivery": "pinned"}],
        });
        assert!(
            serde_json::from_value::<crate::agent_configuration::ChangeRequest>(request).is_ok()
        );
    }

    #[tokio::test]
    async fn configuration_lists_added_server_under_its_title_without_raw_tag() {
        let sample = pinned();
        let list_body = sample["list"]["reply"]["body"].clone();
        let runtime = crate::manager_runtime::tests::runtime();
        let _persona = crate::agent_configuration::test_support::use_configuration_fixture(true);
        let agent = runtime
            .store
            .create_agent_row(&prefrontal_core_store::agent_registry::CreateAgentRow {
                name: "Added server".into(),
                tag: "added-server".into(),
                role: prefrontal_core_store::agent_registry::AgentRole::Head,
                project_id: Some("project-added-server".into()),
                workspace_id: None,
                persona_ref: None,
                residence: prefrontal_core_store::agent_registry::AgentResidence {
                    machine_id: runtime
                        .store
                        .ensure_local_machine_binding()
                        .unwrap()
                        .machine_id,
                    harness: prefrontal_core_store::agent_registry::ResidenceHarness::OpenCode,
                    address_json: serde_json::json!({"server": "s", "session": "s", "version": 1})
                        .to_string(),
                    epoch: 0,
                    state: prefrontal_core_store::agent_registry::ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap()
            .agent_id;
        let expected = agent.clone();
        let fixture =
            crate::agent_configuration::test_support::use_plugin_fixture(move |request| {
                assert_eq!(request["params"]["agent_id"], expected);
                Ok(list_body.clone())
            });
        let read = runtime
            .read_agent_configuration(crate::agent_configuration::ReadRequest {
                agent_id: agent.clone(),
            })
            .await
            .unwrap();
        drop(fixture);
        let plugins = read["plugins"].as_array().expect("plugins array");
        assert_eq!(plugins.len(), 1, "added-server row is listed, not dropped");
        assert_eq!(plugins[0]["package"], PACKAGE);
        assert_eq!(plugins[0]["state"], "off");
        assert_eq!(plugins[0]["delivery"], "search");
        assert_eq!(plugins[0]["title"], TITLE);
        assert!(
            plugins[0].get("tag").is_none(),
            "raw capability tag stays out of the page"
        );
    }

    #[tokio::test]
    async fn granted_added_server_tag_reaches_granted_tags_like_any_plugin() {
        use crate::agent_configuration::test_support::use_plugin_fixture;
        const AGENT: &str = "agent_added_server_grant";
        let runtime = crate::manager_runtime::tests::runtime();
        let fixture = use_plugin_fixture(|request| {
            if request
                == &serde_json::json!({"method": "plugin_access.list", "params": {"agent_id": AGENT}})
            {
                return Ok(serde_json::json!({"result": {"plugins": [
                    {"package": PACKAGE, "state": "granted", "tag": TAG, "title": TITLE},
                ]}}));
            }
            assert_eq!(
                request,
                &serde_json::json!({"method": "plugin_access.get", "params": {"agent_id": AGENT, "package": PACKAGE}})
            );
            Ok(serde_json::json!({"result": {"state": "granted"}}))
        });
        let tags = super::granted_tags(
            runtime.connection_file(),
            &runtime.catalog_consumer(),
            AGENT,
        )
        .await
        .unwrap();
        drop(fixture);
        assert!(
            tags.contains(TAG),
            "granted @local tag authorizes plugin tools like a catalog plugin grant"
        );
    }

    #[tokio::test]
    async fn a_failed_plugin_get_refuses_the_program_grant_read() {
        use crate::agent_configuration::test_support::use_plugin_fixture;
        let runtime = crate::manager_runtime::tests::runtime();
        let _fixture = use_plugin_fixture(|request| match request["method"].as_str() {
            Some("plugin_access.list") => Ok(serde_json::json!({"result":{"plugins":[
                {"package":PACKAGE,"state":"granted","tag":TAG},
                {"package":"@cortexkit/plugin-notion","state":"granted","tag":"plugin:cortexkit.notion/v1"},
                {"package":"@cortexkit/plugin-mismatch","state":"granted","tag":"plugin:cortexkit.drive/v1"}
            ]}})),
            Some("plugin_access.get") if request["params"]["package"] == PACKAGE => {
                Ok(serde_json::json!({"result":{"state":"granted"}}))
            }
            Some("plugin_access.get")
                if request["params"]["package"] == "@cortexkit/plugin-notion" =>
            {
                Err("plugin get failed".into())
            }
            _ => panic!("unexpected plugin access request: {request}"),
        });
        assert_eq!(
            runtime.plugin_access().granted_tags("agent").await,
            Err("plugin get failed".into())
        );
    }
}
