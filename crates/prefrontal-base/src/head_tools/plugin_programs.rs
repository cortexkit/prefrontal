use std::collections::BTreeSet;
use std::path::Path;

use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use crate::fetch_plan::preflight::{manifest_from_answer_for_preset, omitted_tool_names, Manifest};
use crate::runner_head_tools::PLEXUS_HEAD_PROVIDER;

impl super::HeadTools {
    /// Plexus's `head` catalog narrowed to the granted plugin `tags`: their
    /// program tools and capability guides. Plexus serves a plugin's tools
    /// only on a route stamped with the Fonso that holds the grant, so this
    /// reads on `scope` through the same call a head program's catalog read
    /// uses, never on core's unscoped preflight route. The answer is always
    /// live: a notice about a changed plugin is written from it.
    pub async fn plugin_catalog(
        &self,
        root: &Path,
        scope: &crate::flow_relay::HeadScope,
        tags: &BTreeSet<String>,
    ) -> Result<Manifest, ErrorBody> {
        let request = json!({"preset": "head", "params": {"capabilities": [], "tools": tags}});
        let answer = super::run_catalog_cache::read_full_catalog(
            self.port.as_ref(),
            PLEXUS_HEAD_PROVIDER,
            root,
            request,
            scope,
        )
        .await?;
        self.omitted_tool_warnings.warn(
            &scope.agent_id,
            PLEXUS_HEAD_PROVIDER,
            &omitted_tool_names(&answer),
        );
        manifest_from_answer_for_preset(PLEXUS_HEAD_PROVIDER, &answer, Some("head"))
            .map_err(|error| ErrorBody::new(error.code(), error.to_string()))
    }
}

pub(super) fn is_plugin_tag(tag: &str) -> bool {
    tag.starts_with("plugin:")
}

pub(super) fn carries_plugin_tag(tool: &Value) -> bool {
    tool["capabilities"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .any(is_plugin_tag)
}

pub(super) fn granted_extra(capabilities: &[String], granted: &BTreeSet<String>) -> bool {
    let mut tags = capabilities.iter().filter(|tag| is_plugin_tag(tag));
    tags.next().is_some_and(|tag| granted.contains(tag)) && tags.next().is_none()
}
