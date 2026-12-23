use cortexkit_role_tool_provider::call::{self, CallStep};
use serde::{Deserialize, Deserializer};
use serde_json::Value;

use crate::{CoreState, RouteContext, RouteSurface};

#[derive(Debug, Default, Deserialize)]
pub(crate) struct ToolCallEnvelope {
    pub(crate) name: String,
    #[serde(default)]
    pub(crate) arguments: Value,
    #[serde(default)]
    pub(crate) tool_call_id: Option<String>,
    /// The consumer's key for this call: the head relay's key (`HeadTools::serve`
    /// sends it), or Broca's key for a worker's dispatch, the same on every repeat.
    #[serde(default)]
    pub(crate) call_key: Option<String>,
    #[serde(default)]
    pub(crate) schema_pin: Value,
    /// The calling head session's own directory, which `HeadTools::serve`
    /// checked before relaying a call to core's `sidekick`.
    #[serde(default)]
    pub(crate) caller_session_directory: Option<String>,
    #[serde(default, rename = "fork_id", deserialize_with = "field_present")]
    pub(crate) fork_id_present: bool,
    #[serde(default, deserialize_with = "decode_step")]
    pub(crate) step: Option<Result<CallStep, subc_protocol::ErrorBody>>,
}

fn field_present<'de, D: serde::Deserializer<'de>>(value: D) -> Result<bool, D::Error> {
    serde::de::IgnoredAny::deserialize(value).map(|_| true)
}

fn decode_step<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Result<CallStep, subc_protocol::ErrorBody>>, D::Error> {
    let value = Value::deserialize(deserializer)?;
    let body = Value::Object([(call::STEP_FIELD.to_owned(), value)].into_iter().collect());
    Ok(call::step(&body).transpose())
}

impl ToolCallEnvelope {
    pub(crate) fn check_owned_tool(
        &self,
        catalog_tool: Option<cortexkit_role_tool_provider::catalog::CatalogTool>,
    ) -> Result<(), subc_protocol::ErrorBody> {
        if let Some(tool) = catalog_tool.filter(|tool| tool.version.is_some()) {
            prefrontal_core_module::forwarding_provider::check_owned_call_pin(
                &self.schema_pin,
                &tool,
            )?;
        }
        Ok(())
    }

    pub(crate) fn classic_owned_catalog_tool(
        &self,
        state: &CoreState,
        route: &RouteContext,
    ) -> Option<cortexkit_role_tool_provider::catalog::CatalogTool> {
        use prefrontal_core_module::{forwarding_provider as forwarding, inbox, notify, say};
        match self.name.as_str() {
            "submit" => state.manager.sidekick_submit_catalog_tool(&route.session),
            "emit_section" => Some(forwarding::emit_section_catalog_tool()),
            name @ ("record_claim" | "record_finding") => {
                crate::tool_call_dispatch::seat_record_tool::catalog_tool(name)
            }
            "review" => Some(forwarding::review_catalog_tool()),
            say::tool::NAME => Some(say::tool::catalog_tool()),
            "notify"
                if route
                    .scope
                    .as_ref()
                    .is_some_and(|stamp| stamp.kind == subc_protocol::scope::ScopeKind::Head) =>
            {
                notify::catalog_tools().into_iter().next()
            }
            name if inbox::tools::is_inbox_tool(name) => inbox::tools::catalog_tools()
                .into_iter()
                .find(|tool| tool.name == name),
            name => forwarding::worker_catalog_tool(name),
        }
    }

    pub(crate) fn say_display_record(
        &self,
        route: &RouteContext,
    ) -> Option<cortexkit_role_tool_display::DisplayWrite> {
        if self.name != prefrontal_core_module::say::tool::NAME
            || route.surface != RouteSurface::ToolProvider
        {
            return None;
        }
        prefrontal_core_module::forwarding_provider::tool_display::new_write(
            cortexkit_role_tool_display::DisplayKind::Message,
            route.carrier.as_ref()?,
            self.call_key.as_deref()?,
            self.schema_pin.as_str()?,
        )
    }
}
