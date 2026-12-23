use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_protocol::manifest::{ExecutionMode, Tool};
use subc_protocol::scope::{ScopeKind, ScopeStamp};
use subc_protocol::{ErrorBody, Principal};

use crate::sidekick::lanes::READ_TOOLS;

use super::{CatalogTool, CORE_MODULE};

pub(crate) const RUN_SCOPE_PREFIX: &str = "run:";

const RELAY_PREFIX: &str = "sidekick.reader.";

pub fn is_relay_op(op: &str) -> bool {
    op.strip_prefix(RELAY_PREFIX)
        .is_some_and(|name| READ_TOOLS.contains(&name))
}

/// Basal needs a HELLO declaration for each operation it can call. The actual
/// schema depends on the lane's reader provider and is frozen in the run.
pub fn manifest_tools() -> impl Iterator<Item = Tool> {
    let repository = READ_TOOLS.into_iter().map(|name| Tool {
        name: format!("{RELAY_PREFIX}{name}"),
        description: None,
        execution_mode: ExecutionMode::Pure,
        schema: json!({"type":"object"}),
    });
    let owned = crate::forwarding_provider::reader_tools::NAMES
        .into_iter()
        .map(|name| Tool {
            name: name.into(),
            description: None,
            execution_mode: ExecutionMode::Pure,
            schema: crate::forwarding_provider::reader_tools::descriptor(name)["schema"].clone(),
        });
    repository.chain(owned)
}

/// Keeps the ordinary run-catalog entry flat so existing scope consumers can
/// read it without needing to know about the sidekick relay.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FrozenTool {
    #[serde(flatten)]
    pub entry: CatalogTool,
    pub provider: String,
    pub definition: Value,
}

impl FrozenTool {
    pub fn new(name: &str, provider: &str, mut definition: Value) -> Self {
        let op = if READ_TOOLS.contains(&name) {
            format!("{RELAY_PREFIX}{name}")
        } else {
            name.to_owned()
        };
        let entry = CatalogTool {
            tool: name.into(),
            module: CORE_MODULE.into(),
            op,
            capabilities: Vec::new(),
        };
        definition["name"] = json!(entry.op);
        definition["modes"] = json!(["codemode"]);
        Self {
            entry,
            provider: provider.into(),
            definition,
        }
    }
}

pub struct Route<'a> {
    pub carrier: Option<&'a Principal>,
    pub stamp: Option<&'a ScopeStamp>,
    pub harness: &'a str,
    pub session: &'a str,
}

pub(crate) fn authenticates_catalog(route: &Route<'_>, stamp: &ScopeStamp) -> bool {
    route.harness == "runner"
        && stamp
            .scope_ref
            .strip_prefix(RUN_SCOPE_PREFIX)
            .is_some_and(|run_id| route.session.strip_prefix("basal:codemode:") == Some(run_id))
}

pub fn carries_program(carrier: Option<&Principal>, stamp: &ScopeStamp) -> bool {
    stamp.kind == ScopeKind::Ephemeral
        && matches!(&stamp.owner, Principal::Reserved { module_id } if module_id == CORE_MODULE)
        && matches!(carrier, Some(Principal::Reserved { module_id }) if module_id == "basal")
}

pub fn route_refusal() -> ErrorBody {
    ErrorBody::new(
        "sidekick_program_scope_required",
        "Only a code-mode program running inside a sidekick reader can call this operation.",
    )
}

pub fn answer_metadata(
    tools: &[FrozenTool],
    name: &str,
    arguments: &Value,
) -> Result<Value, ErrorBody> {
    match (name, arguments) {
        ("role.describe", args) if *args == json!({}) => {
            Ok(crate::forwarding_provider::role_describe())
        }
        ("tool.catalog", args) if *args == json!({"params":{}}) => {
            let tools: Vec<&Value> = tools.iter().map(|tool| &tool.definition).collect();
            let digest = crate::fetch_plan::plan::jcs_digest(&json!({"tools": tools}))
                .expect("frozen catalog serializes");
            Ok(json!({"generation": digest, "catalog_digest": digest, "tools": tools}))
        }
        _ => Err(crate::tool_provider_errors::invalid_request(
            "arguments",
            "A sidekick program's tool lookup takes no preset or parameters; it always lists the sidekick's own reader tools.",
        )),
    }
}
