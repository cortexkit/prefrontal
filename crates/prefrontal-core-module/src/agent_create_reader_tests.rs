use prefrontal_base::agent_identity_relay::{classify_call_error, IdentityRelay, RelayFailure};
use serde_json::{json, Value};
use subc_client_rs::CallError;

const PLAIN: &str = include_str!(
    "../../../test-vectors/entorhinal-reader-checks/catalog-hire-v1-role-shape-pretag/create-role-shape-refusals.json"
);
const CATALOG: &str = include_str!(
    "../../../test-vectors/entorhinal-reader-checks/catalog-hire-v1-role-shape-pretag/refusals.json"
);

pub(crate) struct RoleShapeRefusal(String);

pub(crate) fn role_shape_refusals() -> impl Iterator<Item = RoleShapeRefusal> {
    [(PLAIN, false), (CATALOG, true)]
        .into_iter()
        .flat_map(|(bytes, catalog)| {
            serde_json::from_str::<Vec<Value>>(bytes)
                .unwrap()
                .into_iter()
                .filter(move |row| !catalog || row["case"] == "invalid_role_shape")
                .map(|row| RoleShapeRefusal(row["reply_bytes"].as_str().unwrap().to_owned()))
        })
}

impl RoleShapeRefusal {
    pub(crate) fn body(&self) -> Value {
        serde_json::from_str(&self.0).unwrap()
    }

    pub(crate) fn replay(&self) -> RelayFailure {
        // The SDK decodes the body of an ERROR frame into ErrorBody before
        // the Entorhinal relay sees it as a module error.
        classify_call_error(CallError::Module(serde_json::from_str(&self.0).unwrap()))
    }
}

#[subc_client_rs::async_trait]
impl IdentityRelay for RoleShapeRefusal {
    async fn call(&self, op: &str, body: Value) -> Result<Value, RelayFailure> {
        // The persona is installed already, so only the creation is refused.
        if op == "catalog.hire_prepare" {
            return Ok(json!({"already": true, "agent_id": "agent_reserved",
                "persona": {"name": body["package"], "version": "1.0.0"}}));
        }
        assert_eq!(op, "agent.create");
        Err(self.replay())
    }
}
