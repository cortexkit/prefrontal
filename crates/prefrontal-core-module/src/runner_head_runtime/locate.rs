use super::{refuse, ManagerRuntime};
use serde_json::Value;
use subc_protocol::ErrorBody;

impl ManagerRuntime {
    pub fn runner_head_locate(&self, params: Value) -> Result<Value, ErrorBody> {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            agent_id: String,
        }
        let request: Request = serde_json::from_value(params).map_err(|_| {
            refuse(
                "invalid_params",
                "runner_head.locate takes exactly one parameter, agent_id: the agent whose head session to find.",
            )
        })?;
        use prefrontal_core_store::runner_head::RunnerHeadLookup;
        match self
            .store
            .locate_runner_head(&request.agent_id)
            .map_err(|_| {
                refuse(
                    "runner_head_store",
                    "Core couldn't read this head's location from its store. Try again shortly.",
                )
            })? {
            RunnerHeadLookup::Located(location) => serde_json::to_value(location).map_err(|_| {
                refuse(
                    "runner_head_store",
                    "Core couldn't encode this head's location. This is a defect in core, so retrying won't help.",
                )
            }),
            RunnerHeadLookup::NoHead => Err(refuse(
                "no_head",
                "This agent has no live head: it doesn't exist, it has ended, or it isn't a head.",
            )),
            RunnerHeadLookup::NotOnRunner => Err(refuse(
                "not_on_runner",
                "This head has no runner session to send to yet: it's moving, or its new session hasn't started. Try again after it has moved or started.",
            )),
        }
    }
}
