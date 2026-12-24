use serde_json::Value;

macro_rules! body {
    ($name:literal) => {
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/thalamus-tool-routes-v1/",
            $name
        ))
    };
}

/// An older Pi describe that predates `tool_routes`: the gate must stay off.
const DESCRIBE_WITHOUT_ROUTES: &[u8] =
    include_bytes!("../../../test-vectors/pi-shared-groups-v1/role-describe.json");

pub const ROLE_DESCRIBE: [(&str, &[u8]); 3] = [
    (
        "role-describe-opencode2.json",
        body!("role-describe-opencode2.json"),
    ),
    ("role-describe-pi.json", body!("role-describe-pi.json")),
    (
        "role-describe-claude-code.json",
        body!("role-describe-claude-code.json"),
    ),
];
pub const TOOL_CALLS: &[u8] = body!("run-tool-calls.json");
pub const CALL_RESULT: &[u8] = body!("call-result.json");

fn bare(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_role_llm_runner::{
        capabilities::TOOL_ROUTES,
        describe::RoleDescribe,
        tool_calls::ToolCallsPage,
        tool_routes::{ToolRoute, ToolRoutes},
        wire::read_reply,
    };
    use sha2::{Digest, Sha256};

    #[test]
    fn thalamus_tool_routes_sample_checksums() {
        let sums = body!("SHA256SUMS");
        let manifest = std::str::from_utf8(sums).unwrap();
        let mut samples: Vec<(&str, &[u8])> = ROLE_DESCRIBE.to_vec();
        samples.push(("run-tool-calls.json", TOOL_CALLS));
        samples.push(("call-result.json", CALL_RESULT));
        assert_eq!(manifest.lines().count(), samples.len());
        for (file, bytes) in samples {
            assert!(
                manifest.lines().any(|line| {
                    let mut fields = line.split_whitespace();
                    fields.next() == Some(&format!("{:x}", Sha256::digest(bytes)))
                        && fields.next() == Some(file)
                }),
                "{file}"
            );
        }
    }

    /// Every host's `role.describe` decodes through the real contract reader
    /// and declares `tool_routes`, so the plan gate turns on; a describe that
    /// predates the group leaves it off.
    #[test]
    fn thalamus_tool_routes_describe_declares_the_group_on_every_host() {
        for (host, bytes) in ROLE_DESCRIBE {
            let describe = bare(bytes);
            let typed: RoleDescribe = serde_json::from_value(describe.clone()).unwrap();
            assert!(
                typed.capabilities.iter().any(|group| group == TOOL_ROUTES),
                "{host}"
            );
            assert!(
                crate::runner_head::declares_group(&describe, TOOL_ROUTES),
                "{host}"
            );
        }
        let old = bare(DESCRIBE_WITHOUT_ROUTES);
        let typed: RoleDescribe = serde_json::from_value(old.clone()).unwrap();
        assert!(
            typed.capabilities.iter().all(|group| group != TOOL_ROUTES),
            "pi-shared-groups"
        );
        assert!(
            !crate::runner_head::declares_group(&old, TOOL_ROUTES),
            "pi-shared-groups"
        );
    }

    /// A routed call's `run.tool_calls` read decodes: the `tool_route` fact,
    /// the remote target, and the args with the routing argument stripped.
    #[test]
    fn thalamus_tool_routes_run_tool_calls_decodes_the_routed_call() {
        let page: ToolCallsPage = serde_json::from_slice(TOOL_CALLS).unwrap();
        assert_eq!(page.run_id, "run_ce0f8e040b522decfab3e3cb");
        assert_eq!(page.calls.len(), 1);
        let call = &page.calls[0];
        assert_eq!(call.tool_call_id, "call_probe");
        assert_eq!(call.name, "bash");
        assert_eq!(call.outcome, "succeeded");
        assert_eq!(
            call.tool_route,
            Some(ToolRoute::new("machine", "workstation"))
        );
        assert_eq!(
            call.dispatched_to.as_deref(),
            Some("fed:0123456789abcdef0123456789abcdef:test-tools")
        );
        assert_eq!(
            call.args,
            serde_json::json!({
                "command": "printf PROBE_TOOL",
                "description": "Print a probe marker",
            })
        );
        assert!(call.args.get("machine").is_none());
        assert_eq!(call.result_ordinal, Some(2));
    }

    /// A routed call's result decodes through the wire reader with the
    /// contract's `Ran on <value>.` suffix as one final text part, and the
    /// whole content still reads as result content.
    #[test]
    fn thalamus_tool_routes_call_result_keeps_the_ran_on_suffix() {
        let answer: Value = read_reply(CALL_RESULT).unwrap();
        assert_eq!(answer["outcome"], "completed");
        let content = answer["result"]["content"].as_array().unwrap();
        let texts: Vec<&str> = content
            .iter()
            .filter(|part| part["type"] == "text")
            .map(|part| part["text"].as_str().unwrap())
            .collect();
        let ran_on = ToolRoutes::ran_on_text("workstation");
        assert_eq!(texts, ["peer reply", ran_on.as_str()]);
        assert!(prefrontal_core::manager::worker_output::result_has_content(
            &answer["result"]["content"]
        ));
    }
}
